"""API falsa para testar o pipeline sem GCP e sem TensorFlow.

Imita o contrato do POST /predicao da API real (api/app): recusa com 422 instância com campo a mais
ou a menos e devolve o IDEB previsto com os pesos reais do modelo_ideb (semente/pesos_modelo.csv,
saída do ML.WEIGHTS), preenchendo número nulo com a média de treino como o ML.PREDICT.

Falhas de propósito, para exercitar o tratamento de erros do pipeline:
  * as primeiras FALHAR_PRIMEIRAS requisições devolvem 503 (testa as novas tentativas);
  * escola com id começando por 99999 devolve 422 (testa o isolamento da escola culpada).

    uvicorn api_falsa:app --port 8765
"""
from __future__ import annotations

import csv
import json
import os
import sys
import threading
from pathlib import Path

from fastapi import FastAPI, Request
from fastapi.responses import JSONResponse

RAIZ = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(RAIZ / "dataflow"))
from ideb_dataflow.contrato import FEATURES, NOMES  # noqa: E402

csv.field_size_limit(10 ** 9)


def _carregar_modelo():
    pesos = list(csv.DictReader(open(RAIZ / "semente" / "pesos_modelo.csv", encoding="utf-8")))
    info = {r["input"]: r for r in csv.DictReader(open(RAIZ / "semente" / "features_modelo.csv", encoding="utf-8"))}
    num, cat, b0 = {}, {}, 0.0
    for r in pesos:
        k = r["processed_input"]
        cw = json.loads(r["category_weights"])["category_weights"] if r.get("category_weights") else []
        if k == "__INTERCEPT__":
            b0 = float(r["weight"])
        elif cw:
            cat[k] = {str(c["category"]): float(c["weight"]) for c in cw}
        else:
            num[k] = float(r["weight"])
    medias = {k: float(info[k]["mean"]) if k in info and info[k]["mean"] not in ("", None) else 0.0 for k in num}
    return b0, num, cat, medias


B0, NUM, CAT, MEDIAS = _carregar_modelo()
PERMITIDOS = set(NOMES) | {"id_escola", "ideb"}


def prever(inst: dict) -> float:
    y = B0
    for k, w in NUM.items():
        v = inst.get(k)
        y += w * (MEDIAS[k] if v is None else float(v))
    for k, d in CAT.items():
        v = inst.get(k)
        if v is None:
            continue
        s = str(v)
        for c in (s, s[:-2] if s.endswith(".0") else s, s + ".0"):
            if c in d:
                y += d[c]
                break
    return y


app = FastAPI(title="API falsa de predição do IDEB")
_trava = threading.Lock()
EST = {"chamadas": 0, "falhas_injetadas": 0, "recusas_422": 0, "tamanhos": []}


@app.get("/saude")
def saude():
    return {"status": "ok", "modelo_carregado": True}


@app.get("/_estatisticas")
def estatisticas():
    return EST


@app.post("/predicao")
async def predicao(req: Request):
    corpo = await req.json()
    with _trava:
        EST["chamadas"] += 1
        if EST["falhas_injetadas"] < int(os.environ.get("FALHAR_PRIMEIRAS", "0")):
            EST["falhas_injetadas"] += 1
            return JSONResponse({"detail": "instância subindo"}, status_code=503)
    inst = corpo.get("instancias") or []
    problemas = []
    for i, x in enumerate(inst):
        faltando, sobrando = set(NOMES) - set(x), set(x) - PERMITIDOS
        if faltando or sobrando:
            problemas.append({"indice": i, "faltando": sorted(faltando)[:3], "sobrando": sorted(sobrando)[:3]})
        elif str(x.get("id_escola", "")).startswith("99999"):
            problemas.append({"indice": i, "erro": "escola de teste recusada de propósito"})
    if not inst or len(inst) > 1000 or problemas:
        with _trava:
            EST["recusas_422"] += 1
        return JSONResponse({"detail": problemas or "lista vazia ou grande demais"}, status_code=422)
    with _trava:
        EST["tamanhos"].append(len(inst))
    preds = []
    for i, x in enumerate(inst):
        y = prever(x)
        real = x.get("ideb")
        preds.append({"indice": i, "id_escola": x.get("id_escola"), "ideb_previsto": round(y, 6),
                      "ideb_informado": real, "erro_absoluto": None if real is None else round(abs(real - y), 6),
                      "avisos": []})
    return {"modelo": {"nome": "modelo_ideb", "versao": "teste", "backend": "api_falsa"},
            "quantidade": len(preds), "predicoes": preds, "latencia_ms": 1.0}
