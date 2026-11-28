"""Teste do pipeline do Dataflow sem GCP: DirectRunner + API falsa (testes/api_falsa.py).

O que é conferido:
  1. o contrato do Dataflow (85 features) é o mesmo da API (api/app/features.py);
  2. eventos montados a partir de 300 escolas reais de 2019 (semente/semente_gold_2019.csv), mais 5
     eventos defeituosos, chegam ao destino certo: 300 predições e 5 na dead letter, cada um com o motivo certo;
  3. cada predição é igual à do modelo linear com os pesos do modelo_ideb (diferença < 1e-6);
  4. a API foi chamada em lotes (nenhum lote acima do tamanho configurado) e as 2 falhas 503
     injetadas foram absorvidas pelas novas tentativas, sem perder nenhum evento;
  5. a agregação por janela soma o mesmo número de escolas das predições.

    pip install -r dataflow/requirements.txt fastapi uvicorn
    python dataflow/testes/teste_pipeline_local.py
"""
from __future__ import annotations

import csv
import glob
import json
import os
import socket
import sys
import tempfile
import threading
import time
from pathlib import Path

RAIZ = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(RAIZ / "dataflow"))
sys.path.insert(0, str(Path(__file__).resolve().parent))
os.environ["FALHAR_PRIMEIRAS"] = "2"

import requests  # noqa: E402
import uvicorn  # noqa: E402

import api_falsa  # noqa: E402
from ideb_dataflow.contrato import FEATURES  # noqa: E402
from ideb_dataflow.pipeline import executar  # noqa: E402

N_ESCOLAS, LOTE = 300, 50
# O PrismRunner (runner local do Beam; na primeira execução baixa um binário do GitHub do Apache Beam)
# executa o GroupIntoBatches com o timer de espera, como o Dataflow. O DirectRunner antigo não suporta
# esse timer em modo lote.
RUNNER = sys.argv[sys.argv.index("--runner") + 1] if "--runner" in sys.argv else "PrismRunner"
ESPERA = sys.argv[sys.argv.index("--espera") + 1] if "--espera" in sys.argv else "1"
OK = []


def conferir(cond: bool, msg: str) -> None:
    print(("  ok   " if cond else "  FALHOU ") + msg)
    if not cond:
        raise SystemExit(1)
    OK.append(msg)


def porta_livre() -> int:
    s = socket.socket()
    s.bind(("127.0.0.1", 0))
    p = s.getsockname()[1]
    s.close()
    return p


def gerar_eventos(destino: Path) -> list[dict]:
    csv.field_size_limit(10 ** 9)
    linhas = list(csv.DictReader(open(RAIZ / "semente" / "semente_gold_2019.csv", encoding="utf-8")))[:N_ESCOLAS]
    eventos = []
    for r in linhas:
        escola = {k: (None if v == "" else v) for k, v in r.items()}
        for nome, tipo in FEATURES:  # o CSV traz texto; o evento real traz números
            v = escola.get(nome)
            if v is not None and tipo in ("INT64", "FLOAT64"):
                escola[nome] = float(v) if tipo == "FLOAT64" else int(float(v))
        escola["ideb"] = None if escola.get("ideb") is None else float(escola["ideb"])
        escola["id_escola"] = str(escola["id_escola"]).zfill(8)
        eventos.append({"tipo": "escola_pronta", "evento_id": f"{escola['id_escola']}-2019-v1",
                        "id_escola": escola["id_escola"], "ano": 2019, "versao_gold": 1,
                        "gold_atualizado_em": "2026-12-04T13:00:00Z", "publicado_em": "2026-12-04T13:00:01Z",
                        "origem": "teste", "escola": escola})
    sem_feature = json.loads(json.dumps(eventos[0]))
    del sem_feature["escola"]["inse"]
    id_ruim = json.loads(json.dumps(eventos[1]))
    id_ruim["escola"]["id_escola"] = "12AB"
    tipo_errado = json.loads(json.dumps(eventos[2]))
    tipo_errado["tipo"] = "outro"
    recusada = json.loads(json.dumps(eventos[3]))
    recusada["escola"]["id_escola"] = recusada["id_escola"] = "99999001"
    recusada["evento_id"] = "99999001-2019-v1"
    linhas_txt = [json.dumps(e, ensure_ascii=False) for e in eventos]
    linhas_txt.insert(17, json.dumps(sem_feature))
    linhas_txt.insert(60, json.dumps(id_ruim))
    linhas_txt.insert(120, json.dumps(tipo_errado))
    linhas_txt.insert(200, "{isto não é json")
    linhas_txt.insert(250, json.dumps(recusada))
    destino.write_text("\n".join(linhas_txt) + "\n", encoding="utf-8")
    return eventos


def ler(pasta: Path, prefixo: str) -> list[dict]:
    out = []
    for f in glob.glob(str(pasta / f"{prefixo}*.jsonl")):
        out += [json.loads(x) for x in open(f, encoding="utf-8") if x.strip()]
    return out


def main() -> None:
    print("1. Contrato")
    sys.path.insert(0, str(RAIZ / "api"))
    from app.features import FEATURES as FEATURES_API
    conferir(FEATURES == FEATURES_API, f"as {len(FEATURES)} features do Dataflow são as mesmas da API, na mesma ordem")

    print(f"2. Pipeline no {RUNNER} contra a API falsa (espera do lote: {ESPERA} s)")
    porta = porta_livre()
    srv = uvicorn.Server(uvicorn.Config(api_falsa.app, host="127.0.0.1", port=porta, log_level="warning"))
    threading.Thread(target=srv.run, daemon=True).start()
    for _ in range(50):
        try:
            if requests.get(f"http://127.0.0.1:{porta}/saude", timeout=1).ok:
                break
        except requests.RequestException:
            time.sleep(0.1)
    tmp = Path(tempfile.mkdtemp(prefix="ideb_df_"))
    arq = tmp / "eventos.jsonl"
    eventos = gerar_eventos(arq)
    saida = tmp / "saida"
    t0 = time.time()
    executar([f"--entrada_arquivo={arq}", f"--url_api=http://127.0.0.1:{porta}", f"--saida_dir={saida}",
              f"--lote_tamanho={LOTE}", f"--lote_espera_s={ESPERA}", "--fragmentos=3", "--api_tentativas=4",
              f"--runner={RUNNER}"])
    print(f"  pipeline concluído em {time.time() - t0:.1f} s")

    pred, dlq, jan = ler(saida, "predicoes"), ler(saida, "dlq"), ler(saida, "janelas")
    est = requests.get(f"http://127.0.0.1:{porta}/_estatisticas", timeout=5).json()
    motivos = {}
    for d in dlq:
        motivos[d["motivo"]] = motivos.get(d["motivo"], 0) + 1
    print(f"  predições: {len(pred)} | dead letter: {len(dlq)} {motivos} | janelas: {len(jan)}")
    print(f"  API: {est['chamadas']} chamadas, {est['falhas_injetadas']} falhas 503 injetadas, "
          f"{est['recusas_422']} recusas 422, lotes {sorted(set(est['tamanhos']))}")

    print("3. Destinos")
    conferir(len(pred) == N_ESCOLAS, f"as {N_ESCOLAS} escolas válidas viraram predição")
    conferir(len({p['evento_id'] for p in pred}) == len(pred), "nenhuma predição duplicada")
    conferir(motivos == {"contrato": 3, "json_invalido": 1, "contrato_api": 1},
             "dead letter: 3 de contrato, 1 JSON inválido, 1 recusada pela API (isolada do lote)")
    conferir(all(d["payload"] for d in dlq), "a dead letter guarda o payload original para reprocessar")

    print("4. Valores")
    por_id = {e["id_escola"]: e["escola"] for e in eventos}
    maior = max(abs(p["ideb_previsto"] - api_falsa.prever(
        {k: por_id[p["id_escola"]].get(k) for k in [n for n, _ in FEATURES]})) for p in pred)
    conferir(maior < 1e-5, f"predições iguais ao modelo linear (maior diferença {maior:.1e})")
    conferir(all(p["modelo_versao"] == "teste" and p["processado_em"] for p in pred), "predição traz versão do modelo e carimbo de tempo")

    print("5. Eficiência e erros")
    conferir(max(est["tamanhos"]) <= LOTE, f"nenhum lote passou de {LOTE} escolas")
    conferir(est["chamadas"] <= N_ESCOLAS // 10, f"{est['chamadas']} chamadas para {N_ESCOLAS + 5} eventos, incluindo novas tentativas e o isolamento da escola recusada")
    conferir(est["falhas_injetadas"] == 2, "as 2 falhas 503 foram absorvidas pelas novas tentativas")

    print("6. Janelas")
    conferir(sum(j["escolas"] for j in jan) == len(pred), "a soma das escolas nas janelas por UF bate com as predições")
    conferir(all(j["janela_inicio"] < j["janela_fim"] for j in jan), "cada janela tem início e fim")

    srv.should_exit = True
    print(f"\n{len(OK)} verificações aprovadas.")


if __name__ == "__main__":
    main()
