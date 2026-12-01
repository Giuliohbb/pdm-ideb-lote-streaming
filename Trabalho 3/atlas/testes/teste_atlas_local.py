"""Teste local do Atlas, sem GCP: job de preparação com a semente + rotas do serviço.

  cd atlas && python -m testes.teste_atlas_local

Confere:
  1. o job gera atlas.json e atlas_detalhes.json para as 3.106 escolas da semente;
  2. a predição calculada com os pesos exportados reproduz o MAE do modelo nessas escolas;
  3. o serviço responde /saude, /api/atlas (gzip e ETag/304), /api/escolas/{id} (200, 404, 422)
     e /api/ao-vivo no modo simulado.
"""
from __future__ import annotations

import gzip
import json
import os
import sys
import tempfile
from pathlib import Path

RAIZ = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(RAIZ))
falhas = []


def checar(cond, msg):
    print(("  ok    " if cond else "  FALHA ") + msg)
    if not cond:
        falhas.append(msg)


def main():
    saida = tempfile.mkdtemp(prefix="atlas_")
    from preparar import preparar_atlas

    print("== job de preparação (fonte local)")
    preparar_atlas.main(["--fonte", "local", "--semente", str(RAIZ.parent / "semente"), "--saida", saida])
    atlas = json.loads((Path(saida) / "atlas.json").read_text(encoding="utf-8"))
    det = json.loads((Path(saida) / "atlas_detalhes.json").read_text(encoding="utf-8"))
    C = {c: i for i, c in enumerate(atlas["cols"])}
    checar(atlas["meta"]["n"] == 3106 == len(atlas["schools"]), "3.106 escolas no atlas")
    checar(set(det["escolas"]) == {str(r[C["id"]]) for r in atlas["schools"]}, "toda escola do mapa tem detalhe")
    checar(abs(atlas["meta"]["mae"] - 0.566) < 0.001 and abs(atlas["meta"]["bias"] - 0.251) < 0.001,
           f"MAE {atlas['meta']['mae']} e viés {atlas['meta']['bias']} iguais aos da avaliação na semente")
    checar(len(atlas["geo"]["features"]) == 27 and len(atlas["actions"]) == 21, "27 UFs e 21 ações no catálogo")
    checar(all(len(v[0]) == len(atlas["fam"]) for v in det["escolas"].values()), "uma contribuição por família")
    checar(all(c[1] >= 0.005 for v in det["escolas"].values() for c in v[1]), "ações candidatas com ganho mínimo")
    # a aba "Por que o modelo prevê" parte da média e soma as famílias: a conta tem que fechar na predição
    media = sum(r[C["pred"]] for r in atlas["schools"]) / len(atlas["schools"])
    folga = max(abs(media + sum(det["escolas"][str(r[C["id"]])][0]) - r[C["pred"]]) for r in atlas["schools"])
    checar(folga < 0.01, f"média + contribuições = predição em todas as escolas (maior folga {folga:.4f})")

    print("== serviço")
    # o build copia o mapa da arquitetura para dentro do Atlas (infra/t3/40_atlas.sh); o teste faz o mesmo
    destino = RAIZ / "web" / "arquitetura"
    destino.mkdir(exist_ok=True)
    (destino / "index.html").write_bytes((RAIZ.parent / "docs" / "arquitetura" / "arquitetura_interativa.html").read_bytes())
    os.environ.update({"ATLAS_ORIGEM": saida, "MODO_AO_VIVO": "simulado", "RECARGA_S": "3600"})
    from fastapi.testclient import TestClient
    from app.main import app

    with TestClient(app) as cli:
        r = cli.get("/saude")
        checar(r.status_code == 200 and r.json()["escolas"] == 3106, "/saude ok")
        r = cli.get("/api/atlas", headers={"Accept-Encoding": "gzip"})
        checar(r.status_code == 200 and r.headers.get("content-encoding") == "gzip" and len(r.json()["schools"]) == 3106,
               "/api/atlas comprimido")
        etag = r.headers["etag"]
        r2 = cli.get("/api/atlas", headers={"If-None-Match": etag})
        checar(r2.status_code == 304, "/api/atlas devolve 304 com o mesmo ETag")
        id_ = str(atlas["schools"][0][C["id"]])
        r = cli.get(f"/api/escolas/{id_}")
        checar(r.status_code == 200 and r.json()["cands"] == det["escolas"][id_][1], f"/api/escolas/{id_}")
        checar(cli.get("/api/escolas/99999999").status_code == 404, "escola inexistente: 404")
        checar(cli.get("/api/escolas/12ab").status_code == 422, "id inválido: 422")
        r = cli.get("/api/ao-vivo?limite=10")
        j = r.json()
        checar(r.status_code == 200 and j["fonte"] == "simulado" and len(j["itens"]) == 10
               and all(i["latitude"] is not None for i in j["itens"]), "/api/ao-vivo simulado")
        checar(cli.get("/api/ao-vivo?minutos=0").status_code == 422, "parâmetro fora da faixa: 422")
        r = cli.get("/")
        checar(r.status_code == 200 and "api/atlas" in r.text and "vendor/deck.gl" in r.text, "página servida")
        checar(cli.get("/sat/r1c1.jpg").status_code == 200, "imagem de satélite servida")
        r = cli.get("/api/estado")
        j = r.json()
        checar(r.status_code == 200 and j["fonte"] == "simulado" and len(j["saude"]) == 13 and j["fluxo"]["predicoes_1h"] > 0
               and j["saude_verificada_em"], "/api/estado simulado (saúde das peças e volume do fluxo)")
        r = cli.get("/arquitetura/")
        checar(r.status_code == 200 and "Arquitetura do IDEB previsto" in r.text and "../api/estado" in r.text, "/arquitetura/ servida")
    print("\nRESULTADO:", "tudo certo" if not falhas else f"{len(falhas)} falha(s)")
    return 1 if falhas else 0


if __name__ == "__main__":
    sys.exit(main())
