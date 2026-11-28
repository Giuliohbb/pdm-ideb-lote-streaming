"""Trabalho 3: o evento que o job da gold publica é aceito pelo Dataflow (sem GCP).

Simula o BigQuery e o Pub/Sub com objetos falsos, roda pipeline/construir_gold.publicar_prontas sobre
200 escolas reais da semente de 2019 e passa cada mensagem publicada pelo contrato do Dataflow
(dataflow/ideb_dataflow/contrato.validar_evento). Confere também a marca d'água entre ciclos.

    python testes/teste_publicacao_prontas.py
"""
from __future__ import annotations

import csv
import json
import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path

RAIZ = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(RAIZ / "pipeline"))
sys.path.insert(0, str(RAIZ / "dataflow"))
import construir_gold as G  # noqa: E402
import esquema as E  # noqa: E402
from ideb_dataflow.contrato import validar_evento  # noqa: E402


class _Job:
    def __init__(self, linhas):
        self._l = linhas

    def result(self):
        return self._l


class BigQueryFalso:
    def __init__(self, linhas):
        self.linhas = linhas

    def query(self, sql, job_config=None):
        desde = job_config.query_parameters[0].value
        assert "atualizado_em > @desde" in sql
        return _Job([r for r in self.linhas if r["atualizado_em"] > desde])


class _Futuro:
    def result(self, timeout=None):
        return "id"


class PubSubFalso:
    def __init__(self):
        self.msgs = []

    def publish(self, topico, dados, **attrs):
        self.msgs.append((topico, dados, attrs))
        return _Futuro()


def tipar(v, tipo):
    if v in ("", None):
        return None
    return int(float(v)) if tipo == "INT64" else float(v) if tipo == "FLOAT64" else str(v)


def main() -> None:
    csv.field_size_limit(10 ** 9)
    tipos = dict(E.GOLD)
    base = list(csv.DictReader(open(RAIZ / "semente" / "semente_gold_2019.csv", encoding="utf-8")))[:200]
    t1 = datetime(2026, 12, 4, 13, 0, tzinfo=timezone.utc)
    linhas = []
    for i, r in enumerate(base):
        linha = {c: tipar(r.get(c), tipos[c]) for c in E.GOLD_COLUNAS}
        linha["id_escola"] = str(linha["id_escola"]).zfill(8)
        linha.update(versao=1, atualizado_em=t1 if i < 120 else t1 + timedelta(seconds=30))
        linhas.append(linha)
    cli, pub = BigQueryFalso(linhas), PubSubFalso()
    ref = G.S.ref_bigquery("projeto", "trabalho_pdm")

    n1, marca = G.publicar_prontas(cli, ref, pub, "topico", t1 - timedelta(seconds=1))
    n2, marca = G.publicar_prontas(cli, ref, pub, "topico", marca)
    n3, _ = G.publicar_prontas(cli, ref, pub, "topico", marca)
    print(f"ciclo 1: {n1} | ciclo 2: {n2} | ciclo 3 (nada novo): {n3}")
    assert (n1, n2, n3) == (200, 0, 0), "a marca d'água não pode reenviar nem perder escolas"

    pub2 = PubSubFalso()
    a, m = G.publicar_prontas(cli, ref, pub2, "topico", t1 - timedelta(seconds=1) + timedelta(seconds=10))
    assert a == 80 and m == t1 + timedelta(seconds=30), "só as escolas do segundo ciclo"

    ok = 0
    for _, dados, attrs in pub.msgs:
        ev = json.loads(dados)
        inst = validar_evento(ev)
        assert inst["id_escola"] == ev["id_escola"] == attrs["id_escola"]
        assert ev["evento_id"] == f"{ev['id_escola']}-{ev['ano']}-v1"
        assert len(inst) == 87
        ok += 1
    print(f"{ok} eventos publicados pelo job da gold passam no contrato do Dataflow")
    print("ok")


if __name__ == "__main__":
    main()
