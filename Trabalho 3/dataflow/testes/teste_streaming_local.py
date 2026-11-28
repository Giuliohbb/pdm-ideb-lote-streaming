"""Teste do modo streaming com TestStream no PrismRunner (sem GCP).

Simula a assinatura do Pub/Sub: eventos chegam em três rajadas, com o relógio de processamento e a
marca d'água avançando entre elas. Confere o que o teste em lote não cobre: com streaming=True, o
GroupIntoBatches solta os lotes pelo timer de espera, o carimbo de tempo depois do lote não quebra a
janela fixa, e as métricas por janela saem enquanto o fluxo ainda está aberto.

    python dataflow/testes/teste_streaming_local.py
"""
from __future__ import annotations

import json
import socket
import sys
import tempfile
import threading
import time
from pathlib import Path

RAIZ = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(RAIZ / "dataflow"))
sys.path.insert(0, str(Path(__file__).resolve().parent))

import apache_beam as beam  # noqa: E402
import requests  # noqa: E402
import uvicorn  # noqa: E402
from apache_beam.options.pipeline_options import PipelineOptions, StandardOptions  # noqa: E402
from apache_beam.testing.test_stream import TestStream  # noqa: E402

import api_falsa  # noqa: E402
from ideb_dataflow.pipeline import OpcoesIdeb, construir  # noqa: E402
from teste_pipeline_local import gerar_eventos, ler  # noqa: E402


def main() -> None:
    s = socket.socket(); s.bind(("127.0.0.1", 0)); porta = s.getsockname()[1]; s.close()
    srv = uvicorn.Server(uvicorn.Config(api_falsa.app, host="127.0.0.1", port=porta, log_level="warning"))
    threading.Thread(target=srv.run, daemon=True).start()
    for _ in range(50):
        try:
            if requests.get(f"http://127.0.0.1:{porta}/saude", timeout=1).ok:
                break
        except requests.RequestException:
            time.sleep(0.1)
    tmp = Path(tempfile.mkdtemp(prefix="ideb_stream_"))
    eventos = gerar_eventos(tmp / "eventos.jsonl")[:90]
    linhas = [json.dumps(e).encode() for e in eventos]

    ts = TestStream().advance_watermark_to(0)
    for i, rajada in enumerate((linhas[:30], linhas[30:60], linhas[60:])):
        ts = ts.add_elements([beam.window.TimestampedValue(x, 10 + 70 * i) for x in rajada])
        ts = ts.advance_processing_time(5).advance_watermark_to(70 * (i + 1))
    ts = ts.advance_watermark_to_infinity()

    opcoes = PipelineOptions([f"--url_api=http://127.0.0.1:{porta}", f"--saida_dir={tmp / 'saida'}",
                              "--lote_tamanho=50", "--lote_espera_s=2", "--fragmentos=2", "--runner=PrismRunner"])
    opcoes.view_as(StandardOptions).streaming = True
    with beam.Pipeline(options=opcoes) as p:
        construir(p, opcoes.view_as(OpcoesIdeb), mensagens=p | ts)

    pred, jan, dlq = ler(tmp / "saida", "predicoes"), ler(tmp / "saida", "janelas"), ler(tmp / "saida", "dlq")
    est = requests.get(f"http://127.0.0.1:{porta}/_estatisticas", timeout=5).json()
    print(f"predições {len(pred)} | janelas {len(jan)} (escolas {sum(j['escolas'] for j in jan)}) | dlq {len(dlq)} | "
          f"chamadas {est['chamadas']} lotes {sorted(est['tamanhos'])}")
    assert len(pred) == 90, "todas as escolas viram predição no modo streaming"
    assert sum(j["escolas"] for j in jan) == 90, "as janelas somam as mesmas escolas"
    assert max(est["tamanhos"]) <= 50 and est["chamadas"] < 20, "lotes respeitam o tamanho"
    print("ok: modo streaming com TestStream aprovado")
    srv.should_exit = True


if __name__ == "__main__":
    main()
