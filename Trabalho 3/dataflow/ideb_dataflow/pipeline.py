"""Monta o pipeline de streaming do Trabalho 3.

    Pub/Sub (ideb-escolas-prontas)
      -> Decodificar e validar contrato ............ inválidos -> dead letter
      -> Chave por fragmento + GroupIntoBatches .... lotes de até N escolas ou T segundos
      -> POST /predicao no Cloud Run ............... falhas -> dead letter
      -> silver_predicoes_stream (BigQuery)
      -> janela fixa de 60 s por UF -> gold_metricas_janela_stream
      dead letter -> dlq_predicoes_stream

Modo local (testes, sem GCP): --entrada_arquivo eventos.jsonl --saida_dir pasta/
"""
from __future__ import annotations

import json
import zlib

import apache_beam as beam
from apache_beam import window
from apache_beam.options.pipeline_options import PipelineOptions, StandardOptions

from .transformacoes import TAG_DLQ, ChamarApiEmLote, DecodificarEvento, FormatarJanela, MediasDaJanela

# ------------------------------------------------------------------ esquemas das tabelas (sql/07)
ESQUEMA_PREDICOES = ",".join([
    "evento_id:STRING", "id_escola:STRING", "ano:INT64", "versao_gold:INT64", "sigla_uf:STRING",
    "id_municipio:STRING", "rede:STRING", "tipo_localizacao:STRING", "inse:FLOAT64",
    "ideb_real:FLOAT64", "ideb_previsto:FLOAT64", "erro_absoluto:FLOAT64", "avisos:STRING",
    "modelo_nome:STRING", "modelo_versao:STRING", "modelo_backend:STRING",
    "latencia_api_ms:FLOAT64", "latencia_chamada_ms:FLOAT64", "tamanho_lote:INT64",
    "origem_evento:STRING", "gold_atualizado_em:TIMESTAMP", "publicado_em:TIMESTAMP",
    "processado_em:TIMESTAMP", "rotulo_execucao:STRING",
])
ESQUEMA_DLQ = ("evento_id:STRING,id_escola:STRING,motivo:STRING,detalhe:STRING,payload:STRING,"
               "tentativas:INT64,registrado_em:TIMESTAMP")
ESQUEMA_JANELAS = ("janela_inicio:TIMESTAMP,janela_fim:TIMESTAMP,sigla_uf:STRING,escolas:INT64,"
                   "ideb_previsto_medio:FLOAT64,ideb_real_medio:FLOAT64,erro_medio:FLOAT64,"
                   "latencia_media_ms:FLOAT64,gravado_em:TIMESTAMP")


class OpcoesIdeb(PipelineOptions):
    @classmethod
    def _add_argparse_args(cls, p):
        p.add_argument("--assinatura", default="", help="projects/P/subscriptions/S (modo streaming)")
        p.add_argument("--entrada_arquivo", default="", help="JSONL local (modo de teste)")
        p.add_argument("--url_api", default="", help="URL base da API no Cloud Run")
        p.add_argument("--api_autenticacao", default="nenhuma", choices=["nenhuma", "id_token"])
        p.add_argument("--api_timeout_s", type=float, default=10.0)
        p.add_argument("--api_tentativas", type=int, default=4)
        p.add_argument("--lote_tamanho", type=int, default=50)
        p.add_argument("--lote_espera_s", type=float, default=2.0)
        p.add_argument("--fragmentos", type=int, default=4, help="chaves para paralelizar os lotes")
        p.add_argument("--janela_s", type=int, default=60)
        p.add_argument("--tabela_predicoes", default="", help="PROJETO:DATASET.silver_predicoes_stream")
        p.add_argument("--tabela_dlq", default="", help="PROJETO:DATASET.dlq_predicoes_stream")
        p.add_argument("--tabela_janelas", default="", help="PROJETO:DATASET.gold_metricas_janela_stream")
        p.add_argument("--saida_dir", default="", help="grava JSONL locais em vez do BigQuery")
        p.add_argument("--rotulo_execucao", default="ideb-predicao")


def _chave(ev: dict, fragmentos: int) -> tuple[int, dict]:
    # crc32 é estável entre processos (hash() do Python não é), então a mesma escola cai sempre no mesmo fragmento
    return zlib.crc32(ev["instancia"]["id_escola"].encode()) % max(1, fragmentos), ev


def _para_bq(linha: dict) -> dict:
    out = dict(linha)
    if isinstance(out.get("avisos"), list):
        out["avisos"] = json.dumps(out["avisos"], ensure_ascii=False) if out["avisos"] else None
    return out


def _gravar(pcoll, rotulo: str, tabela: str, esquema: str, saida_dir: str):
    if saida_dir:  # modo de teste: arquivos locais (em streaming, um arquivo a cada 5 s)
        extra = {} if pcoll.is_bounded else {"triggering_frequency": 5}
        return (pcoll | f"{rotulo}JSON" >> beam.Map(lambda r: json.dumps(r, ensure_ascii=False, default=str))
                      | f"{rotulo}Arquivo" >> beam.io.WriteToText(f"{saida_dir.rstrip('/')}/{rotulo}",
                                                                   file_name_suffix=".jsonl", **extra))
    from apache_beam.io.gcp.bigquery import BigQueryDisposition, WriteToBigQuery
    from apache_beam.io.gcp.bigquery_tools import RetryStrategy
    return pcoll | f"{rotulo}BigQuery" >> WriteToBigQuery(
        tabela, schema=esquema,
        create_disposition=BigQueryDisposition.CREATE_NEVER,   # as tabelas vêm de sql/07 (particionadas)
        write_disposition=BigQueryDisposition.WRITE_APPEND,
        method=WriteToBigQuery.Method.STREAMING_INSERTS,
        insert_retry_strategy=RetryStrategy.RETRY_ON_TRANSIENT_ERROR,
    )


def construir(p: beam.Pipeline, o: OpcoesIdeb, mensagens=None) -> None:
    """mensagens: PCollection pronta (usada pelo teste de streaming com TestStream)."""
    if not o.url_api:
        raise ValueError("informe --url_api")
    if mensagens is not None:
        pass
    elif o.assinatura:
        mensagens = p | "LerPubSub" >> beam.io.ReadFromPubSub(subscription=o.assinatura, with_attributes=True)
    elif o.entrada_arquivo:
        mensagens = p | "LerArquivo" >> beam.io.ReadFromText(o.entrada_arquivo)
    else:
        raise ValueError("informe --assinatura (streaming) ou --entrada_arquivo (teste local)")

    dec = mensagens | "DecodificarValidar" >> beam.ParDo(DecodificarEvento()).with_outputs(TAG_DLQ, main="ok")

    lotes = (dec.ok
             | "ChavePorFragmento" >> beam.Map(_chave, o.fragmentos)
             | "AgruparEmLotes" >> beam.GroupIntoBatches(
                 o.lote_tamanho, max_buffering_duration_secs=o.lote_espera_s or None))

    pred = lotes | "ChamarApiCloudRun" >> beam.ParDo(ChamarApiEmLote(
        o.url_api, o.api_autenticacao, o.api_timeout_s, o.api_tentativas, o.rotulo_execucao)
    ).with_outputs(TAG_DLQ, main="ok")

    _gravar(pred.ok | "FormatarPredicao" >> beam.Map(_para_bq), "predicoes",
            o.tabela_predicoes, ESQUEMA_PREDICOES, o.saida_dir)

    # as predições saem do ChamarApiEmLote carimbadas com o instante em que ficaram prontas
    janelas = (pred.ok
               | "JanelaFixa" >> beam.WindowInto(window.FixedWindows(o.janela_s))
               | "PorUF" >> beam.Map(lambda r: (r["sigla_uf"] or "??", r))
               | "MediasPorUF" >> beam.CombinePerKey(MediasDaJanela())
               | "FormatarJanela" >> beam.ParDo(FormatarJanela()))
    _gravar(janelas, "janelas", o.tabela_janelas, ESQUEMA_JANELAS, o.saida_dir)

    dlq = (dec[TAG_DLQ], pred[TAG_DLQ]) | "JuntarDeadLetter" >> beam.Flatten()
    _gravar(dlq, "dlq", o.tabela_dlq, ESQUEMA_DLQ, o.saida_dir)


def executar(argv=None) -> None:
    opcoes = PipelineOptions(argv, save_main_session=False)
    o = opcoes.view_as(OpcoesIdeb)
    if o.assinatura:
        opcoes.view_as(StandardOptions).streaming = True
    with beam.Pipeline(options=opcoes) as p:
        construir(p, o)
