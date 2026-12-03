"""Ponto de entrada do pipeline (usado pelo Flex Template e pela execução direta).

Testes locais (sem GCP), com a API falsa dos testes:
    python testes/teste_pipeline_local.py      # lote de 300 escolas + eventos defeituosos
    python testes/teste_streaming_local.py     # TestStream em modo streaming (janelas de 60 s)

Execução local com um arquivo de eventos (um JSON por linha, como os publicados pelo job da gold):
    python main.py --entrada_arquivo eventos.jsonl --url_api http://127.0.0.1:8765 --saida_dir /tmp/saida

Flex Template (como o n8n lança): ver infra/t3/30_dataflow.sh e a seção do Dataflow no README da raiz.

Execução direta no Dataflow (sem template):
    python main.py --runner DataflowRunner --project P --region us-central1 \
      --temp_location gs://BUCKET/tmp --staging_location gs://BUCKET/staging --setup_file ./setup.py \
      --service_account_email sa-dataflow-ideb@P.iam.gserviceaccount.com --max_num_workers 1 \
      --enable_streaming_engine --job_name ideb-predicao \
      --assinatura projects/P/subscriptions/sub-escolas-prontas-dataflow --url_api https://api-ideb-....run.app \
      --tabela_predicoes P:trabalho_pdm.silver_predicoes_stream --tabela_dlq P:trabalho_pdm.dlq_predicoes_stream \
      --tabela_janelas P:trabalho_pdm.gold_metricas_janela_stream
"""
import logging

from ideb_dataflow.pipeline import executar

if __name__ == "__main__":
    logging.getLogger().setLevel(logging.INFO)
    executar()
