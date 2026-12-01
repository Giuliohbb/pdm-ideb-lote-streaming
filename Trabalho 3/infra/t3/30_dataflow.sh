#!/usr/bin/env bash
# =============================================================================
# Trabalho 3: Dataflow (Pub/Sub -> API no Cloud Run -> BigQuery) como Flex Template.
#   bash infra/t3/30_dataflow.sh construir   imagem + template em gs://BUCKET/templates (uma vez por versão)
#   bash infra/t3/30_dataflow.sh iniciar     lança o job ideb-predicao-AAAAMMDDhhmm (o n8n faz o mesmo no workflow 04)
#   bash infra/t3/30_dataflow.sh drenar      drena os jobs ideb-predicao ativos (para de cobrar sem perder mensagens)
#   bash infra/t3/30_dataflow.sh status
# Custo: o job de streaming cobra enquanto está ligado. Ligue só para ensaios e para a apresentação.
# =============================================================================
set -euo pipefail
source "$(dirname "${BASH_SOURCE[0]}")/variaveis.sh"
cd "$RAIZ"
URL_API="${URL_API:-$(url_servico "$SERVICO_API")}"

ativos() {
  gcloud dataflow jobs list --region "$REGIAO" --status=active --format='value(id,name)' | awk '$2 ~ /^ideb-predicao/ {print $1}'
}

case "${1:-}" in
  construir)
    passo "Imagem do Flex Template (lançador e workers) via Cloud Build"
    # Beam 2.77 usa camadas zstd; o worker legacy (Docker 20) não consegue extraí-las.
    gcloud builds submit dataflow --tag "$IMAGEM_DATAFLOW" --timeout=1800 --worker-release=2026.09
    passo "Especificação do template em ${TEMPLATE}"
    gcloud dataflow flex-template build "$TEMPLATE" --image "$IMAGEM_DATAFLOW" \
      --sdk-language PYTHON --metadata-file dataflow/metadata.json
    ;;
  iniciar)
    [ -n "$(ativos)" ] && { echo "Já existe um job ideb-predicao ativo: $(ativos)"; exit 0; }
    [ -n "$URL_API" ] || { echo "URL da API não encontrada (serviço ${SERVICO_API})"; exit 1; }
    NOME="ideb-predicao-$(date -u +%Y%m%d%H%M)"
    gcloud dataflow flex-template run "$NOME" --region "$REGIAO" --template-file-gcs-location "$TEMPLATE" \
      --service-account-email "$SA_DATAFLOW" --max-workers 1 --num-workers 1 --worker-machine-type n1-standard-2 \
      --enable-streaming-engine --temp-location "gs://${BUCKET}/tmp" --staging-location "gs://${BUCKET}/staging" \
      --additional-user-labels projeto=pdm-ideb,trabalho=t3 \
      --parameters "assinatura=projects/${PROJETO}/subscriptions/${SUB_DATAFLOW}" \
      --parameters "url_api=${URL_API}" \
      --parameters "tabela_predicoes=${PROJETO}:${DATASET}.silver_predicoes_stream" \
      --parameters "tabela_dlq=${PROJETO}:${DATASET}.dlq_predicoes_stream" \
      --parameters "tabela_janelas=${PROJETO}:${DATASET}.gold_metricas_janela_stream" \
      --parameters "rotulo_execucao=${NOME}" \
      --parameters "sdk_container_image=${IMAGEM_DATAFLOW}"
    echo "Lançado ${NOME}. Os workers levam de 3 a 5 minutos para começar a processar."
    ;;
  drenar)
    for ID in $(ativos); do gcloud dataflow jobs drain "$ID" --region "$REGIAO"; done
    ;;
  status)
    gcloud dataflow jobs list --region "$REGIAO" --limit 10 --format='table(id,name,state,creationTime)'
    ;;
  *) echo "uso: $0 construir|iniciar|drenar|status"; exit 1 ;;
esac
