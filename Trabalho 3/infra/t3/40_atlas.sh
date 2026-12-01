#!/usr/bin/env bash
# =============================================================================
# Trabalho 3: Atlas do IDEB previsto (produto). Uma imagem, duas peças:
#   job      atlas-preparar  lê o BigQuery e grava gs://BUCKET/atlas/atlas.json (disparado pelo workflow 02)
#   serviço  atlas-ideb      página + API do mapa + painel ao vivo (lê vw_predicoes_ao_vivo)
#                            + /arquitetura, o mapa interativo de docs/arquitetura com a saúde de cada peça
#   bash infra/t3/40_atlas.sh
# =============================================================================
set -euo pipefail
source "$(dirname "${BASH_SOURCE[0]}")/variaveis.sh"
cd "$RAIZ"

passo "1/4 Predições do lote para o ano do Atlas (sp_predicoes_lote)"
bq --location="$LOCAL_BQ" query --project_id="$PROJETO" --use_legacy_sql=false \
  "CALL \`${PROJETO}.${DATASET}.sp_predicoes_lote\`(2019)"

passo "2/4 Imagem do Atlas (com o mapa interativo da arquitetura em /arquitetura)"
mkdir -p atlas/web/arquitetura && cp docs/arquitetura/arquitetura_interativa.html atlas/web/arquitetura/index.html
gcloud builds submit atlas --tag "$IMAGEM_ATLAS"

passo "3/4 Job atlas-preparar (e uma execução agora)"
gcloud run jobs deploy "$JOB_ATLAS" --image "$IMAGEM_ATLAS" --region "$REGIAO" --service-account "$SA_ATLAS" \
  --command python --args=-m,preparar.preparar_atlas \
  --set-env-vars "FONTE=bigquery,PROJETO=${PROJETO},DATASET=${DATASET},MODELO=${MODELO},ANO=2019,ATLAS_DESTINO=gs://${BUCKET}/atlas" \
  --memory 2Gi --cpu 1 --task-timeout 1200 --max-retries 1
gcloud run jobs execute "$JOB_ATLAS" --region "$REGIAO" --wait

passo "4/4 Serviço atlas-ideb (público: é o produto apresentado)"
gcloud run deploy "$SERVICO_ATLAS" --image "$IMAGEM_ATLAS" --region "$REGIAO" --service-account "$SA_ATLAS" \
  --allow-unauthenticated \
  --set-env-vars "ATLAS_ORIGEM=gs://${BUCKET}/atlas,PROJETO=${PROJETO},DATASET=${DATASET},MODO_AO_VIVO=bigquery,RECARGA_S=300,CACHE_AO_VIVO_S=5" \
  --memory 1Gi --cpu 1 --concurrency 40 --min-instances 0 --max-instances 3 --timeout 60 --cpu-boost
echo
echo "Atlas no ar: $(url_servico "$SERVICO_ATLAS")"
echo "Na apresentação, deixe uma instância quente: gcloud run services update ${SERVICO_ATLAS} --region ${REGIAO} --min-instances 1"
