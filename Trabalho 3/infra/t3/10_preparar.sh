#!/usr/bin/env bash
# =============================================================================
# Trabalho 3, passo 1: base comum (rode uma vez, no Cloud Shell, na raiz do repositório).
#   bash infra/t3/10_preparar.sh
# Pré-requisito: o Trabalho 2 implantado (infra/implantar.sh e infra/implantar_api.sh).
# Idempotente: pode rodar de novo.
# =============================================================================
set -euo pipefail
source "$(dirname "${BASH_SOURCE[0]}")/variaveis.sh"
cd "$RAIZ"
NUM_PROJETO=$(gcloud projects describe "$PROJETO" --format='value(projectNumber)')
AGENTE_PUBSUB="service-${NUM_PROJETO}@gcp-sa-pubsub.iam.gserviceaccount.com"

passo "1/7 APIs"
gcloud services enable dataflow.googleapis.com compute.googleapis.com iap.googleapis.com \
  pubsub.googleapis.com run.googleapis.com cloudbuild.googleapis.com artifactregistry.googleapis.com \
  bigquery.googleapis.com storage.googleapis.com logging.googleapis.com monitoring.googleapis.com

passo "2/7 Bucket e repositório de imagens"
gcloud storage buckets describe "gs://${BUCKET}" >/dev/null 2>&1 \
  || gcloud storage buckets create "gs://${BUCKET}" --location="$REGIAO" --uniform-bucket-level-access
gcloud artifacts repositories describe "$REPO" --location="$REGIAO" >/dev/null 2>&1 \
  || gcloud artifacts repositories create "$REPO" --repository-format=docker --location="$REGIAO"

passo "3/7 Tabelas, views e procedimentos do BigQuery (sql/07 a sql/10)"
python3 sql/gerar_procedimento_lote.py >/dev/null   # mantém o 10 em dia com lote/02_silver e lote/03_gold
for ARQ in sql/07_tabelas_trabalho3.sql sql/08_views_trabalho3.sql sql/09_procedimentos_trabalho3.sql sql/10_procedimento_lote.sql; do
  echo "  ${ARQ}"
  bq --location="$LOCAL_BQ" query --project_id="$PROJETO" --use_legacy_sql=false < "$ARQ" >/dev/null
done
echo "  ref_municipios (atlas/dados_referencia/municipios.csv)"
bq load --project_id="$PROJETO" --replace --skip_leading_rows=1 --source_format=CSV \
  "${DATASET}.ref_municipios_carga" atlas/dados_referencia/municipios.csv \
  codigo_ibge:STRING,nome:STRING,latitude:FLOAT,longitude:FLOAT,capital:INTEGER,codigo_uf:INTEGER,siafi_id:STRING,ddd:STRING,fuso_horario:STRING >/dev/null
bq --location="$LOCAL_BQ" query --project_id="$PROJETO" --use_legacy_sql=false \
  "CREATE OR REPLACE TABLE \`${PROJETO}.${DATASET}.ref_municipios\` AS
   SELECT codigo_ibge, nome, latitude, longitude, codigo_uf FROM \`${PROJETO}.${DATASET}.ref_municipios_carga\`;
   DROP TABLE \`${PROJETO}.${DATASET}.ref_municipios_carga\`;" >/dev/null

passo "4/7 Contas de serviço"
criar_sa sa-dataflow-ideb "T3 - workers do Dataflow"
criar_sa sa-n8n-ideb "T3 - orquestrador n8n"
criar_sa sa-produtor-ideb "T3 - produtor de eventos"
criar_sa sa-atlas-ideb "T3 - Atlas (servico e job)"
# Dataflow: executar como worker, ler a assinatura, gravar no BigQuery e no bucket temporário, baixar a imagem
for P in roles/dataflow.worker roles/pubsub.subscriber roles/bigquery.dataEditor roles/artifactregistry.reader; do
  papel_projeto "$SA_DATAFLOW" "$P"; done
gcloud storage buckets add-iam-policy-binding "gs://${BUCKET}" --member="serviceAccount:${SA_DATAFLOW}" \
  --role=roles/storage.objectAdmin >/dev/null
# n8n: consultas e procedimentos no BigQuery, executar jobs do Cloud Run com argumentos, lançar e drenar o Dataflow,
# republicar a dead letter e ler o template no bucket
for P in roles/bigquery.jobUser roles/bigquery.dataEditor roles/run.developer roles/dataflow.developer \
         roles/compute.viewer roles/pubsub.publisher roles/logging.logWriter; do
  papel_projeto "$SA_N8N" "$P"; done
gcloud storage buckets add-iam-policy-binding "gs://${BUCKET}" --member="serviceAccount:${SA_N8N}" \
  --role=roles/storage.objectViewer >/dev/null
for SA in "$SA_DATAFLOW" "$SA_PRODUTOR" "$SA_ATLAS" "$SA_GOLD"; do   # agir como essas contas ao lançar jobs
  gcloud iam service-accounts add-iam-policy-binding "$SA" --member="serviceAccount:${SA_N8N}" \
    --role=roles/iam.serviceAccountUser >/dev/null; done
# produtor: publicar no tópico de bronze e ler os dados do fluxo
gcloud pubsub topics add-iam-policy-binding "$TOPICO_BRONZE" --member="serviceAccount:${SA_PRODUTOR}" \
  --role=roles/pubsub.publisher >/dev/null
gcloud storage buckets add-iam-policy-binding "gs://${BUCKET_T2}" --member="serviceAccount:${SA_PRODUTOR}" \
  --role=roles/storage.objectViewer >/dev/null
# Atlas: ler o BigQuery e o modelo, gravar e ler o atlas.json no bucket
for P in roles/bigquery.jobUser roles/bigquery.dataViewer; do papel_projeto "$SA_ATLAS" "$P"; done
gcloud storage buckets add-iam-policy-binding "gs://${BUCKET}" --member="serviceAccount:${SA_ATLAS}" \
  --role=roles/storage.objectAdmin >/dev/null

passo "5/7 Tópico das escolas prontas e assinaturas (Dataflow e cópia crua no BigQuery)"
gcloud pubsub topics describe "$TOPICO_PRONTAS" >/dev/null 2>&1 || gcloud pubsub topics create "$TOPICO_PRONTAS"
gcloud pubsub topics add-iam-policy-binding "$TOPICO_PRONTAS" --member="serviceAccount:${SA_GOLD}" \
  --role=roles/pubsub.publisher >/dev/null
gcloud pubsub subscriptions describe "$SUB_DATAFLOW" >/dev/null 2>&1 || \
  gcloud pubsub subscriptions create "$SUB_DATAFLOW" --topic="$TOPICO_PRONTAS" \
    --ack-deadline=60 --message-retention-duration=1d --expiration-period=never
gcloud pubsub subscriptions describe "$SUB_BQ_PRONTAS" >/dev/null 2>&1 || \
  gcloud pubsub subscriptions create "$SUB_BQ_PRONTAS" --topic="$TOPICO_PRONTAS" \
    --bigquery-table="${PROJETO}:${DATASET}.bronze_eventos_escolas_prontas" --write-metadata
gcloud projects add-iam-policy-binding "$PROJETO" --member="serviceAccount:${AGENTE_PUBSUB}" \
  --role=roles/bigquery.dataEditor --condition=None >/dev/null

passo "6/7 Job da gold publicando as escolas prontas (imagem nova do pipeline)"
gcloud builds submit pipeline --tag "$IMAGEM_PIPELINE"
gcloud run jobs update "$JOB_GOLD" --region "$REGIAO" --image "$IMAGEM_PIPELINE" \
  --update-env-vars "TOPICO_PRONTAS=${TOPICO_PRONTAS},PUBLICAR_DESDE_MINUTOS=0"

passo "7/7 Produtor de eventos como Cloud Run Job (disparado pelo n8n)"
gcloud builds submit produtor --tag "$IMAGEM_PRODUTOR"
gcloud run jobs deploy "$JOB_PRODUTOR" --image "$IMAGEM_PRODUTOR" --region "$REGIAO" \
  --service-account "$SA_PRODUTOR" --args produtor.py,--help \
  --task-timeout 1800 --max-retries 0 --memory 2Gi --cpu 1

echo
echo "Base pronta. Próximos passos: infra/t3/30_dataflow.sh construir, 40_atlas.sh e 50_vm_n8n.sh."
