#!/usr/bin/env bash
# Variáveis do Trabalho 3, lidas por todos os scripts desta pasta (source infra/t3/variaveis.sh).
# Para mudar algo sem editar o arquivo versionado, crie infra/t3/variaveis.local.sh (ignorado pelo git).
PROJETO="${PROJETO:-platinum-avenue-505512-t5}"
REGIAO="${REGIAO:-us-central1}"
ZONA="${ZONA:-us-central1-a}"
DATASET="${DATASET:-trabalho_pdm}"
LOCAL_BQ="${LOCAL_BQ:-US}"
MODELO="${MODELO:-modelo_ideb}"

# recursos do Trabalho 2 que o Trabalho 3 reaproveita
TOPICO_BRONZE="ideb-bronze-eventos"
JOB_GOLD="gold-ideb"
SA_GOLD="sa-gold-ideb@${PROJETO}.iam.gserviceaccount.com"
SERVICO_API="api-ideb"
REPO_T2="pdm-trabalho2"
IMAGEM_PIPELINE="${REGIAO}-docker.pkg.dev/${PROJETO}/${REPO_T2}/pipeline-ideb:latest"
BUCKET_T2="${PROJETO}-pdm-trabalho2"
DADOS_FLUXO="gs://${BUCKET_T2}/dados"

# Trabalho 3
TOPICO_PRONTAS="ideb-escolas-prontas"
SUB_DATAFLOW="sub-escolas-prontas-dataflow"
SUB_BQ_PRONTAS="sub-escolas-prontas-bigquery"
BUCKET="${PROJETO}-pdm-trabalho3"
REPO="pdm-trabalho3"
VERSAO="${VERSAO:-3.0.0}"
IMAGEM_DATAFLOW="${REGIAO}-docker.pkg.dev/${PROJETO}/${REPO}/ideb-dataflow:${VERSAO}"
IMAGEM_PRODUTOR="${REGIAO}-docker.pkg.dev/${PROJETO}/${REPO}/produtor-ideb:${VERSAO}"
IMAGEM_ATLAS="${REGIAO}-docker.pkg.dev/${PROJETO}/${REPO}/atlas-ideb:${VERSAO}"
TEMPLATE="gs://${BUCKET}/templates/ideb-predicao.json"
JOB_PRODUTOR="produtor-ideb"
JOB_ATLAS="atlas-preparar"
SERVICO_ATLAS="atlas-ideb"
VM_N8N="n8n-ideb"

SA_DATAFLOW="sa-dataflow-ideb@${PROJETO}.iam.gserviceaccount.com"
SA_N8N="sa-n8n-ideb@${PROJETO}.iam.gserviceaccount.com"
SA_PRODUTOR="sa-produtor-ideb@${PROJETO}.iam.gserviceaccount.com"
SA_ATLAS="sa-atlas-ideb@${PROJETO}.iam.gserviceaccount.com"

AQUI_T3="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
RAIZ="$(cd "${AQUI_T3}/../.." && pwd)"
[ -f "${AQUI_T3}/variaveis.local.sh" ] && source "${AQUI_T3}/variaveis.local.sh"

passo() { echo; echo "==> $*"; }
papel_projeto() { gcloud projects add-iam-policy-binding "$PROJETO" --member="serviceAccount:$1" --role="$2" --condition=None >/dev/null; }
criar_sa() {
  gcloud iam service-accounts describe "$1@${PROJETO}.iam.gserviceaccount.com" >/dev/null 2>&1 \
    || { gcloud iam service-accounts create "$1" --display-name="$2"; sleep 10; }
}
url_servico() { gcloud run services describe "$1" --region "$REGIAO" --format='value(status.url)' 2>/dev/null; }
gcloud config set project "$PROJETO" >/dev/null 2>&1 || true
