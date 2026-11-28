#!/usr/bin/env bash
# =============================================================================
# Trabalho 3: o que fazer depois de cada ensaio e depois da apresentação.
#   bash infra/t3/90_desligar.sh pausar    drena o Dataflow, para a VM do n8n e tira a instância quente do Atlas
#                                          (o que sobra custa centavos por dia: disco da VM e armazenamento)
#   bash infra/t3/90_desligar.sh zerar     apaga só os DADOS do Trabalho 3 (predições, dead letter, janelas, ops)
#                                          para ensaiar de novo; junto com infra/limpar_ambiente.sh zerar
#   bash infra/t3/90_desligar.sh remover   remove VM, Dataflow, jobs, serviço do Atlas, tópico e assinaturas do T3
#                                          (ficam tabelas, bucket e imagens, que servem de evidência)
# =============================================================================
set -euo pipefail
source "$(dirname "${BASH_SOURCE[0]}")/variaveis.sh"
cd "$RAIZ"

case "${1:-}" in
  pausar)
    bash "${AQUI_T3}/30_dataflow.sh" drenar || true
    gcloud compute instances stop "$VM_N8N" --zone "$ZONA" --quiet || true
    gcloud run services update "$SERVICO_ATLAS" --region "$REGIAO" --min-instances 0 --quiet || true
    ;;
  zerar)
    for T in silver_predicoes_stream dlq_predicoes_stream gold_metricas_janela_stream bronze_eventos_escolas_prontas \
             ops_saude_servicos ops_execucoes ops_dlq_reprocessados; do
      echo "removendo ${T}"; bq rm -f -t "${PROJETO}:${DATASET}.${T}"
    done
    bq --location="$LOCAL_BQ" query --project_id="$PROJETO" --use_legacy_sql=false < sql/07_tabelas_trabalho3.sql >/dev/null
    bq --location="$LOCAL_BQ" query --project_id="$PROJETO" --use_legacy_sql=false < sql/08_views_trabalho3.sql >/dev/null
    gcloud pubsub subscriptions seek "$SUB_DATAFLOW" --time="$(date -u +%Y-%m-%dT%H:%M:%SZ)" >/dev/null || true
    echo "Tabelas do T3 recriadas vazias. A assinatura BigQuery pode levar 1 a 2 minutos para voltar a gravar."
    ;;
  remover)
    bash "${AQUI_T3}/30_dataflow.sh" drenar || true
    gcloud compute instances delete "$VM_N8N" --zone "$ZONA" --quiet || true
    gcloud compute firewall-rules delete permitir-iap-n8n --quiet || true
    gcloud run services delete "$SERVICO_ATLAS" --region "$REGIAO" --quiet || true
    gcloud run jobs delete "$JOB_ATLAS" --region "$REGIAO" --quiet || true
    gcloud run jobs delete "$JOB_PRODUTOR" --region "$REGIAO" --quiet || true
    gcloud pubsub subscriptions delete "$SUB_DATAFLOW" "$SUB_BQ_PRONTAS" --quiet || true
    gcloud pubsub topics delete "$TOPICO_PRONTAS" --quiet || true
    gcloud run jobs update "$JOB_GOLD" --region "$REGIAO" --remove-env-vars TOPICO_PRONTAS --quiet || true
    ;;
  *) echo "uso: $0 pausar|zerar|remover"; exit 1 ;;
esac
