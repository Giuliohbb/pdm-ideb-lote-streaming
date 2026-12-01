#!/usr/bin/env bash
# =============================================================================
# Trabalho 3: n8n numa VM e2-small, acessível só por túnel IAP, sem chave de conta de serviço.
#   bash infra/t3/50_vm_n8n.sh            cria (ou atualiza) a VM, sobe o n8n e importa os 6 workflows
#   bash infra/t3/50_vm_n8n.sh tunel      abre http://localhost:5678 no seu computador (deixe o terminal aberto)
#   PORTA_LOCAL=8080 bash infra/t3/50_vm_n8n.sh tunel   no Cloud Shell, para abrir pela "Visualização da Web"
#   bash infra/t3/50_vm_n8n.sh parar|ligar
# =============================================================================
set -euo pipefail
source "$(dirname "${BASH_SOURCE[0]}")/variaveis.sh"
cd "$RAIZ"

case "${1:-criar}" in
  tunel) exec gcloud compute ssh "$VM_N8N" --zone "$ZONA" --tunnel-through-iap -- -n -N -L "127.0.0.1:${PORTA_LOCAL:-5678}:localhost:5678" -o ExitOnForwardFailure=yes -o ServerAliveInterval=30 -o ServerAliveCountMax=3 ;;
  parar) exec gcloud compute instances stop "$VM_N8N" --zone "$ZONA" ;;
  ligar) exec gcloud compute instances start "$VM_N8N" --zone "$ZONA" ;;
  criar) ;;
  *) echo "uso: $0 [criar|tunel|parar|ligar]"; exit 1 ;;
esac

passo "1/5 Firewall: só o IAP do Google chega na VM (SSH e porta do n8n)"
gcloud compute firewall-rules describe permitir-iap-n8n >/dev/null 2>&1 || \
  gcloud compute firewall-rules create permitir-iap-n8n --network default --direction INGRESS \
    --action allow --rules tcp:22,tcp:5678 --source-ranges 35.235.240.0/20 --target-tags n8n

passo "2/5 VM ${VM_N8N} (Debian 12, Docker, conta sa-n8n-ideb com escopo cloud-platform)"
if ! gcloud compute instances describe "$VM_N8N" --zone "$ZONA" >/dev/null 2>&1; then
  gcloud compute instances create "$VM_N8N" --zone "$ZONA" --machine-type e2-small \
    --image-family debian-12 --image-project debian-cloud --boot-disk-size 20GB \
    --service-account "$SA_N8N" --scopes cloud-platform --tags n8n \
    --labels projeto=pdm-ideb,trabalho=t3 \
    --metadata startup-script='#!/bin/bash
      if ! command -v docker >/dev/null; then
        apt-get update && apt-get install -y ca-certificates curl
        curl -fsSL https://get.docker.com | sh
      fi'
  echo "Aguardando a VM instalar o Docker (cerca de 2 minutos)..."
  sleep 120
fi

passo "3/5 Arquivos do orquestrador e .env com os valores deste projeto"
URL_API="$(url_servico "$SERVICO_API")"
URL_ATLAS="$(url_servico "$SERVICO_ATLAS" || true)"
TMP_ENV="$(mktemp)"
cat > "$TMP_ENV" <<VARS
GCP_PROJETO=${PROJETO}
GCP_REGIAO=${REGIAO}
BQ_DATASET=${DATASET}
BQ_LOCALIZACAO=${LOCAL_BQ}
URL_API=${URL_API}
URL_ATLAS=${URL_ATLAS}
BUCKET_DATAFLOW=${BUCKET}
IMAGEM_DATAFLOW=${IMAGEM_DATAFLOW}
PRODUTOR_DADOS_GCS=${DADOS_FLUXO}
WHATSAPP_URL=${WHATSAPP_URL:-}
WHATSAPP_DESTINATARIO=${WHATSAPP_DESTINATARIO:-}
JANELA_DEMO=${JANELA_DEMO:-nao}
AUTO_REMEDIAR=${AUTO_REMEDIAR:-nao}
VARS
gcloud compute ssh "$VM_N8N" --zone "$ZONA" --tunnel-through-iap --ssh-flag=-n --command "mkdir -p ~/orquestracao/n8n"
gcloud compute scp --zone "$ZONA" --tunnel-through-iap --recurse \
  orquestracao/n8n/vm orquestracao/n8n/workflows "${VM_N8N}:~/orquestracao/n8n/"
gcloud compute scp --zone "$ZONA" --tunnel-through-iap "$TMP_ENV" "${VM_N8N}:~/orquestracao/n8n/vm/.env"
rm -f "$TMP_ENV"

passo "4/5 Subindo o n8n e importando os workflows"
gcloud compute ssh "$VM_N8N" --zone "$ZONA" --tunnel-through-iap --ssh-flag=-n --command '
  set -e
  cd ~/orquestracao/n8n/vm
  sudo docker compose pull n8n
  # Migrações e importação com o serviço parado evitam concorrência no SQLite.
  sudo docker compose stop n8n
  sudo docker compose run --rm -T --no-deps n8n import:workflow --separate --input=/workflows
  # agendados: 02 (lote diário), 03 (saúde a cada 5 min) e 06 (dead letter a cada 30 min)
  for ID in ideb02LoteDiario ideb03SaudeAlert ideb06Reprocessa; do sudo docker compose run --rm -T --no-deps n8n publish:workflow --id=$ID; done
  sudo docker compose up -d n8n'

passo "5/5 Pronto"
echo "Abra o túnel:  bash infra/t3/50_vm_n8n.sh tunel   e acesse http://localhost:5678"
echo "No primeiro acesso, crie a conta de dono do n8n (fica só na VM)."
