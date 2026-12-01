#!/usr/bin/env bash
# =============================================================================
# Executa os 6 workflows num n8n local contra APIs falsas do GCP (sem conta, sem custo).
#
#   sudo bash orquestracao/n8n/testes/rodar_testes.sh
#
# Requer Linux com root (o servidor falso escuta nas portas 80 e 443 e o script mapeia os hosts
# *.googleapis.com e metadata.google.internal para 127.0.0.1 no /etc/hosts, restaurando no fim),
# python3, openssl e o n8n 2.46.4 no PATH (Node 24: npm install -g n8n@2.46.4) ou em N8N_BIN.
# Cada workflow é importado com esperas encurtadas para 2 s e executado com "n8n execute".
# =============================================================================
set -euo pipefail
AQUI="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
WF="$AQUI/../workflows"
DADOS="$AQUI/mock_dados"
mkdir -p "$DADOS"

[ -f "$DADOS/cert.pem" ] || openssl req -x509 -newkey rsa:2048 -nodes -days 7 -subj "/CN=googleapis-teste" \
  -keyout "$DADOS/key.pem" -out "$DADOS/cert.pem" \
  -addext "subjectAltName=DNS:bigquery.googleapis.com,DNS:run.googleapis.com,DNS:dataflow.googleapis.com,DNS:pubsub.googleapis.com" 2>/dev/null

cp /etc/hosts "$DADOS/hosts.original"
restaurar() {
  # /etc/hosts é um bind mount no Docker; preserve o arquivo ao restaurar seu conteúdo.
  cat "$DADOS/hosts.original" > /etc/hosts
  if [ -n "${PID_MOCK:-}" ]; then kill "$PID_MOCK" 2>/dev/null || true; fi
}
trap restaurar EXIT
echo "127.0.0.1 bigquery.googleapis.com run.googleapis.com dataflow.googleapis.com pubsub.googleapis.com metadata.google.internal" >> /etc/hosts

python3 "$AQUI/mock_gcp.py" "$DADOS" > "$DADOS/mock.log" 2>&1 &
PID_MOCK=$!
sleep 1
python3 "$AQUI/testar_workflows.py" "$WF"
