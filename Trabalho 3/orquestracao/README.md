# Orquestração: n8n

O enunciado pede um orquestrador (n8n ou Airflow) com workflows que disparem os geradores e os jobs em lote e monitorem a saúde dos serviços e jobs do Cloud Run. Escolhemos o **n8n 2.46.4**, rodando em Docker numa VM `e2-small` do Compute Engine.

**Por que n8n e não Airflow.** O Cloud Composer (Airflow gerenciado) custa a partir de algumas centenas de dólares por mês e leva cerca de 25 minutos para subir. O n8n numa `e2-small` custa centavos por hora, sobe em 2 minutos, e cada workflow é um desenho que o professor lê na tela. O enunciado aceita os dois.

**Sem chave de conta de serviço.** Os workflows não guardam credenciais. Cada execução pede um token ao metadata server da VM (`Token GCP`), que responde com o token da conta `sa-n8n-ideb`, e chama as APIs REST do Google com `Authorization: Bearer`. A interface do n8n não tem IP público: o acesso é por túnel IAP (`bash infra/t3/50_vm_n8n.sh tunel`).

## Os seis workflows (`n8n/workflows/`)

| # | Workflow | Gatilho | O que faz |
|---|---|---|---|
| 01 | Gerar eventos e acompanhar o fluxo | manual (demonstração) | confere se a gold está rodando (inicia se não estiver) e se o Dataflow está ativo; descobre a próxima escola ainda não enviada; executa o Cloud Run Job `produtor-ideb` com os argumentos; espera 90 s e conta as predições que chegaram |
| 02 | Lote diário | todo dia às 3 h + manual | `CALL sp_predicoes_lote(2019)` (ML.PREDICT), `CALL sp_merge_gold_predicoes()`, `CALL sp_checagens_qualidade()`, job `atlas-preparar`; alerta se algo falhar |
| 03 | Saúde e alertas | a cada 5 min + manual | `/saude` da API; serviços do Cloud Run prontos; última execução de cada job; execuções da gold; Dataflow ativo; checagens no BigQuery. Grava em `ops_saude_servicos` e alerta no Discord. Com `AUTO_REMEDIAR=sim` na janela de demonstração, reinicia a gold |
| 04 | Ligar ou drenar o Dataflow | manual | lança o Flex Template se não houver job ativo, ou pede *drain* de todos os `ideb-predicao` |
| 05 | Pipeline em lote do Trabalho 1 | manual | `jobs.insert` de `CALL sp_lote_silver_gold()` e um laço de espera até o job terminar; refaz as predições do lote |
| 06 | Reprocessar a dead letter | a cada 30 min + manual | eventos com `motivo = api_indisponivel` voltam ao tópico; registra em `ops_dlq_reprocessados` |

Todos registram cada etapa em `ops_execucoes`, o que dá a trilha de auditoria mostrada na apresentação.

## Variáveis (`n8n/vm/.env.exemplo`)

`GCP_PROJETO`, `GCP_REGIAO`, `BQ_DATASET`, `BQ_LOCALIZACAO`, `URL_API`, `URL_ATLAS`, `BUCKET_DATAFLOW`, `IMAGEM_DATAFLOW`, `PRODUTOR_DADOS_GCS`, `ALERTA_WEBHOOK_URL` (Discord), `JANELA_DEMO` e `AUTO_REMEDIAR`. O script `infra/t3/50_vm_n8n.sh` gera o `.env` da VM com os valores do projeto.

`JANELA_DEMO=sim` muda o rigor do workflow 03: fora da demonstração, Dataflow desligado e gold parada são o estado normal (para economizar) e viram só "alerta"; na demonstração viram "falha" e disparam o aviso.

## Testes sem GCP (`n8n/testes/`)

`rodar_testes.sh` sobe um servidor falso das APIs do Google (BigQuery, Cloud Run, Dataflow, Pub/Sub e metadata server), importa os workflows num n8n local com as esperas encurtadas, executa cada um com `n8n execute` e confere as chamadas feitas: método, URL, token, corpo, argumentos do produtor, parâmetros nomeados do BigQuery, alertas e autorremediação. São 15 execuções e 49 verificações, cobrindo os caminhos de sucesso e de falha.

```bash
npm install -g n8n@2.46.4          # Node 24
sudo bash orquestracao/n8n/testes/rodar_testes.sh
```

## Editar um workflow

Os JSON em `n8n/workflows/` são o entregável e a fonte de verdade. Eles foram gerados por `n8n/ferramentas/gerar_workflows.py`. Quem preferir editar na interface do n8n pode: depois, exporte o workflow (menu ⋯ > Download), sobrescreva o JSON correspondente e rode os testes. A partir daí, o JSON exportado passa a valer e o gerador fica só como referência.
