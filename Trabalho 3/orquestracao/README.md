# Orquestração: n8n

O enunciado pede um orquestrador (n8n ou Airflow) com workflows que disparem os geradores e os jobs em lote e monitorem a saúde dos serviços e jobs do Cloud Run. Escolhemos o **n8n 2.46.4**, rodando em Docker numa VM `e2-small` do Compute Engine.

**Por que n8n.** A VM mantém os agendamentos num processo contínuo e o SQLite num volume persistente. Os seis workflows permitem acompanhar visualmente os disparos, consultas e respostas na apresentação. O enunciado aceita n8n e Airflow; esta implantação usa n8n.

**Sem chave de conta de serviço.** Para as APIs do Google, os workflows não guardam chaves de conta de serviço. A integração de WhatsApp usa uma credencial Header Auth separada, armazenada no n8n. Cada execução pede um token ao metadata server da VM (`Token GCP`), que responde com o token da conta `sa-n8n-ideb`, e chama as APIs REST do Google com `Authorization: Bearer`. A VM tem IP externo, mas o painel não está exposto publicamente: o acesso é por encaminhamento SSH sobre IAP (`bash infra/t3/50_vm_n8n.sh tunel`).

## Os seis workflows (`n8n/workflows/`)

| # | Workflow | Gatilho | O que faz |
|---|---|---|---|
| 01 | Gerar eventos e acompanhar o fluxo | manual (demonstração) | confere se a gold está rodando (inicia se não estiver) e se o Dataflow está ativo; descobre a próxima escola ainda não enviada; executa o Cloud Run Job `produtor-ideb` com os argumentos; espera 90 s e conta as predições que chegaram |
| 02 | Lote diário | todo dia às 3 h + manual | `CALL sp_predicoes_lote(2019)` (ML.PREDICT), `CALL sp_merge_gold_predicoes()`, `CALL sp_checagens_qualidade()`, job `atlas-preparar`; alerta se algo falhar |
| 03 | Saúde e alertas | a cada 5 min + manual | `/saude` da API; serviços do Cloud Run prontos; última execução de cada job; execuções da gold; Dataflow ativo; checagens no BigQuery. Grava em `ops_saude_servicos` e envia alertas pelo WhatsApp via Evolution API na configuração atual da interface. Com `AUTO_REMEDIAR=sim` na janela de demonstração, reinicia a gold |
| 04 | Ligar ou drenar o Dataflow | manual | lança o Flex Template se não houver job ativo, ou pede *drain* de todos os `ideb-predicao` |
| 05 | Pipeline em lote do Trabalho 1 | manual | `jobs.insert` de `CALL sp_lote_silver_gold()` e um laço de espera até o job terminar; refaz as predições do lote |
| 06 | Reprocessar a dead letter | a cada 30 min + manual | eventos com `motivo = api_indisponivel` voltam ao tópico; registra em `ops_dlq_reprocessados` |

A trilha de etapas está em `ops_execucoes`; o workflow 03 registra a saúde em `ops_saude_servicos`. O workflow 06 com fila vazia termina sem itens e pode não gerar linha em `ops_execucoes`: esse caminho foi validado e não representa falha. Quando republica, também registra em `ops_dlq_reprocessados`.

## Variáveis (`n8n/vm/.env.exemplo`)

`GCP_PROJETO`, `GCP_REGIAO`, `BQ_DATASET`, `BQ_LOCALIZACAO`, `URL_API`, `URL_ATLAS`, `BUCKET_DATAFLOW`, `IMAGEM_DATAFLOW`, `PRODUTOR_DADOS_GCS`, `JANELA_DEMO` e `AUTO_REMEDIAR`. O script `infra/t3/50_vm_n8n.sh` gera o `.env` da VM com os valores do projeto.

`JANELA_DEMO=sim` muda o rigor do workflow 03: Dataflow desligado é "alerta" fora da demonstração e "falha" durante ela. Gold parada é "ok" fora da demonstração e "alerta" durante ela; falha de execução do job tem tratamento próprio. O envio exige pelo menos uma linha com status "falha". `AUTO_REMEDIAR=sim` junto com a janela de demonstração permite reiniciar a gold parada. Ambos permanecem em `nao`. A configuração atual de WhatsApp na interface não depende de `ALERTA_WEBHOOK_URL`; os JSON, o gerador e o modelo de ambiente agora usam `WHATSAPP_URL` e `WHATSAPP_DESTINATARIO`.

## Estado validado em 30/11/2026

VM `n8n-ideb`, zona `us-central1-a`, Debian 12, Docker com imagem oficial n8n 2.46.4 e volume persistente `vm_n8n_dados`. Conta de dono criada pelo usuário; acesso ao painel e uso dos tokens do metadata server confirmados. Não foi baixada chave de conta de serviço.

| Fluxo | Validação real |
|---|---|
| 01 | Replay das primeiras 50 escolas (`pular_escolas=0`), 1.745 mensagens publicadas sem falhas; fluxo concluído em 1 min 32,399 s (duração da execução #17 conferida na interface em 01/12) |
| 02 | BQML, MERGE, preparação do Atlas e cinco checagens de qualidade aprovadas |
| 03 | Verificação real dos serviços e registro de saúde no BigQuery; execução manual em 6,195 s |
| 04 | Lançamento do Flex Template e drenagem até `JOB_STATE_DRAINED` |
| 05 | Lote completo em 1 min 8,064 s, contagens históricas preservadas; sem retreinar o modelo |
| 06 | Fila vazia e reprocessamento de um evento controlado, com publicação, auditoria e predição real |

Na validação de 30/11, 02, 03 e 06 foram publicados com agenda. `ALERTA_WEBHOOK_URL` estava vazio; `JANELA_DEMO=nao` e `AUTO_REMEDIAR=nao`. Até aquela data, alertas externos e autorremediação tinham sido cobertos com APIs falsas, sem entrega externa real. O teste posterior de WhatsApp está registrado abaixo. A API não foi derrubada para o teste de DLQ; a entrada `api_indisponivel` foi uma simulação identificada.

Os workflows 01 e 04 voltaram aos padrões `pular_escolas=-1` e `acao=iniciar`. Como as 2.000 escolas já foram enviadas, o próximo teste deve escolher explicitamente `pular_escolas=0`. O replay pode gerar versões intermediárias da gold. O resumo após 90 s conta predições dos cinco minutos anteriores e não garante que o produtor já terminou; confira também a execução do Cloud Run Job.

Detalhes: [relatório](../evidencias/t3/validacao_fluxos_dataflow_2026-11-30.md), [implantação e acesso](../evidencias/t3/n8n_implantacao_2026-11-30.txt) e [auditoria de execuções](../evidencias/t3/validacao_2026-11-30/n8n_execucoes_real.json).

## Demonstração e encerramento em 01/12/2026

Um novo replay de 50 escolas foi mostrado no Atlas Ao vivo. O Dataflow `ideb-predicao-202612011807` terminou **Drained, com zero workers**, e a execução contínua `gold-ideb-9xqjj` foi cancelada separadamente, com **zero tarefas em execução**. Os padrões restaurados em 30/11 não comprovam os valores salvos após a demonstração de hoje: conferir 01/04 antes do próximo ensaio. [Registro completo](../evidencias/t3/validacao_demonstracao_2026-12-01.md) e [15 prints](../evidencias/t3/LEIAME.md#as-15-capturas-para-a-entrega).

## WhatsApp — configuração e validação em 01/12/2026

Os fluxos 02/03 foram alterados pelo usuário na interface para usar Evolution API. Os dois fluxos foram exportados em 01/12 e comparados com os JSON e o gerador, preservando lógica, conexões e posições dos nós; o envio real foi validado somente no 03. Usar:

- HTTP Request com método `POST`, URL da API e caminho `/message/sendText/{instancia}`;
- autenticação **Generic Credential Type → Header Auth**, com a credencial criada no n8n (não exportar seu segredo para o repositório);
- corpo JSON em modo Expression, mantendo o destinatário configurado na instância:

```javascript
{{ ({
  number: "<DESTINATARIO_COM_DDI_E_DDD>",
  text: $json.texto,
  linkPreview: true
}) }}
```

Conectar a saída verdadeira da condição de alerta ao nó `Envio da mensagem para o zap`. O campo é `texto`, não `text`. No nó `Resumo` do 02, a condição é `alertar: problemas.length > 0`; em `Avaliar saúde` do 03, `alertar: falhas.length > 0`. Essas condições não dependem do antigo `ALERTA_WEBHOOK_URL`. Publicar após editar.

O envio controlado do 03 terminou com sucesso; a API retornou `PENDING` e o usuário confirmou que a mensagem chegou ao WhatsApp. Os dados temporários do teste foram removidos. **Não foi feito novo teste de envio no 02, por decisão do usuário.** O histórico de execuções com APIs falsas continua separado deste teste real. [Registro e limites da validação](../evidencias/t3/validacao_whatsapp_2026-12-01.md).

## Acessar o n8n já instalado

No Cloud Shell, dentro de `Trabalho 3/`:

```bash
PORTA_LOCAL=8080 bash infra/t3/50_vm_n8n.sh tunel
```

Mantenha esse terminal aberto e use **Visualização na web → porta 8080**. Entre com a conta existente. No computador com `gcloud`, o mesmo comando sem `PORTA_LOCAL=8080` usa `http://localhost:5678`.

A mensagem de que não há servidor na porta 8080 indica que o preview não alcança o encaminhamento. Reabra o túnel e confira a prontidão do n8n. O encaminhamento SSH sobre IAP com keepalive substituiu o túnel TCP que havia falhado por resolução de nomes. Fechar o túnel ou o Cloud Shell não para a VM nem os agendamentos; a VM foi mantida ligada ao encerrar a validação.

## Testes sem GCP (`n8n/testes/`)

`rodar_testes.sh` sobe um servidor falso das APIs do Google (BigQuery, Cloud Run, Dataflow, Pub/Sub e metadata server), importa os workflows num n8n local com as esperas encurtadas, executa cada um com `n8n execute` e confere as chamadas feitas: método, URL, token, corpo, argumentos do produtor, parâmetros nomeados do BigQuery, alertas e autorremediação. O resultado histórico anterior à migração foi de 15 execuções e 49 verificações. O teste foi adaptado ao contrato WhatsApp, com uma verificação adicional de destinatário/autenticação e endpoint exclusivamente local. A suíte completa não foi reexecutada nesta sincronização: o Docker local estava indisponível. As verificações estáticas e de lógica de 01/12 estão no [registro da migração](../evidencias/t3/validacao_whatsapp_2026-12-01.md).

O script requer ambiente Linux isolado com root, Python, OpenSSL e n8n 2.46.4 no PATH ou `N8N_BIN`, e modifica temporariamente `/etc/hosts`. A validação utilizou a imagem oficial do n8n em Docker; esse teste não usa o servidor de produção.

```bash
sudo bash orquestracao/n8n/testes/rodar_testes.sh
```

## Editar um workflow

**Sincronização concluída em 01/12:** os JSON 02/03 e o gerador incorporam o nó HTTP Request `Envio da mensagem para o zap`, as condições de alerta e o layout da interface. Para manter os arquivos portáveis, a URL é `={{ $env.WHATSAPP_URL }}`, o destinatário é `$env.WHATSAPP_DESTINATARIO` e a credencial Header Auth é referenciada pelo nome `EVO - IGOR`, sem segredo nem ID específico da instância.

Antes de importar e publicar em outra instalação, configure `WHATSAPP_URL` com a URL completa de `/message/sendText/{instancia}` e `WHATSAPP_DESTINATARIO` com DDI/DDD/número no ambiente do contêiner. Se o n8n não resolver a referência pelo nome, selecione a credencial Header Auth existente no nó. Variáveis vazias causam falha no envio quando há alerta. A VM atual mantém a configuração feita pelo usuário; esta sincronização não reimportou os fluxos nem alterou suas credenciais.

Os JSON em `n8n/workflows/` são o entregável versionado. Eles foram gerados por `n8n/ferramentas/gerar_workflows.py`. Quem preferir editar na interface do n8n pode: depois, exporte o workflow (menu ⋯ > Download), sobrescreva o JSON correspondente e rode os testes. Atualize também o gerador para não perder a edição numa regeneração futura. Após a migração para WhatsApp, o gerador reproduziu os seis JSON byte a byte; os outros quatro fluxos permaneceram inalterados.


## Reimportar na VM sem concorrência no SQLite

Somente quando houver arquivos atualizados para importar: copie os JSON revisados para a pasta usada pelo volume `/workflows`, preservando o `.env` e o volume de dados. O procedimento de `infra/t3/50_vm_n8n.sh` executa, na VM, dentro de `~/orquestracao/n8n/vm`:

```bash
sudo docker compose stop n8n
sudo docker compose run --rm -T --no-deps n8n import:workflow --separate --input=/workflows
for ID in ideb02LoteDiario ideb03SaudeAlert ideb06Reprocessa; do
  sudo docker compose run --rm -T --no-deps n8n publish:workflow --id="$ID"
done
sudo docker compose up -d
```

Esse procedimento interrompe temporariamente o servidor durante a importação. Importar com o serviço ativo causou `SQLITE_BUSY`; as etiquetas compartilhadas também passaram a usar IDs determinísticos para evitar conflito de unicidade. O script remoto usa SSH sem leitura de stdin e `compose run -T`. Não apague o volume para corrigir uma importação.
