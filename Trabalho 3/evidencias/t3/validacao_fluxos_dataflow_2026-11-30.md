# Validação real — n8n e Dataflow — 30/11/2026

Projeto: `platinum-avenue-505512-t5`; região: `us-central1`.
Execuções feitas pelo painel do n8n na VM `n8n-ideb`, com verificações independentes no BigQuery e no Cloud Run.

| Fluxo | Resultado observado |
| --- | --- |
| 01 — Eventos | Replay das escolas 0 a 49, com `pular_escolas=0`. Produtor `produtor-ideb-px8tm`: 1.745 mensagens, zero falhas, 43,7 s de publicação. Fluxo concluído em 1 min 32,399 s (duração da execução #17 conferida na interface em 01/12); auditoria confirmou Dataflow ativo e 1.855 predições nos cinco minutos anteriores. |
| 02 — Lote diário | Predições BQML, consolidação de 1.825 escolas do streaming e preparação do Atlas. As cinco checagens de qualidade passaram após o processamento. |
| 03 — Saúde | Execução manual concluída em 6,195 s; registros no BigQuery confirmaram os serviços. O alerta de Dataflow parado, antes do lançamento, era esperado. |
| 04 — Dataflow | Lançamento real e drenagem completa, estado final `JOB_STATE_DRAINED`. Job: `2026-11-30_13_30_25-15992760489537240360`, nome `ideb-predicao-202611302130`. |
| 05 — Lote completo | `sp_lote_silver_gold` e `sp_predicoes_lote` concluídos; fluxo em 1 min 8,064 s. Contagens mantidas: 26.534 escolas em 2013, 28.826 em 2015 e 29.638 em 2019. |
| 06 — Dead letter | Fila vazia terminou normalmente. Caso controlado republicou um evento, registrou a execução 15 e gerou uma predição real pelo Dataflow. |

**Retificação em 01/12:** o resumo inicial registrava 1 min 33,315 s para o fluxo 01. A duração foi ajustada para 1 min 32,399 s, exibida pela execução #17 na interface e registrada no [print](04_n8n_fluxo01_execucao.png); a causa da diferença do registro anterior não foi determinada. Os resultados de processamento permanecem os mesmos.

## Consistência e tratamento de erros

- Republicação inicial: 1.825 escolas, job `gold-ideb-92zvv`, concluído com sucesso.
- Primeira conferência: 1.826 predições distintas, incluindo o evento de reprocessamento.
- Resultado final após o replay e a drenagem: **1.963 predições e 1.963 eventos distintos**, contabilizados integralmente nas **88 janelas por UF**. Maior lote: 50 escolas; latência mediana das chamadas da API: 79,29 ms. O total inclui versões intermediárias das escolas durante o replay, não 1.963 escolas diferentes.
- Comparação com a view BQML: 1.826 comparações, zero diferenças acima de 0,001.
- Após o replay, comparação direta com `ML.PREDICT` sobre as 1.825 versões atuais da gold: zero diferenças acima de 0,001; maior diferença absoluta `5.63847864398781E-7`.
- Uma mensagem com JSON inválido e outra com contrato incompleto foram publicadas intencionalmente e chegaram à DLQ com os motivos `json_invalido` e `contrato`.
- O evento `validacao-t3-retry-20261130` foi inserido na DLQ como simulação explícita de indisponibilidade, para testar o fluxo 06. A API real não foi derrubada. O evento foi republicado e previsto; não restou DLQ reprocessável pendente.
- Os registros de teste ficam identificados nas tabelas para auditoria. As falhas HTTP transitórias reais não foram provocadas nesta validação em GCP; esse cenário foi coberto pelos testes locais com API simulada.
- As consultas reproduzíveis estão em `consultas_validacao_gcp.sql`.

## Correções verificadas

1. O fluxo 04 passou a informar `stagingLocation`, evitando a tentativa de criar um bucket padrão fora da configuração de permissões do projeto.
2. A imagem Python 3.12 do Dataflow passou a instalar `build`, `setuptools` e `wheel`. O ambiente isolado do `pip install .` não mantinha essas ferramentas no launcher. O Dockerfile agora executa a criação do pacote durante o build, que passou no Cloud Build e no lançamento real.
3. Build corrigido: `b3e88896-2284-47e4-8eae-675ef139ed66`; imagem `ideb-dataflow:3.0.0`, digest `sha256:7c78588311ae93e18fd896240e8373be8509bc6c0a1b678ab0661d9e19b0c451`.

## Operação após o ensaio

- O job contínuo da gold `gold-ideb-pjsxm`, iniciado pelo fluxo 01, foi cancelado após o produtor terminar e a consulta confirmar zero versões pendentes de predição.
- O fluxo 04 solicitou a drenagem às 21:42 UTC; o estado final `JOB_STATE_DRAINED` foi confirmado às **21:44:13 UTC (18:44:13 de Brasília)**.
- A última atualização do Atlas, `atlas-preparar-l9tfm`, terminou com sucesso às 21:43:22 UTC.
- Os workflows 01 e 04 foram reimportados com seus parâmetros padrão após os testes: `pular_escolas=-1` e `acao=iniciar`.
- O n8n permanece na VM e os agendamentos permanecem disponíveis. A URL de visualização do Cloud Shell depende do túnel SSH estar aberto.
- Para repetir o envio com os dados atuais, escolha explicitamente `pular_escolas=0`: o avanço automático já alcançou as 2.000 escolas. O teste não zerou as tabelas existentes.
- Em 30/11, `ALERTA_WEBHOOK_URL` estava vazio: não houve teste de envio externo naquela validação. Posteriormente, em 01/12, o envio pelo WhatsApp no fluxo 03 teve recebimento confirmado; ver [registro separado](validacao_whatsapp_2026-12-01.md).

As 19 evidências baixadas do Cloud Shell estão na pasta local `validacao_2026-11-30/`, ao lado deste relatório. Os arquivos `dataflow_estado_final.json`, `dataflow_metricas_finais.json`, `comparacao_gold_atual.txt` e `n8n_execucoes_real.json` sustentam os resultados acima. A auditoria contém também as tentativas anteriores que levaram às correções; o último registro de cada etapa foi conferido.

Verificações locais finais: gerador consistente com os seis JSON, sintaxe dos scripts shell válida e `git diff --check` sem erros. A origem dos logs permanece em `~/pdm-t3-validacao/Trabalho 3/evidencias/t3/validacao_2026-11-30/` no Cloud Shell.
