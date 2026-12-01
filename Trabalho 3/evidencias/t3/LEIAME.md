# Evidências do Trabalho 3

Para uma leitura da implementação ao encerramento, comece pelo [histórico do Trabalho 3](../../docs/HISTORICO_TRABALHO3.md). Este índice detalha as evidências que sustentam cada etapa.

## Novos ensaios da equipe

O [guia operacional](../../docs/GUIA_EXECUCAO_EQUIPE.md) explica a sequência dos seis fluxos e contém uma ficha para cada colega. As [consultas do ensaio](consultas_ensaio_equipe.sql) exigem o início UTC e o nome do Dataflow para distinguir a rodada atual dos dados antigos. São procedimentos para executar; sua inclusão não representa uma nova validação em produção.

## Validação de 30/11/2026

A validação real foi feita no projeto `platinum-avenue-505512-t5`, região `us-central1`, com n8n na VM `n8n-ideb`. Os arquivos abaixo foram preservados do Cloud Shell. Este índice reúne os registros históricos e as 15 capturas salvas em 01/12/2026. As capturas de execuções antigas mantêm a data original do processamento.

- [Relatório dos seis workflows e do Dataflow](validacao_fluxos_dataflow_2026-11-30.md): cenários, resultados, correções e limites.
- [Consultas reproduzíveis no GCP](consultas_validacao_gcp.sql): predições, comparação com a gold atual, auditoria, qualidade e DLQ.
- [Registro da implantação do n8n](n8n_implantacao_2026-11-30.txt): VM, autenticação, importação, acesso e atualização final. A seção inicial desse arquivo registra um estágio anterior aos testes completos.
- [Plano atualizado e checklist de entrega](../../docs/PLANO_TRABALHO3.md).

## Revisão antes do commit em 01/12/2026

O [registro da revisão](revisao_pre_commit_2026-12-01.md) documenta a conferência dos arquivos, a busca de credenciais, a consistência dos workflows e as 19 verificações locais do Atlas repetidas em Python 3.12. Essa revisão não reexecutou os jobs do GCP nem publicou alterações.

## Publicação do Atlas em 01/12/2026

O [registro da publicação](publicacao_atlas_2026-12-01.md) identifica o build e a revisão, as verificações HTTP antes e depois da troca de tráfego, os links conferidos e o caminho dos registros completos no Cloud Shell.

A [republicação com WhatsApp](publicacao_atlas_whatsapp_2026-12-01.md) registra a revisão posterior `atlas-ideb-wa20261201201150`, publicada às 17:16 de Brasília, com 100% do tráfego e seis rotas HTTP 200.

## Demonstração e capturas de 01/12/2026

O [registro da demonstração](validacao_demonstracao_2026-12-01.md) documenta o replay de 50 escolas, os dados recentes no Atlas e a confirmação do novo job em **Drained**, com **0 workers**, além do cancelamento de `gold-ideb-9xqjj`, confirmado com **0 tarefas em execução**. A coleção de 15 prints está completa e incluída nesta revisão local; falta o push para disponibilizá-la no GitHub.

## WhatsApp em 01/12/2026

O [registro da notificação](validacao_whatsapp_2026-12-01.md) documenta a configuração na interface, o teste controlado do fluxo 03, a resposta da API e a confirmação de recebimento pelo usuário. O envio do fluxo 02 não foi retestado, por decisão do usuário. Os 15 prints anteriores não comprovam essa nova integração.

## Os 19 arquivos preservados

Todos estão em `validacao_2026-11-30/`. A origem no Cloud Shell é `~/pdm-t3-validacao/Trabalho 3/evidencias/t3/validacao_2026-11-30/`.

| Arquivo | O que comprova / como interpretar |
|---|---|
| [dataflow_estado_final.json](validacao_2026-11-30/dataflow_estado_final.json) | Estado final `JOB_STATE_DRAINED`, identificação e horários do job. |
| [dataflow_metricas_finais.json](validacao_2026-11-30/dataflow_metricas_finais.json) | 1.963 predições/eventos, 88 janelas, lote máximo 50 e p50 HTTP 79,29 ms. |
| [comparacao_gold_atual.txt](validacao_2026-11-30/comparacao_gold_atual.txt) | Comparação direta das 1.825 versões atuais com `ML.PREDICT`; zero divergências acima de 0,001. |
| [consolidacao_final.txt](validacao_2026-11-30/consolidacao_final.txt) | 1.826 correspondências na view histórica e gold com 1.825 linhas de streaming + 29.638 de lote. |
| [n8n_execucoes_real.json](validacao_2026-11-30/n8n_execucoes_real.json) | Auditoria de etapas, incluindo tentativas anteriores e os resultados corrigidos. |
| [n8n_saude_real.txt](validacao_2026-11-30/n8n_saude_real.txt) | Registros reais de `ops_saude_servicos` e estado dos componentes. |
| [qualidade_apos_dataflow.txt](validacao_2026-11-30/qualidade_apos_dataflow.txt) | Cinco checagens de qualidade após o processamento. |
| [gold_lote_antes.txt](validacao_2026-11-30/gold_lote_antes.txt) | Contagens históricas antes do workflow 05. |
| [gold_lote_depois.txt](validacao_2026-11-30/gold_lote_depois.txt) | Contagens após o workflow 05, preservadas para 2013, 2015 e 2019. |
| [atlas_estado_final.json](validacao_2026-11-30/atlas_estado_final.json) | Execução final `atlas-preparar-l9tfm`, concluída com sucesso. |
| [produtor_resultado.log](validacao_2026-11-30/produtor_resultado.log) | Replay de 50 escolas: 1.745 mensagens publicadas, zero falhas, 43,7 s de publicação. |
| [republicar_gold_resultado.json](validacao_2026-11-30/republicar_gold_resultado.json) | Resultado da republicação inicial das 1.825 escolas da gold. |
| [teste_dlq_insercao.log](validacao_2026-11-30/teste_dlq_insercao.log) | Inserção identificada do cenário controlado de indisponibilidade; não é prova de queda real da API. |
| [gold_encerramento.log](validacao_2026-11-30/gold_encerramento.log) | Cancelamento da execução contínua da gold depois do teste. |
| [restaurar_parametros_n8n.log](validacao_2026-11-30/restaurar_parametros_n8n.log) | Reimportação dos padrões de 01 e 04 após a validação. |
| [dataflow_resultados_parciais.txt](validacao_2026-11-30/dataflow_resultados_parciais.txt) | Conferências intermediárias; usar as métricas finais para os totais do teste completo. |
| [dataflow_primeiro_lancamento.log](validacao_2026-11-30/dataflow_primeiro_lancamento.log) | Tentativa inicial que revelou a falta de ferramentas de build; preservada como diagnóstico. |
| [dataflow_build_setuptools.log](validacao_2026-11-30/dataflow_build_setuptools.log) | Build corrigido com ferramentas de empacotamento presentes no launcher. |
| [dataflow_build_setuptools.exit](validacao_2026-11-30/dataflow_build_setuptools.exit) | Código de saída do build corrigido. |

## Cuidados ao usar os números no PDF

- **1.963 eventos previstos não são 1.963 escolas únicas.** O replay gerou versões intermediárias; a gold final do streaming contém 1.825 escolas.
- **1.826 comparações históricas e 1.825 versões atuais são conferências diferentes.** Nenhuma teve diferença acima de 0,001; não afirmar que os 1.963 eventos foram todos comparados diretamente com BQML.
- A mediana de **79,29 ms** é da chamada à API, não do trajeto completo bronze → predição.
- A API real não foi derrubada. O caso `api_indisponivel` foi uma entrada controlada; sua recuperação foi real. Os testes de falhas HTTP 503/422 usaram API falsa.
- A DLQ mantém os dois eventos inválidos para auditoria. Zero pendências reprocessáveis não significa tabela de DLQ vazia.
- Logs incluem tentativas que falharam antes das correções; métricas parciais não substituem o estado final.
- Em 30/11, `ALERTA_WEBHOOK_URL` estava vazio e não houve entrega externa de alerta. Em 01/12, o WhatsApp foi testado no fluxo 03 e o recebimento foi confirmado pelo usuário, conforme registro separado. Não há validação de autorremediação real.
- As capturas e totais antigos de `evidencias/` pertencem ao Trabalho 2, salvo identificação explícita; não apresentá-los como execução do T3.

## As 15 capturas para a entrega

Todas foram conferidas durante a coleta e salvas nesta pasta. Os horários das execuções abaixo são de Brasília (UTC−3). Clique no nome para abrir a imagem.

| Arquivo | Conteúdo e interpretação |
|---|---|
| [01_dataflow_grafo.png](01_dataflow_grafo.png) | Grafo do job histórico `ideb-predicao-202611302130`, já drenado; não é o job iniciado em 01/12. |
| [02_dataflow_metricas.png](02_dataflow_metricas.png) | Latência do sistema do job histórico. Esta captura não é uma tela dos contadores personalizados. |
| [03_n8n_fluxos.png](03_n8n_fluxos.png) | Lista dos seis workflows; 02, 03 e 06 publicados. |
| [04_n8n_fluxo01_execucao.png](04_n8n_fluxo01_execucao.png) | Execução #17 de 30/11, às 18:37:03: sucesso em 1 min 32,399 s, conforme a interface. |
| [05_n8n_fluxo03_monitoramento.png](05_n8n_fluxo03_monitoramento.png) | Execução #300 de 01/12, às 14:27:32: sucesso em 2,199 s. Sucesso do monitoramento não significa que todos os serviços estejam ativos. |
| [06_n8n_fluxo02_lote.png](06_n8n_fluxo02_lote.png) | Execução #139 de 01/12, às 03:00: sucesso em 17,017 s. O disparo do job do Atlas não comprova, sozinho, sua conclusão. |
| [07_bigquery_predicoes_stream.png](07_bigquery_predicoes_stream.png) | Dez predições recentes consultadas antes do novo replay: escola, ano, previsão, versão, lote, latência HTTP e horário. |
| [08_bigquery_comparacao_api_bqml.png](08_bigquery_comparacao_api_bqml.png) | View histórica: 1.826 comparações e zero divergências acima de 0,001; diferente da comparação direta das 1.825 versões atuais em 30/11. |
| [09_bigquery_gold_origens.png](09_bigquery_gold_origens.png) | Gold no momento da consulta: 29.638 linhas `lote_bqml` e 1.825 `streaming_api`. |
| [10_bigquery_dlq_motivos.png](10_bigquery_dlq_motivos.png) | Um registro por motivo: `api_indisponivel`, `contrato` e `json_invalido`. Indisponibilidade é cenário controlado; tabela histórica não é fila pendente. |
| [11_n8n_fluxo06_reprocessamento.png](11_n8n_fluxo06_reprocessamento.png) | Execução #15 de 30/11, às 18:34:55: sucesso em 3,813 s, com republicação e registro do reprocessamento. |
| [12_atlas_visao_geral.png](12_atlas_visao_geral.png) | Brasil: 29.638 escolas, média prevista 4,38 e média observada em 2019 de 4,61. |
| [13_atlas_escola_explicacao.png](13_atlas_escola_explicacao.png) | Escola 41131215, Curitiba/PR: previsão 7,02 e contribuições do modelo; não são efeitos causais. |
| [14_atlas_escola_plano.png](14_atlas_escola_plano.png) | Mesma escola: simulação de duas ações, custo 6 de orçamento 8. A interface arredonda os valores; não é promessa de ganho real. |
| [15_atlas_ao_vivo.png](15_atlas_ao_vivo.png) | Após o replay de 01/12: fonte BIGQUERY, indicadores 58 na última hora, 26 no último minuto e mediana HTTP de 100 ms; pontos com borda amarela. |

## Pendências de entrega

- Fazer push da revisão com imagens, registros de 01/12 e guia da equipe; `.DS_Store` fica fora do commit.
- Montar e enviar o PDF com o link do GitHub; guardar a confirmação do envio.
- Fazer o ensaio cronometrado e gravar o vídeo de contingência.
- Antes do próximo ensaio, conferir os parâmetros salvos dos workflows 01/04. O encerramento da gold após o replay de 01/12 já foi confirmado no registro da demonstração.

A coleção acima não afirma que todas as dez consultas de `sql/11_consultas_finais.sql` tenham sido fotografadas. Os contadores de 30/11 têm evidência nos arquivos preservados. O envio ao WhatsApp pelo fluxo 03 tem registro textual e confirmação de recebimento, sem print adicional. O envio do 02 não foi retestado e a autorremediação real não foi validada.
