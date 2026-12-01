# Evidências do Trabalho 3

## Validação de 30/11/2026

A validação real foi feita no projeto `platinum-avenue-505512-t5`, região `us-central1`, com n8n na VM `n8n-ideb`. Os arquivos abaixo foram preservados do Cloud Shell. Este índice diferencia os resultados já obtidos das capturas ainda necessárias para a entrega.

- [Relatório dos seis workflows e do Dataflow](validacao_fluxos_dataflow_2026-11-30.md): cenários, resultados, correções e limites.
- [Consultas reproduzíveis no GCP](consultas_validacao_gcp.sql): predições, comparação com a gold atual, auditoria, qualidade e DLQ.
- [Registro da implantação do n8n](n8n_implantacao_2026-11-30.txt): VM, autenticação, importação, acesso e atualização final. A seção inicial desse arquivo registra um estágio anterior aos testes completos.
- [Plano atualizado e checklist de entrega](../../docs/PLANO_TRABALHO3.md).

## Revisão antes do commit em 01/12/2026

O [registro da revisão](revisao_pre_commit_2026-12-01.md) documenta a conferência dos arquivos, a busca de credenciais, a consistência dos workflows e as 19 verificações locais do Atlas repetidas em Python 3.12. Essa revisão não reexecutou os jobs do GCP nem publicou alterações.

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
- `ALERTA_WEBHOOK_URL` vazio e autorremediação desabilitada: não há evidência de alerta recebido no Discord ou de recuperação automática real por falha.
- As capturas e totais antigos de `evidencias/` pertencem ao Trabalho 2, salvo identificação explícita; não apresentá-los como execução do T3.

## Material ainda a coletar

Os nomes a seguir são sugestões para arquivos futuros, não evidências já existentes:

| Nome sugerido | Captura necessária |
|---|---|
| `01_dataflow_grafo.png` | Dataflow em execução com o grafo |
| `02_dataflow_contadores.png` | Contadores e distribuições do Beam |
| `03_bigquery_resultados.png` | Funil, payload enriquecido e desempenho com janela de tempo identificada |
| `04_api_x_bqml.png` | Comparação das versões atuais e diferença máxima |
| `05_dlq.png` | Motivos, registro do reprocessamento e identificação do cenário controlado |
| `06_gold_predicoes.png` | Duas origens na gold consolidada |
| `07_n8n_workflows.png` | Seis workflows e lista de execuções |
| `08_n8n_saude.png` | Workflow 03 e registros de saúde no BigQuery |
| `09_atlas_brasil.png`, `10_atlas_escola.png`, `11_atlas_ao_vivo.png` | Mapa, explicação/plano e eventos recentes |
| `12_discord_alerta.png` | Somente se o webhook for configurado e a entrega real for validada |

Também faltam PDF final, vídeo de contingência e registro do ensaio cronometrado. As consultas de `sql/11_consultas_finais.sql` servem de roteiro para as capturas; este índice não afirma que toda a coleção já foi executada e fotografada.
