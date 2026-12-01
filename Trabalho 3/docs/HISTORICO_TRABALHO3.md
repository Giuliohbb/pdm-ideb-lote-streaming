# Histórico do Trabalho 3 — implementação, validação e encerramento

Este documento é o ponto de entrada para colegas e professor entenderem a evolução do projeto até **01/12/2026**. Resume decisões, implementação, problemas corrigidos e resultados, com links para o código e as evidências. Os registros são datados; não representam monitoramento em tempo real. Etapas sem data comprovada são descritas pela ordem técnica, sem atribuir datas ou autoria individual.

## Da base dos trabalhos anteriores à implementação do T3

O projeto reaproveitou o pipeline em lote, o modelo do BigQuery ML, a limpeza/gold de streaming e a API v2 do Trabalho 2. O T3 acrescentou o enriquecimento em tempo real, a orquestração e o Atlas. O modelo existente foi reutilizado, sem novo treinamento na validação do T3.

| Etapa | O que foi implementado e por quê | Onde entender e reproduzir |
|---|---|---|
| Contrato de escola pronta | A gold publica uma escola completa ou uma nova versão no Pub/Sub, para que a API receba as características necessárias; o Dataflow não precisa refazer as junções das fontes brutas. | [Arquitetura e decisões](PLANO_TRABALHO3.md#3-a-arquitetura-e-as-decisões-que-a-sustentam), [publicação da gold](../pipeline/construir_gold.py) |
| Enriquecimento com Dataflow | Validação do contrato, lotes de até 50 escolas, chamadas HTTP à API, predições anexadas ao evento e agregações por UF em janelas de 60 s. | [Componente Dataflow](../dataflow/README.md), [código](../dataflow/ideb_dataflow/pipeline.py) |
| Tratamento de erros | Dead letter com motivo, novas tentativas para falhas transitórias e isolamento de entradas recusadas pela API. | [Dataflow](../dataflow/README.md), [workflows e reprocessamento](../orquestracao/README.md) |
| Integração no BigQuery | Tabelas e views do T3, consolidação de predições de lote/streaming, comparação com BQML, procedimentos e auditoria operacional. | [README e requisitos](../README.md), [consultas de validação](../evidencias/t3/consultas_validacao_gcp.sql) |
| Orquestração | Seis workflows: eventos, lote diário, saúde, ciclo do Dataflow, lote completo e DLQ. n8n em VM para manter agendas e dados persistentes; autenticação pelas credenciais da VM, sem chave JSON. | [Orquestração](../orquestracao/README.md), [JSON entregues](../orquestracao/n8n/workflows/) |
| Produto Atlas | Mapa histórico, explicação do modelo, simulação de melhorias e painel Ao vivo alimentado pelo BigQuery. | [Atlas](../atlas/README.md), [arquitetura interativa](arquitetura/arquitetura_interativa.html) |
| Testes locais | Testes de Dataflow, streaming, workflows com APIs falsas e Atlas com a semente, separados dos testes reais de implantação. | [Cobertura registrada](PLANO_TRABALHO3.md#42-testes-locais-separados-dos-resultados-do-gcp), READMEs dos componentes |

A matriz de requisitos, as escolhas de arquitetura e os comandos de reprodução estão no [plano completo](PLANO_TRABALHO3.md). O [MANUAL](../MANUAL.md) preserva o procedimento do T2; o plano é a referência operacional do T3.

## Implantação e validação em 30/11/2026

Os componentes foram implantados no projeto `platinum-avenue-505512-t5`, região `us-central1`, com dataset `trabalho_pdm` em `US`. O n8n foi colocado na VM `n8n-ideb`, com volume persistente e acesso por túnel IAP. Atlas e API têm endereços públicos; o painel n8n exige o túnel e autenticação.

Durante a implantação foram corrigidos o SQL parametrizado da DLQ, o build/launcher Python do Flex Template, a localização de staging, os conflitos de importação do n8n e o encaminhamento do Cloud Shell. A tabela de problema → correção está nas [notas da implantação](NOTAS_DA_IMPLANTACAO.md). Os registros preservam inclusive tentativas que falharam antes das correções.

Os seis workflows foram executados. O Dataflow registrou **1.963 predições de eventos distintos**, incluindo versões intermediárias, em **88 janelas**. A comparação direta de **1.825 versões atuais** com `ML.PREDICT` não encontrou diferença acima de 0,001. Houve testes de JSON/contrato inválidos e recuperação real de uma entrada controlada de indisponibilidade, sem derrubar a API. O lote completo preservou as contagens históricas e o Atlas foi publicado com **29.638 escolas**. Ao terminar, Dataflow e execução contínua da gold foram encerrados.

Fontes: [relatório da validação](../evidencias/t3/validacao_fluxos_dataflow_2026-11-30.md), [19 arquivos preservados](../evidencias/t3/LEIAME.md#os-19-arquivos-preservados), [implantação do n8n](../evidencias/t3/n8n_implantacao_2026-11-30.txt).

## Revisão, publicação e demonstração em 01/12/2026

1. **Revisão e código publicado:** a [revisão antes do commit](../evidencias/t3/revisao_pre_commit_2026-12-01.md) conferiu scripts, workflows, links e o Atlas local. O código foi enviado à `main` no commit `95c75a0`.
2. **HTML e Atlas:** as cópias da arquitetura foram alinhadas ao nome `arquitetura_interativa.html` e aos caminhos de `Trabalho 3` no GitHub. A revisão `atlas-ideb-html95c75a0` foi publicada; o HTML público e seis rotas foram conferidos. [Registro da publicação](../evidencias/t3/publicacao_atlas_2026-12-01.md).
3. **Evidências visuais:** foram coletados e indexados [15 prints](../evidencias/t3/LEIAME.md#as-15-capturas-para-a-entrega), com identificação de quais telas retratam execuções históricas e quais mostram a demonstração de hoje.
4. **Novo replay:** o workflow 04 iniciou `ideb-predicao-202612011807`; após Running, o workflow 01 enviou um replay configurado para 50 escolas com `pular_escolas=0`. O Atlas Ao vivo exibiu dados recentes do BigQuery.
5. **Encerramento confirmado:** o novo Dataflow chegou a **Drained, com zero workers**. A execução contínua `gold-ideb-9xqjj`, que permanecia ativa, foi cancelada com autorização do usuário; o Cloud Run confirmou **Cancelada, zero tarefas em execução e uma cancelada**. [Registro da demonstração e encerramento](../evidencias/t3/validacao_demonstracao_2026-12-01.md).

6. **Notificação pelo WhatsApp:** o usuário alterou os fluxos 02/03 na interface para Evolution API. Foi conferido e testado o caminho de envio do 03, com mensagem identificada como teste e recebimento confirmado pelo usuário. Os dados temporários foram removidos. O teste do 02 foi dispensado pelo usuário. [Registro do teste](../evidencias/t3/validacao_whatsapp_2026-12-01.md).

7. **Sincronização e republicação:** os exports 02/03 foram incorporados aos JSON e ao gerador, com parâmetros portáveis e sem credenciais secretas. O gerador reproduziu os seis arquivos; 19 verificações locais do Atlas passaram. O HTML com WhatsApp foi republicado às 17:16, com seis rotas HTTP 200 e 100% do tráfego na nova revisão. [Registro da republicação](../evidencias/t3/publicacao_atlas_whatsapp_2026-12-01.md).

## Como interpretar as evidências

- Os eventos do streaming são derivados de dados reais de 2019 com ruído/defeitos controlados e ano marcado como 2023. Não são observações reais coletadas em 2023.
- Contagem de eventos/predições não equivale a escolas únicas. Os números de 30/11 e os indicadores móveis do painel de 01/12 pertencem a execuções e janelas diferentes.
- Concordância entre API e BQML mede consistência das implementações, não a acurácia do modelo contra o IDEB observado.
- Latência HTTP da API não é a latência de todo o pipeline. As explicações e os planos do Atlas são resultados do modelo, não efeitos causais garantidos.
- WhatsApp: teste controlado de envio no fluxo 03 com recebimento confirmado em 01/12. O envio do 02 não foi retestado, por decisão do usuário; autorremediação real permanece sem validação. Os cenários locais com APIs falsas estão identificados separadamente.
- Os encerramentos de 01/12 foram conferidos na interface e registrados em texto; não há novo JSON exportado nem print específico desses estados finais. Os arquivos completos da publicação do Atlas permanecem no Cloud Shell, com localização registrada no relatório correspondente.

## O que ainda falta para a entrega

Os arquivos de implementação e os resultados principais estão documentados no repositório local. Os 15 prints e os registros posteriores ao commit `95c75a0` estão reunidos nesta revisão e dependem do push para ficarem acessíveis no GitHub. Os JSON/gerador foram sincronizados com o WhatsApp e o HTML atualizado foi republicado no Atlas, com seis rotas HTTP 200. Faltam o PDF com link do repositório, seu envio e confirmação, o ensaio cronometrado e o vídeo de contingência.

Antes do próximo ensaio, conferir os parâmetros salvos de 01/04 e preparar novamente o processamento. A VM do n8n foi mantida disponível; encerrar Dataflow/gold não equivale a desligar todos os recursos. Consulte o [checklist de entrega e operação](PLANO_TRABALHO3.md#13-checklists).
