# Demonstração e evidências — 01/12/2026

## Escopo e origem das informações

Projeto `platinum-avenue-505512-t5`, região `us-central1`, n8n na VM `n8n-ideb` e Atlas no Cloud Run. Este registro reúne a conferência das telas durante a coleta dos 15 prints e o acompanhamento do novo Dataflow pelo console. O usuário executou os workflows e salvou as imagens; os parâmetros, o painel Ao vivo e os estados do Dataflow foram conferidos na interface.

Os logs e totais de 30/11 permanecem no [relatório histórico](validacao_fluxos_dataflow_2026-11-30.md). Não foram substituídos nem somados aos números desta demonstração. O estado final de hoje foi verificado no console; não foi exportado um novo JSON de estado nem salvo um print específico da drenagem.

## Sequência validada

1. O workflow 04 foi executado com `acao=iniciar`. O novo job passou de **Na fila** para **Em execução (Running)** antes do envio dos eventos.
2. No workflow 01, foram conferidos os parâmetros `escolas=50`, `pular_escolas=0`, `total_escolas_fluxo=2000` e `taxa=40`. O usuário executou o fluxo completo e informou sucesso.
3. O painel **Ao vivo** do Atlas mostrou dados recentes vindos do **BIGQUERY**, com escolas destacadas por bordas amarelas. A imagem `15_atlas_ao_vivo.png` foi salva.
4. O usuário executou o workflow 04 com `acao=drenar` e informou sucesso. No console, a solicitação foi registrada às **15:17:54,270 (Brasília)**. O job foi acompanhado de **Reduzindo… (Draining)** até **Reduzido (Drained)**, com **0 workers**.

## Identificação e encerramento do Dataflow

| Campo | Valor observado |
|---|---|
| Nome | `ideb-predicao-202612011807` |
| ID | `2026-12-01_10_07_18-4324906136617887001` |
| Região | `us-central1` |
| Início | 01/12/2026, 15:07:18 GMT−3 |
| Estado final | **Reduzido (Drained)** |
| Workers no estado final | **0** |
| Tempo decorrido final mostrado | **12 min 44 s** |

Durante a drenagem, os contadores aproximados exibiam **274 eventos lidos**, **274 predições OK** e **40 chamadas à API**. Esses valores foram observados no console durante o encerramento; não são uma exportação de métricas finais. Não equivalem a escolas únicas e não substituem os totais históricos de 30/11.

## Atlas Ao vivo

No momento da conferência da captura, o painel mostrava:

- fonte **BIGQUERY**;
- **58** no indicador “escolas na última hora”;
- **26** no indicador “no último minuto”;
- **100 ms** por chamada à API, mediana;
- lista de predições recentes e pontos com borda amarela no mapa do Brasil.

![Atlas Ao vivo após o replay de 01/12](15_atlas_ao_vivo.png)

Os indicadores são uma fotografia de janelas móveis, não uma contagem isolada das 50 escolas solicitadas ao produtor. Não foi feita uma reconciliação por evento para explicar a diferença entre 50 e 58. Os 100 ms medem chamadas HTTP à API, não a latência total desde a bronze. Depois da drenagem, os indicadores recentes diminuem conforme os eventos saem das janelas; o mapa histórico continua disponível.

## Coleção de imagens

Os **15 prints** estão relacionados, com links e limites de interpretação, no [índice de evidências](LEIAME.md#as-15-capturas-para-a-entrega). A coleção cobre grafo e métricas do Dataflow, os seis workflows, execuções de 01/02/03/06, consultas do BigQuery e quatro telas do Atlas.

As imagens 01/02 mostram o job histórico `ideb-predicao-202611302130`; a imagem 15 registra a demonstração com o novo job de 01/12. As imagens dos workflows 01 e 06 também mostram execuções de 30/11. A data da captura não altera a data da execução exibida.

## Encerramento da execução contínua da gold

Na conferência posterior ao replay, a execução **`gold-ideb-9xqjj`** ainda estava ativa no Cloud Run, com uma tarefa em execução. Foi criada em **01/12/2026 às 15:11:26 (Brasília)** pela conta do n8n; a tarefa começou às **15:11:55**. Os registros mostravam ciclos repetidos, incluindo o ciclo 24 concluído às 15:26:51,381.

Após autorização explícita do usuário, a execução foi cancelada pelo console. Na conferência por volta de **15:30 de Brasília (18:30 UTC)**, o histórico e o painel de tarefas mostraram:

| Verificação | Resultado observado |
|---|---|
| Execução | `gold-ideb-9xqjj` |
| Estado da execução | **Interrompida. Cancelada** |
| Tarefas em execução | **0** |
| Tarefas canceladas | **1** |
| Tarefa 0 | **Interrompida. A tarefa foi cancelada** |

O horário acima é o da conferência; o campo de término da interface permaneceu como `—`. A confirmação foi lida no console, sem uma nova captura ou exportação JSON. O cancelamento encerrou esta execução, preservando a definição do job `gold-ideb` para novas demonstrações. Não foram excluídas tabelas, evidências ou configurações do job.

Com isso, o Dataflow desta demonstração está **Drained, com zero workers**, e a execução contínua da gold está **Cancelada, com zero tarefas em execução**.

## Estado operacional e limites

- O novo Dataflow foi drenado e encerrou com zero workers. Isso confirma o encerramento desse job, não o desligamento de toda a infraestrutura.
- A execução contínua `gold-ideb-9xqjj` foi conferida e cancelada separadamente da drenagem do Dataflow, conforme registrado acima. Ambos os processamentos da demonstração foram encerrados; a VM do n8n e os serviços não foram desligados por essa ação.
- Os últimos parâmetros usados foram `pular_escolas=0` no 01 e `acao=drenar` no 04. Não houve confirmação de restauração ou de salvamento dos padrões após esta demonstração. Conferir antes do próximo ensaio; os JSON versionados mantêm seus padrões.
- Não houve confirmação de desligamento da VM do n8n nesta etapa. O acesso ao painel continua dependendo de autenticação e do túnel IAP/Cloud Shell.
- Após a demonstração, o envio ao WhatsApp pelo fluxo 03 foi validado com recebimento confirmado; envio do 02 não retestado por decisão do usuário. [Registro separado](validacao_whatsapp_2026-12-01.md). Autorremediação real não foi validada. O cenário histórico `api_indisponivel` foi controlado, sem derrubar a API.
- A demonstração não foi um ensaio cronometrado da apresentação. PDF, envio, ensaio e vídeo de contingência seguem pendentes.
