# Trabalho 3: plano de execução da equipe

**Entrega:** quarta-feira, 02/12/2026, até 23h59 (PDF com o link do GitHub + repositório)
**Apresentação:** sexta-feira, 04/12/2026, no máximo 10 minutos, uma pessoa apresenta. Passou de 10 minutos, a nota de Apresentação é zero.
**Situação validada em 30/11/2026:** Dataflow, Atlas e n8n implantados no GCP; os seis workflows foram executados e conferidos. O Dataflow produziu **1.963 predições de eventos distintos**, e a comparação das **1.825 versões atuais da gold** com `ML.PREDICT` não teve divergência acima de 0,001. A validação técnica está concluída para os cenários descritos no [relatório](../evidencias/t3/validacao_fluxos_dataflow_2026-11-30.md). Em 01/12, o código foi publicado no GitHub (`95c75a0`) e o HTML corrigido entrou no Atlas. Os [15 prints](../evidencias/t3/LEIAME.md#as-15-capturas-para-a-entrega) foram salvos e a [demonstração de 01/12](../evidencias/t3/validacao_demonstracao_2026-12-01.md) terminou com o novo Dataflow **Drained**, com **0 workers**. Faltam publicar os registros posteriores, montar/enviar o PDF e ensaiar a apresentação. O envio ao WhatsApp pelo fluxo 03 foi validado em 01/12, com recebimento confirmado; o envio do 02 não foi retestado por decisão do usuário. Autorremediação real permanece sem validação.

Este é um registro datado, não um monitor em tempo real. Em 30/11, o Dataflow foi drenado, a execução contínua da gold foi cancelada e a VM do n8n permaneceu ligada por decisão da equipe. Em 01/12, o novo Dataflow também foi drenado e a execução contínua `gold-ideb-9xqjj` foi cancelada, com zero tarefas em execução confirmadas no Cloud Run. Consulte o [índice de evidências](../evidencias/t3/LEIAME.md) para os arquivos que sustentam os resultados.

Este documento é para a equipe. Ele explica o que o professor pede, como cada pedido está sendo atendido, o que já está pronto, o que falta, e em que ordem fazer. Cada etapa tem os comandos, como conferir que deu certo e o que fazer se não der.

---

**Para operar a implantação existente:** siga o [guia de execução e ensaio da equipe](GUIA_EXECUCAO_EQUIPE.md), com os seis fluxos, acessos individuais e critérios de conclusão.

## Sumário

1. [O que o enunciado pede e como pontua](#1-o-que-o-enunciado-pede-e-como-pontua)
2. [Matriz: requisito, implementação, evidência](#2-matriz-requisito-implementação-evidência)
3. [A arquitetura e as decisões que a sustentam](#3-a-arquitetura-e-as-decisões-que-a-sustentam)
4. [O que está pronto e o que falta](#4-o-que-está-pronto-e-o-que-falta)
5. [Repositório e cópias de trabalho](#5-repositório-e-cópias-de-trabalho)
6. [Etapas, passo a passo](#6-etapas-passo-a-passo)
7. [Divisão do trabalho em quatro frentes](#7-divisão-do-trabalho-em-quatro-frentes)
8. [Cronograma até a apresentação](#8-cronograma-até-a-apresentação)
9. [Custos e como mantê-los baixos](#9-custos-e-como-mantê-los-baixos)
10. [Riscos e plano B](#10-riscos-e-plano-b)
11. [O PDF e a apresentação](#11-o-pdf-e-a-apresentação)
12. [Perguntas prováveis do professor](#12-perguntas-prováveis-do-professor)
13. [Checklists](#13-checklists)
14. [Decisões que a equipe precisa tomar](#14-decisões-que-a-equipe-precisa-tomar)

---

## 1. O que o enunciado pede e como pontua

O Trabalho 3 pede que a solução **rode em produção no GCP com um orquestrador e seja demonstrada ao vivo**. São dois blocos técnicos:

**Streaming enriquecido.** Eventos chegam pelo **Pub/Sub** e são processados pelo **Dataflow**. Durante o processamento, o Dataflow **faz chamadas HTTP à API no Cloud Run**, **anexa o resultado ao payload** e **salva no BigQuery ou disponibiliza para um front-end**, **integrando com as camadas Silver/Gold**.

**Orquestração.** Um orquestrador (**n8n ou Airflow**) com workflows que **disparem os geradores e os jobs em lote** e que **monitorem a saúde dos serviços e jobs do Cloud Run**.

**Entregáveis:** um PDF da apresentação com o link do GitHub, e o repositório com os pipelines, a API e seu contêiner, os JSON do n8n (ou as DAGs do Airflow), o SQL do medalhão e as consultas finais, e um README com o diagrama da arquitetura.

**Como a nota se divide:**

| Critério | Peso | O que conta |
|---|---:|---|
| Apresentação | 10% | clareza e tempo: até 10 minutos, senão zero neste critério |
| Prática: fluxo em tempo real enriquecido | 35% | Pub/Sub → Dataflow → API → payload enriquecido → BigQuery/front-end, funcionando ao vivo |
| Prática: orquestração | 25% | workflows que disparam geradores e lotes e monitoram a saúde, funcionando ao vivo |
| Código | 30% | qualidade do repositório, **tratamento de erros e eficiência das requisições**, legibilidade dos workflows e do SQL |

Leitura prática dos pesos: **60% da nota depende de as coisas funcionarem ao vivo no GCP.** Código bonito que não roda na hora perde a maior parte. Por isso o cronograma (seção 8) reserva dois ensaios completos e um plano B para cada peça (seção 10). Os 30% de código pedem explicitamente "tratamento de erros e eficiência das requisições", e o Dataflow foi desenhado para ser mostrado justamente nesses dois pontos (lotes de 50, novas tentativas, dead letter, isolamento da escola com problema).

---

## 2. Matriz: requisito, implementação, evidência

Esta é a tabela que deve guiar o PDF e a fala. A coluna "evidência" diz o que mostrar para provar cada item.

| # | Requisito | Como atendemos | Arquivos | Evidência a mostrar |
|---|---|---|---|---|
| R1 | Eventos no Pub/Sub | o job `gold-ideb` publica `escola_pronta` no tópico `ideb-escolas-prontas` sempre que uma escola fica completa na gold de streaming ou muda de versão; uma assinatura BigQuery guarda a cópia crua em `bronze_eventos_escolas_prontas` | `pipeline/construir_gold.py`, `infra/t3/10_preparar.sh` | consulta 1 de `sql/11` (funil) |
| R2 | Processamento no Dataflow | job de streaming `ideb-predicao`, Apache Beam 2.77 em Python, lançado como Flex Template | `dataflow/` | grafo do job no console do Dataflow |
| R3 | Chamadas HTTP à API no Cloud Run durante o processamento | `ChamarApiEmLote` chama `POST /predicao` da `api-ideb` com até 50 escolas por requisição, sessão reaproveitada, tempo limite, novas tentativas para 429 e 5xx | `dataflow/ideb_dataflow/transformacoes.py`, `cliente_api.py` | métricas `chamadas_api`, `tamanho_lote`, `latencia_chamada_ms` no console; consulta 3 |
| R4 | Anexar o resultado ao payload | a linha gravada é o evento mais `ideb_previsto`, `modelo_versao`, `avisos`, latências e tamanho do lote | `ESQUEMA_PREDICOES` em `pipeline.py` | consulta 2 (últimas escolas enriquecidas) |
| R5 | Salvar no BigQuery ou front-end | as duas coisas: três tabelas no BigQuery e o painel "Ao vivo" do Atlas | `sql/07`, `atlas/` | consulta 2 e a tela do Atlas |
| R6 | Integrar com Silver/Gold | `silver_predicoes_stream` é a silver do enriquecimento; `sp_merge_gold_predicoes` leva a predição mais recente para `gold_predicoes_ideb`, que também recebe a predição em lote (`ML.PREDICT`); `vw_comparacao_api_bqml` confere os dois caminhos | `sql/08`, `sql/09` | consultas 5 e 8 |
| R7 | Orquestrador | n8n 2.46.4 em Docker numa VM `e2-small`, acesso só por IAP, sem chave de conta de serviço | `orquestracao/`, `infra/t3/50_vm_n8n.sh` | a interface do n8n com os 6 workflows |
| R8 | Workflows que disparam geradores | 01 executa o Cloud Run Job `produtor-ideb` com os argumentos; antes, garante a gold rodando e escolhe sozinho as próximas escolas | `01_gerar_eventos.json` | execução do 01 ao vivo |
| R9 | Workflows que disparam jobs em lote | 02 (diário: `ML.PREDICT`, MERGE, checagens, job do Atlas) e 05 (pipeline do Trabalho 1 como procedimento, com laço de espera) | `02_lote_diario.json`, `05_lote_sob_demanda.json`, `sql/10` | execuções na lista do n8n; consulta 10 |
| R10 | Monitorar a saúde dos serviços e jobs do Cloud Run | 03 a cada 5 minutos: `/saude` da API, serviços prontos, última execução de cada job, gold rodando, Dataflow ativo, checagens no BigQuery; histórico em `ops_saude_servicos`; WhatsApp configurado na interface; autorremediação opcional desabilitada | `03_saude_e_alertas.json` | consulta 9, registros reais de saúde e recebimento no WhatsApp confirmado pelo fluxo 03 |
| R11 | Rodar em produção e demonstrar ao vivo | implantação validada por `infra/t3/`; demonstração cronometrada ainda pendente | `infra/t3/`, `docs/ROTEIRO_APRESENTACAO.md` | a própria apresentação |
| E1 | PDF com link do GitHub | a montar (seção 11) | | |
| E2 | Pipelines | `lote/`, `pipeline/`, `dataflow/` | | |
| E3 | API e contêiner | `api/` (do Trabalho 2, sem mudanças) | `api/Dockerfile` | |
| E4 | JSON do n8n | os 6 workflows | `orquestracao/n8n/workflows/` | |
| E5 | SQL do medalhão e consultas finais | `lote/` (Trabalho 1), `sql/01` a `06` (Trabalho 2), `sql/07` a `11` (Trabalho 3) | | |
| E6 | README com diagrama | seção "Trabalho 3" do README, diagrama em Mermaid e em PNG | `README.md`, `docs/img/` | |
| C1 | Tratamento de erros | dead letter com motivo (`json_invalido`, `contrato`, `contrato_api`, `api_indisponivel`), reprocessamento pelo workflow 06, validação do contrato antes de chamar a API, isolamento por bisseção, workflows com `neverError` e avaliação explícita de cada resposta | `transformacoes.py`, `06_reprocessar_dead_letter.json` | consulta 6 |
| C2 | Eficiência das requisições | lotes de até 50 escolas (cerca de 50 vezes menos chamadas), sessão HTTP com keep-alive por worker, espera exponencial que respeita `Retry-After`, token de identidade em cache, consultas do Atlas e do painel em cache | `cliente_api.py`, `atlas/app/main.py` | consulta 3 (escolas por requisição) |
| C3 | Legibilidade dos workflows e do SQL | cada workflow tem uma nota explicando o que faz, nós com nomes em português e notas curtas; o SQL dos workflows é um `CALL` de procedimento versionado em `sql/09` | `orquestracao/`, `sql/09` | print de um workflow |

---

## 3. A arquitetura e as decisões que a sustentam

![Arquitetura do Trabalho 3](img/arquitetura_t3.png)

**Versão interativa: [docs/arquitetura/arquitetura_interativa.html](arquitetura/arquitetura_interativa.html).** Abra o arquivo no navegador (ou, depois da Etapa 3, em `URL_DO_ATLAS/arquitetura/`). Cada peça clicada mostra o que faz, os números, as ligações, os arquivos no repositório e um comando ou SQL para conferir. As cinco histórias guiadas percorrem o sistema passo a passo e o botão **Requisitos** acende no diagrama onde cada item da matriz da seção 2 é atendido. É uma forma de cada pessoa da equipe entender o sistema implantado, e é o slide de arquitetura da apresentação (seção 11). Quando servida pelo Atlas, a página lê `/api/estado` e pinta cada peça com o resultado da última verificação do workflow 03 do n8n (verde, amarelo ou vermelho).

### 3.1 O caminho de um evento, do começo ao fim

1. O workflow **01** do n8n executa o Cloud Run Job `produtor-ideb`, que publica as bronzes sujas de 50 escolas no tópico `ideb-bronze-eventos` (o mesmo fluxo do Trabalho 2).
2. O serviço `limpeza-ideb` limpa cada mensagem e grava nas cinco silvers de streaming.
3. A cada 30 segundos o job `gold-ideb` faz o MERGE que monta a gold de streaming. **Novo no Trabalho 3:** depois de cada ciclo, ele publica no tópico `ideb-escolas-prontas` um evento `escola_pronta` para cada escola que entrou ou mudou de versão, com as 87 colunas da escola no corpo.
4. O **Dataflow** `ideb-predicao` lê esse tópico, valida o contrato, agrupa até 50 escolas, chama `POST /predicao` da `api-ideb`, anexa a predição a cada evento e grava em `silver_predicoes_stream`. O que não dá certo vai para `dlq_predicoes_stream` com o motivo. Em paralelo, calcula médias por UF em janelas de 60 segundos (`gold_metricas_janela_stream`).
5. O **Atlas** consulta `vw_predicoes_ao_vivo` a cada 5 segundos e acende no mapa as escolas que acabaram de chegar.
6. O workflow **02** (diário) consolida tudo em `gold_predicoes_ideb` e atualiza os dados do Atlas. O **03** vigia a saúde de cada peça a cada 5 minutos. O **06** devolve ao tópico o que falhou por indisponibilidade da API.

### 3.2 Decisões, com o motivo e a alternativa descartada

**D1. A gold publica os eventos; o Dataflow não lê a bronze crua.** A API precisa das 85 features da escola. Elas só existem depois da junção das cinco fontes, da agregação dos docentes e da deduplicação, que o job da gold já faz com estado (Trabalho 2). Refazer isso no Dataflow seria duplicar a lógica e criar duas versões da verdade. Com o evento de domínio `escola_pronta`, o Trabalho 2 continua intacto e o Dataflow faz exatamente o que o enunciado pede: consumir, chamar a API, anexar, gravar. O `evento_id` (`id_escola-ano-vVERSAO`) dá a chave de idempotência.

**D2. Lotes de até 50 escolas por requisição, e não uma chamada por evento.** A API aceita de 1 a 1.000 instâncias por requisição. Com `GroupIntoBatches(50, 2 s)`, uma rajada de 1.825 escolas vira algumas dezenas de chamadas (o mínimo é 37) em vez de 1.825. Os 2 segundos de espera máxima garantem que uma escola sozinha não fica parada esperando o lote encher. As 4 chaves de fragmento deixam até 4 lotes em voo ao mesmo tempo. Esse é o argumento central de "eficiência das requisições".

**D3. Erros separados por tipo, com destino diferente.** Evento quebrado ou fora do contrato não é enviado à API (economiza chamada e não polui o log da API). Erro transitório (429, 5xx, tempo esgotado) recebe novas tentativas com espera exponencial; se persistir, o lote vai para a dead letter como `api_indisponivel` e o workflow 06 republica depois. Erro 4xx num lote é quase sempre uma escola com problema: o lote é dividido ao meio até isolá-la, e as outras 49 seguem. Nada se perde e nada trava o fluxo.

**D4. Duas inferências do mesmo modelo, conferidas entre si.** O streaming usa a API (é o que o enunciado pede). O lote histórico usa `ML.PREDICT` no BigQuery (mais barato para 30 mil escolas de uma vez e sem tráfego HTTP). A view `vw_comparacao_api_bqml` compara as versões com correspondência na tabela de predições do T2; uma consulta direta a `ML.PREDICT` também conferiu as versões atuais da gold após o replay, e a checagem `divergencia_api_bqml_24h` do workflow 03 alerta se passarem de 0,001. No Trabalho 2 a diferença medida foi de no máximo 5e-7.

**D5. n8n numa VM pequena.** O enunciado aceita n8n e Airflow. Escolhemos n8n em Docker numa VM para manter os agendamentos num processo contínuo e o SQLite num volume persistente, com workflows legíveis na apresentação. A VM `e2-small` foi mantida ligada por decisão da equipe em 30/11; as estimativas históricas de custo estão na seção 9.

**D6. Sem chave de conta de serviço em lugar nenhum.** O n8n pede o token ao metadata server da VM (conta `sa-n8n-ideb`, escopo `cloud-platform`) e chama as APIs REST do Google com `Authorization: Bearer`. A VM tem IP externo, mas o painel do n8n não está aberto ao público: o acesso usado foi encaminhamento SSH sobre IAP. Isso é diferente de afirmar que a VM não tem IP público.

**D7. O SQL dos workflows mora em procedimentos versionados.** Cada nó do BigQuery no n8n faz só `CALL trabalho_pdm.sp_...()`. O SQL fica em `sql/09` e `sql/10`, revisado como código, e o workflow fica curto e legível (critério de código). `sql/10` é gerado a partir dos próprios arquivos de `lote/`, então o lote continua com uma única fonte de verdade.

**D8. A dead letter nunca é atualizada.** Linhas recém-inseridas por streaming ficam num buffer onde o BigQuery não aceita `UPDATE`. Em vez de marcar a linha como reprocessada, o workflow 06 grava em `ops_dlq_reprocessados`, e `vw_dlq_pendente` mostra o que falta. Simples e sem erro de buffer.

**D9. O Atlas é o front-end do enunciado.** A POC do mapa virou um serviço no Cloud Run com o mesmo visual, agora alimentado pelo BigQuery: um job gera os dados do mapa a partir do modelo e da gold, e o painel "Ao vivo" mostra o resultado do Dataflow em tempo real. É a parte da apresentação que dá sentido ao resto: mostra para que serve a predição.

### 3.3 Uma observação sobre os dados, para todos falarem igual

Os eventos do fluxo continuam sendo **registros reais de 2019 com ruído e defeitos controlados, gravados como ano 2023**, com código próprio (UF + 99 + sequência). É a mesma descrição do Trabalho 2 e deve ser repetida sem variação. O Atlas mostra as **escolas reais de 2019** da gold histórica (cerca de 30 mil) com a predição em lote. O painel "Ao vivo" mostra as escolas do fluxo, que por terem código próprio aparecem perto da sede do município e não abrem o cartão de uma escola real.

O conjunto do produtor tem **2.000 escolas** e o avanço automático já está esgotado. O padrão do workflow 01, `pular_escolas=-1`, procura a próxima sequência ainda não enviada e para quando não há mais dados. Na validação de 30/11 foi usado **`pular_escolas=0` para repetir as primeiras 50 escolas**, sem zerar tabelas; depois o padrão foi restaurado.

Uma republicação de dados idênticos não implica mudança da gold, mas o replay das bronzes com ruído pode gerar versões intermediárias durante a limpeza e os MERGEs. Foi o que ocorreu no teste: **1.963 eventos não significam 1.963 escolas únicas**. A gold final do streaming continuou com 1.825 escolas, e o Atlas histórico com 29.638 escolas reais de 2019.

---

## 4. O que está pronto e o que falta

### 4.1 Implantação e validação real em 30/11/2026

| Peça | Resultado confirmado | Evidência |
|---|---|---|
| Base GCP, SQL e publicação da gold | tabelas, views e procedimentos utilizados pelos fluxos funcionando; republicação inicial de 1.825 escolas | [relatório](../evidencias/t3/validacao_fluxos_dataflow_2026-11-30.md) |
| Flex Template e Dataflow | build e lançamento reais; 1.963 eventos previstos, 88 janelas, lote máximo 50; p50 da chamada à API 79,29 ms; drenagem concluída | [métricas](../evidencias/t3/validacao_2026-11-30/dataflow_metricas_finais.json), [estado final](../evidencias/t3/validacao_2026-11-30/dataflow_estado_final.json) |
| Consistência API × BQML | 1.825 versões atuais da gold comparadas; diferença máxima 5,63847864398781e-7, nenhuma acima de 0,001 | [comparação direta](../evidencias/t3/validacao_2026-11-30/comparacao_gold_atual.txt) |
| Seis workflows n8n | todos executados no GCP; 02, 03 e 06 publicados com agenda; cinco checagens de qualidade aprovadas | [execuções](../evidencias/t3/validacao_2026-11-30/n8n_execucoes_real.json), [qualidade](../evidencias/t3/validacao_2026-11-30/qualidade_apos_dataflow.txt) |
| Lote completo (05) | executado em 1 min 8,064 s; preservou 26.534 escolas em 2013, 28.826 em 2015 e 29.638 em 2019; modelo não retreinado | [antes](../evidencias/t3/validacao_2026-11-30/gold_lote_antes.txt), [depois](../evidencias/t3/validacao_2026-11-30/gold_lote_depois.txt) |
| DLQ (06) | fila vazia e recuperação de um evento controlado; zero pendências reprocessáveis | [relatório e limites do teste](../evidencias/t3/validacao_fluxos_dataflow_2026-11-30.md#consistência-e-tratamento-de-erros) |
| Atlas | serviço publicado com 29.638 escolas; última preparação `atlas-preparar-l9tfm` concluída | [Atlas](https://atlas-ideb-upzhdqc3wq-uc.a.run.app), [estado do job](../evidencias/t3/validacao_2026-11-30/atlas_estado_final.json) |
| Arquitetura interativa | cópias externa e interna idênticas, nome `arquitetura_interativa.html`, 42 referências apontando para arquivos em `Trabalho 3`; 19 verificações locais do Atlas aprovadas após a mudança | [HTML](arquitetura/arquitetura_interativa.html); [publicado e validado em 01/12](../evidencias/t3/publicacao_atlas_2026-12-01.md) |
| Documentação e evidências | relatório, consultas reproduzíveis e 19 arquivos de logs/resultados preservados; documentação atualizada | [índice](../evidencias/t3/LEIAME.md) |

**Complemento de 01/12:** coleção de 15 prints salva; replay de 50 escolas com `pular_escolas=0`; Atlas Ao vivo com dados do BigQuery; job `ideb-predicao-202612011807` confirmado **Drained**, com **0 workers**. O [registro da demonstração](../evidencias/t3/validacao_demonstracao_2026-12-01.md) separa estes resultados da validação histórica acima.

### 4.2 Testes locais, separados dos resultados do GCP

| Componente | Cobertura já validada |
|---|---|
| Publicação da gold | 200 eventos no primeiro ciclo e zero nos seguintes, contrato válido |
| Dataflow em lote | 12 verificações; 300 predições e 5 eventos na DLQ; API falsa com 503 e 422; 21 chamadas |
| Dataflow com TestStream | 90 predições em três janelas, oito chamadas |
| n8n 2.46.4 com APIs falsas | 15 execuções, 49 verificações, incluindo alertas e autorremediação simulados |
| Atlas com semente | 19 verificações, 3.106 escolas; rotas de saúde, estado e arquitetura |

### 4.3 Limites e pendências

- **Alertas externos:** WhatsApp via Evolution API, com credencial Header Auth no n8n. O fluxo 03 enviou uma mensagem de teste recebida em 01/12; o 02 não foi retestado. O nó usa `texto` e não depende de `ALERTA_WEBHOOK_URL`. Os JSON e o gerador foram sincronizados em 01/12, usando endpoint e destinatário parametrizados.
- **Autorremediação:** `JANELA_DEMO=nao` e `AUTO_REMEDIAR=nao`. A lógica foi testada com APIs falsas, não reiniciando recursos reais por falha.
- **Falhas da API:** a API real não foi derrubada. O evento de DLQ `api_indisponivel` foi inserido como cenário controlado; republicação e predição posteriores foram reais. JSON inválido e contrato incompleto foram enviados pelo Pub/Sub real.
- **Entrega:** código e HTML publicados; 15 prints salvos; falta publicar as imagens e os registros posteriores, decidir a tag, produzir/enviar o PDF, gravar o vídeo de contingência e fazer o ensaio cronometrado. Os testes técnicos não comprovam que a apresentação cabe em nove minutos.
- **Consultas:** os arquivos preservados comprovam as verificações registradas. Não há confirmação de execução e captura de toda a coleção de dez consultas de `sql/11_consultas_finais.sql`.
- **Custos:** o lote completo leu 18.133.584.473 bytes. O saldo de créditos e o faturamento acumulado não foram reconferidos nesta revisão documental.

As correções de SQL, build, importação do n8n e túnel estão nas [notas da implantação](NOTAS_DA_IMPLANTACAO.md).

---

## 5. Repositório e cópias de trabalho

O Trabalho 3 já está dentro de `pdm-ideb-lote-streaming/Trabalho 3/`. Os comandos deste plano partem dessa pasta, não da raiz que contém os Trabalhos 2 e 3. Não é necessário clonar nem copiar novamente todo o pacote.

O HTML canônico está em [docs/arquitetura/arquitetura_interativa.html](arquitetura/arquitetura_interativa.html). A pasta externa `PDM/Trabalho 3/` mantém uma cópia idêntica desse HTML e uma cópia deste plano com os links locais ajustados. Os links de código no HTML apontam para `blob/main/Trabalho%203/`. O build do Atlas copia esse arquivo para `atlas/web/arquitetura/index.html`, preservando a rota `/arquitetura/`.

As correções e evidências foram revisadas em 01/12; veja o [registro da revisão](../evidencias/t3/revisao_pre_commit_2026-12-01.md). O commit `95c75a0` foi enviado à `main`. Depois, o Atlas recebeu a revisão `atlas-ideb-html95c75a0`, com o HTML e os links públicos conferidos. Veja o [registro da implantação](../evidencias/t3/publicacao_atlas_2026-12-01.md). Os registros posteriores de implantação e demonstração, os 15 prints e as atualizações do checklist estão reunidos nesta revisão local, aguardando push.

Os JSON do n8n e o gerador foram conferidos estruturalmente. Após os testes de 30/11, os workflows 01 e 04 na VM voltaram a `pular_escolas=-1` e `acao=iniciar`. Na demonstração de 01/12 foram usados `pular_escolas=0` e, ao encerrar, `acao=drenar`; a restauração e o salvamento dos padrões não foram reconferidos. Os JSON versionados mantêm seus padrões. Alterações futuras na interface devem ser refletidas nos JSON e no gerador antes da entrega; não sobrescreva uma edição pela regeneração sem conferir o diff.

---

## 6. Etapas, passo a passo

As etapas abaixo são um **guia de reprodução e operação**, não uma lista de implantações ainda pendentes. Base, Dataflow, Atlas e n8n já foram implantados e testados. Todas as etapas com GCP rodam no **Cloud Shell**, dentro de `pdm-ideb-lote-streaming/Trabalho 3/`, com o projeto `platinum-avenue-505512-t5` selecionado. As variáveis comuns estão em `infra/t3/variaveis.sh`. Para mudar algo sem editar o arquivo versionado, crie `infra/t3/variaveis.local.sh`.

### Etapa 0. Todos: rodar os testes locais (30 minutos, sem custo)

**Objetivo:** cada pessoa entende o que foi construído e confirma que o pacote está íntegro na sua máquina ou no Cloud Shell.

```bash
python -m venv .venv && source .venv/bin/activate
pip install "apache-beam[gcp]==2.77.0" fastapi uvicorn httpx pandas numpy google-cloud-pubsub
python dataflow/testes/teste_pipeline_local.py
python dataflow/testes/teste_streaming_local.py
python testes/teste_publicacao_prontas.py
cd atlas && pip install -r requirements-test.txt && python -m testes.teste_atlas_local && cd ..
```

Opcional, para quem cuidar do n8n: teste isolado em Linux com root e n8n 2.46.4 já disponível no PATH (ou `N8N_BIN`). Na validação foi usada a imagem oficial do n8n em Docker; as APIs são simuladas, sem acesso ao projeto:

```bash
sudo bash orquestracao/n8n/testes/rodar_testes.sh
```

**Pronto quando:** todos os testes terminam com "ok" ou "tudo certo". Para ver o Atlas no navegador: `cd atlas && python -m preparar.preparar_atlas --fonte local --saida saida_local && ATLAS_ORIGEM=saida_local MODO_AO_VIVO=simulado uvicorn app.main:app --port 8080`.

### Etapa 1. Base comum no GCP (frente A, cerca de 40 minutos)

**Concluída para o ambiente usado nos seis fluxos reais.** Os comandos seguintes servem para reprodução.

**Pré-requisito:** o Trabalho 2 está implantado (tópico `ideb-bronze-eventos`, serviço `limpeza-ideb`, job `gold-ideb`, API `api-ideb`) e os dados do fluxo estão em `gs://platinum-avenue-505512-t5-pdm-trabalho2/dados` (`infra/salvar_bronzes_fluxo.sh`, do Trabalho 2). Confira com `gcloud storage ls gs://platinum-avenue-505512-t5-pdm-trabalho2/dados/`.

```bash
bash infra/t3/10_preparar.sh
```

O que o script faz, em ordem: habilita APIs (Dataflow, Compute, IAP e as que já existiam); cria o bucket `platinum-avenue-505512-t5-pdm-trabalho3` e o repositório de imagens `pdm-trabalho3`; executa `sql/07` a `sql/10` e carrega `ref_municipios`; cria as quatro contas de serviço com os papéis abaixo; cria o tópico `ideb-escolas-prontas` com duas assinaturas (uma para o Dataflow, outra que grava a cópia crua no BigQuery); reconstrói a imagem do pipeline e atualiza o job `gold-ideb` com `TOPICO_PRONTAS`; publica o produtor como Cloud Run Job.

| Conta | Para quê | Papéis |
|---|---|---|
| `sa-dataflow-ideb` | workers do Dataflow | `dataflow.worker`, `pubsub.subscriber`, `bigquery.dataEditor`, `artifactregistry.reader`, `storage.objectAdmin` no bucket do T3 |
| `sa-n8n-ideb` | o n8n (via metadata server da VM) | `bigquery.jobUser`, `bigquery.dataEditor`, `run.developer`, `dataflow.developer`, `compute.viewer`, `pubsub.publisher`, `logging.logWriter`, `storage.objectViewer` no bucket do T3, `iam.serviceAccountUser` nas contas dos jobs e do Dataflow |
| `sa-produtor-ideb` | job do produtor | `pubsub.publisher` no tópico de bronze, leitura do bucket do T2 |
| `sa-atlas-ideb` | Atlas (serviço e job) | `bigquery.jobUser`, `bigquery.dataViewer`, `storage.objectAdmin` no bucket do T3 |
| `sa-gold-ideb` (do T2) | job da gold | ganha `pubsub.publisher` no tópico `ideb-escolas-prontas` |

**Como conferir:**

```bash
bq ls trabalho_pdm | grep -E "predicoes|dlq|janela|ops_|ref_|escolas_prontas"
gcloud pubsub subscriptions list --format='value(name)' | grep prontas
gcloud run jobs describe gold-ideb --region us-central1 | grep -A1 TOPICO_PRONTAS
gcloud run jobs list --region us-central1     # deve aparecer produtor-ideb
```

**Pronto quando:** as 10 tabelas e 7 views novas existem, as duas assinaturas existem, o job da gold tem `TOPICO_PRONTAS=ideb-escolas-prontas` e o `produtor-ideb` aparece na lista.

**Se der errado:** o script é idempotente; corrija e rode de novo. Erro de permissão logo depois de criar uma conta costuma ser propagação: espere um minuto e rode de novo.

### Etapa 2. Dataflow com chamada à API (frente A, cerca de 1 hora; é 35% da nota)

**Concluída:** job `2026-11-30_13_30_25-15992760489537240360`, 1.963 eventos previstos, estado final `JOB_STATE_DRAINED` às 18:44:13 de Brasília. Os testes de erro deixaram registros identificados na DLQ; não se espera uma tabela vazia após essa validação.

**2a. Construir o template (uma vez por versão do código):**

```bash
bash infra/t3/30_dataflow.sh construir
```

Isso constrói a imagem `ideb-dataflow:3.0.0` no Cloud Build (de 5 a 10 minutos na primeira vez) e grava a especificação em `gs://platinum-avenue-505512-t5-pdm-trabalho3/templates/ideb-predicao.json`.

**2b. Ligar o job:**

```bash
bash infra/t3/30_dataflow.sh iniciar
bash infra/t3/30_dataflow.sh status      # espere o estado Running
```

Abra o job no console (Dataflow > Jobs > `ideb-predicao-...`) e espere o grafo mostrar os passos com workers ativos (de 3 a 5 minutos).

**2c. Teste de carga controlado: republicar a gold de streaming.** A gold do Trabalho 2 já tem cerca de 1.825 escolas. Republicá-las é o melhor primeiro teste: gera uma rajada real sem depender do produtor nem da limpeza. (A republicação depende de a gold conter escolas; a validação preservou as tabelas existentes.)

```bash
gcloud run jobs execute gold-ideb --region us-central1 --args=construir_gold.py,--republicar --wait
```

**2d. Conferir no BigQuery** (consultas de `sql/11_consultas_finais.sql`):

- consulta 1 (funil): "escolas prontas na gold (eventos publicados)" e "enriquecidas pelo Dataflow com a API" devem ficar próximas;
- consulta 3 (desempenho): `escolas_por_requisicao` perto de 50 numa rajada, `ms_chamada_api_p50` na casa das centenas de milissegundos;
- consulta 5 (API x BigQuery ML): `maior_diferenca` abaixo de 0,001;
- consulta 6 (dead letter): idealmente vazia; se não, o `motivo` e o `detalhe` dizem por quê.

No console do Dataflow, em "Job metrics" > "Custom counters", estão `chamadas_api`, `predicoes_ok`, `eventos_dead_letter`, `tamanho_lote` e `latencia_chamada_ms`. **Tire print disso para o PDF.**

**2e. Teste de erro (para a seção de tratamento de erros do PDF).** Publique um evento quebrado e um fora do contrato e veja os dois na dead letter:

```bash
gcloud pubsub topics publish ideb-escolas-prontas --message='{isto nao e json'
gcloud pubsub topics publish ideb-escolas-prontas --message='{"tipo":"escola_pronta","evento_id":"teste-1","id_escola":"123","ano":2023,"escola":{}}'
```

Em seguida, a consulta 6 deve mostrar `json_invalido` e `contrato`.

**2f. Drenar ao terminar** (sempre):

```bash
bash infra/t3/30_dataflow.sh drenar
```

**Pronto quando:** a rajada de 2c aparece inteira em `silver_predicoes_stream`, a consulta 5 confirma a concordância e os erros de 2e caem na dead letter com o motivo certo.

**Se der errado:**
- o job falha ao lançar: veja "Logs" > "Job logs" no console. Erro de imagem leva ao plano B da seção 10;
- o job roda, mas nada chega: confira se o tópico recebeu mensagens (`bronze_eventos_escolas_prontas`) e se a assinatura `sub-escolas-prontas-dataflow` tem mensagens não confirmadas (console do Pub/Sub);
- tudo vai para a dead letter como `api_indisponivel`: confira a URL da API (`gcloud run services describe api-ideb --region us-central1 --format='value(status.url)'`) e se ela é pública (o padrão do Trabalho 2). Se a API estiver privada, lance com `api_autenticacao=id_token` e dê `roles/run.invoker` à `sa-dataflow-ideb`.

### Etapa 3. Atlas, o produto (frente C, cerca de 40 minutos)

**Implantado:** [Atlas no Cloud Run](https://atlas-ideb-upzhdqc3wq-uc.a.run.app), com 29.638 escolas. A atualização dos links do HTML passou nas 19 verificações locais e foi publicada e validada no Cloud Run em 01/12.

```bash
bash infra/t3/40_atlas.sh
```

O script roda `sp_predicoes_lote(2019)` (inferência em lote no BigQuery ML para cerca de 30 mil escolas), constrói a imagem do Atlas, publica e executa o job `atlas-preparar` e publica o serviço `atlas-ideb`. No fim imprime a URL.

**Como conferir:**
- `curl -s $URL/saude` responde `"status": "ok"` com o número de escolas;
- `$URL/arquitetura/` abre o mapa da arquitetura; com o n8n rodando, as peças ganham a bolinha de saúde (verde, amarela ou vermelha) da última verificação do workflow 03;
- o mapa abre; busque um município, abra uma escola e passe pelas três abas;
- o log do job registra a "diferença máxima entre pesos e ML.PREDICT": em 30/11 foi aproximadamente 2,25e-13 (o job aborta se passar de 0,001, o que protege contra modelo trocado);
- com o Dataflow ligado e alguma rajada recente, o botão **Ao vivo** mostra as escolas chegando.

**Pronto quando:** o Atlas abre em computador e celular, as três abas funcionam e o painel ao vivo mostra dados reais.

**Se der errado:** `gcloud run jobs executions list --job atlas-preparar --region us-central1` e os logs da execução. Erro de memória com as 30 mil escolas: aumente `--memory` do job para 4Gi em `40_atlas.sh`.

**Melhoria opcional (só se sobrar tempo):** carregar coordenadas reais na tabela `ref_catalogo_escolas` (Catálogo de Escolas do INEP). Sem ela, cada escola fica perto da sede do município, o que o próprio Atlas informa.

### Etapa 4. n8n na VM (frente B, cerca de 1 hora; é 25% da nota)

**Implantado e validado:** VM `n8n-ideb`, conta de dono criada, seis workflows executados e 02/03/06 publicados. O volume `vm_n8n_dados` persiste os dados. Não é necessário repetir a criação da VM ou da conta. A configuração de WhatsApp e o teste do fluxo 03 descritos em 4a/4e foram concluídos em 01/12.

**4a. WhatsApp via Evolution API — configurado na interface do n8n:** nos fluxos 02/03, usar HTTP Request com `POST /message/sendText/{instancia}`, credencial Header Auth e corpo com `number` (destinatário) e `text: $json.texto`. Ligar a saída verdadeira da condição de alerta ao nó de envio. Em `Resumo` (02), usar `alertar: problemas.length > 0`; em `Avaliar saúde` (03), `alertar: falhas.length > 0`. Publicar as alterações. Não incluir chave da API nem número pessoal em arquivos públicos. A configuração e os limites do teste estão no README da orquestração.

**Reprodução sincronizada em 01/12:** os JSON e o gerador preservam a lógica e o layout dos fluxos 02/03 exportados. Antes de importar em outra instalação, configure `WHATSAPP_URL` e `WHATSAPP_DESTINATARIO` e selecione a credencial Header Auth `EVO - IGOR`. O gerador reproduziu os seis JSON byte a byte. Nenhum segredo ou destinatário pessoal está nos arquivos.

**4b. Criar a VM e subir o n8n:**

```bash
bash infra/t3/50_vm_n8n.sh
```

Em uma instalação nova, o script cria a regra de firewall que só aceita o IAP, cria a VM `n8n-ideb` (`e2-small`, Debian 12, conta `sa-n8n-ideb`), instala o Docker, copia `orquestracao/n8n/` para a VM, gera o `.env` com os valores do projeto, sobe o n8n, importa os 6 workflows e publica os agendados (02, 03 e 06).

**4c. Acessar a interface:**

```bash
bash infra/t3/50_vm_n8n.sh tunel     # deixe este terminal aberto
```

Abra http://localhost:5678 e entre com a conta de dono já criada pelo usuário. Em uma instalação nova, crie a conta somente no primeiro acesso. Quem não tem o `gcloud` instalado no computador pode abrir o túnel no próprio Cloud Shell com `PORTA_LOCAL=8080 bash infra/t3/50_vm_n8n.sh tunel` e usar a "Visualização da Web" na porta 8080. O encaminhamento SSH sobre IAP precisa continuar aberto. Se a visualização mostrar que não há servidor na porta 8080, reabra o túnel e confira a prontidão do n8n. Fechar o túnel não desliga a VM nem os agendamentos. Testem o acesso no computador e na rede da apresentação.

**4d. Validação manual dos seis workflows — já concluída em 30/11.** Para reproduzir, olhar o resultado de cada nó:

1. **03 Saúde**: deve terminar com a maioria das linhas "ok". Com o Dataflow desligado e `JANELA_DEMO=nao`, o Dataflow aparece como "alerta", o que é esperado;
2. **04 Ligar ou drenar** com `acao = iniciar`: confere no console que o job apareceu; mantenha-o ativo para os testes 01/06 e use `drenar` apenas ao terminar;
3. **02 Lote diário**: deve rodar o lote, o MERGE, as checagens e o job do Atlas;
4. **01 Gerar eventos** com o Dataflow ligado e `pular_escolas=0` no conjunto atual: depois de 90 s, o nó "Resumo" mostra as predições nos cinco minutos anteriores. Esse total pode incluir eventos anteriores e não comprova, sozinho, a conclusão do produtor; confira também a execução do Cloud Run Job;
5. **06 Reprocessar**: se a dead letter não tiver `api_indisponivel`, termina sem fazer nada (correto);
6. **05 Lote sob demanda**: **só se a equipe quiser mostrar**; ele refaz as silvers e a gold do Trabalho 1 e lê tabelas grandes (a bronze de docentes tem cerca de 134 milhões de linhas). Essa execução já está registrada em 30/11 e pode ser mostrada sem refazer o lote na apresentação.

**4e. Envio ao WhatsApp validado em 01/12:** foi usada uma saída temporária em `Avaliar saúde`, com `alertar=true`, `remediar_gold=false` e texto identificado como teste. Executou-se o caminho até o nó de WhatsApp: a API aceitou a mensagem e o usuário confirmou o recebimento. Os dados temporários foram desafixados e limpos ao final. O teste não reiniciou Dataflow/gold e não simulou indisponibilidade real. O envio pelo 02 não foi retestado, por decisão do usuário.

**Pronto quando:** os 6 workflows aparecem na interface, os 3 agendados estão publicados, cada um rodou pelo menos uma vez com sucesso, `ops_execucoes` e `ops_saude_servicos` têm linhas (consultas 9 e 10). O recebimento no WhatsApp pelo fluxo 03 está confirmado. Não apresentar o envio do fluxo 02 como testado após a mudança de canal.

**Se der errado:**
- os workflows não aparecem: confira a importação e a conta de dono. Para reimportar, pare o serviço e use `docker compose run --rm -T --no-deps`, como documentado no [README da orquestração](../orquestracao/README.md). Importar com o servidor ativo causou `SQLITE_BUSY`;
- um nó HTTP devolve 403: o corpo diz a permissão que faltou (seção 4.2, item 1);
- o nó "Token GCP" falha: a VM precisa ter sido criada com `--scopes cloud-platform` e a conta `sa-n8n-ideb`;
- editou um workflow agendado na interface: clique em "Publish", senão o agendamento continua na versão anterior.

### Etapa 5. Ensaio ponta a ponta (todos, 2 horas, duas vezes)

**Pendente: ensaio cronometrado com a pessoa que apresenta.** A validação técnica de 30/11 já percorreu o caminho completo, mas não foi uma apresentação cronometrada.

**Preparação usando o estado atual, sem limpar tabelas:** ligue o Dataflow com antecedência, confirme os workers, escolha `pular_escolas=0` no workflow 01 para repetir as primeiras 50 escolas e aqueça os serviços. Confirme a conclusão do produtor e as predições recentes antes de começar a contagem do tempo. A partida a frio pode ultrapassar a espera de 90 s do workflow.

Zerar as tabelas é uma alternativa para criar um cenário novo, não um pré-requisito de ensaio. Isso elimina resultados existentes e exige uma decisão específica da equipe após preservar as evidências. Não foi feito durante esta validação.

Depois, siga o roteiro de `docs/ROTEIRO_APRESENTACAO.md` com cronômetro, com a pessoa que vai apresentar. Anotem onde passou do tempo e o que travou.

**Pronto quando:** o roteiro inteiro cabe em 9 minutos, duas vezes seguidas, sem intervenção de outra pessoa.

### Etapa 6. Evidências e documentação (frente D, ao longo da semana)

Os 19 arquivos históricos de resultados/logs e os **15 prints** estão relacionados no [índice de evidências](../evidencias/t3/LEIAME.md). A coleta de imagens foi concluída em 01/12: grafo e métricas do Dataflow, seis workflows, execuções de 01/02/03/06, predições/comparação/gold/DLQ no BigQuery e quatro telas do Atlas.

O [registro de 01/12](../evidencias/t3/validacao_demonstracao_2026-12-01.md) documenta o replay, o painel Ao vivo e o novo Dataflow **Drained**, com zero workers. As imagens 01/02 retratam o job histórico já drenado; os contadores históricos permanecem nos arquivos de métricas, sem um print específico de contadores. A coleção não representa todas as dez consultas de `sql/11`.

Falta selecionar as imagens para o PDF e publicar o conjunto final. O WhatsApp pode ser apresentado como envio controlado do fluxo 03, recebido e confirmado em 01/12, sem print adicional. Mantenham separados os testes locais com falhas simuladas, a validação de 30/11 e a demonstração de 01/12.

### Etapa 7. Congelar o código e entregar (todos)

- Código revisado e publicado na `main` em `95c75a0`. Pendente: incluir os 15 prints e os registros posteriores de implantação/demonstração e criar a tag `t3-entrega` quando a versão de entrega estiver congelada.
- Terça, 01/12: PDF final (seção 11), com o link do repositório na capa.
- Quarta, 02/12: entrega até as 20h (folga de 4 horas antes do prazo).

### Etapa 8. Depois de cada ensaio e depois da apresentação

Em 30/11, o Dataflow foi drenado e o job contínuo da gold foi cancelado, mas **a VM do n8n foi mantida ligada**, conforme combinado. Em 01/12, a drenagem do novo Dataflow foi confirmada com zero workers e a execução `gold-ideb-9xqjj` foi cancelada separadamente, com zero tarefas em execução. O comando de pausa completa abaixo também desliga essa VM: use quando a equipe decidir encerrar os agendamentos. Ele não descreve uma ação executada nesta revisão.

```bash
bash infra/t3/90_desligar.sh pausar     # drena o Dataflow, para a VM, tira a instância quente do Atlas
gcloud run services update api-ideb --region us-central1 --min-instances 0
```

Depois da nota publicada, `bash infra/t3/90_desligar.sh remover` desfaz o Trabalho 3 e deixa tabelas, bucket e imagens como evidência.

---

## 7. Divisão do trabalho em quatro frentes

As frentes são independentes até o primeiro ensaio integrado. Cada uma tem uma pessoa responsável e um "segundo" que revisa. A pessoa que apresenta não deve ser a única que sabe operar a demonstração.

| Frente | Escopo | Pastas | Peso que protege | Responsável | Revisor |
|---|---|---|---|---|---|
| A. Streaming enriquecido | Etapas 1 e 2; consultas de `sql/11`; números de desempenho | `dataflow/`, `pipeline/`, `sql/`, `infra/t3/10`, `30` | 35% | (definir) | (definir) |
| B. Orquestração | Etapa 4; notificações pelo WhatsApp; prints dos workflows; teste do acesso por túnel no computador de quem apresenta | `orquestracao/`, `infra/t3/50`, `90` | 25% | (definir) | (definir) |
| C. Produto Atlas | Etapa 3; textos da interface; conferência em celular; (opcional) catálogo de escolas | `atlas/`, `infra/t3/40` | parte dos 35% (front-end) e a apresentação | (definir) | (definir) |
| D. Documentação e apresentação | Etapas 6 e 7; PDF; roteiro; cronômetro dos ensaios; checklist de entrega | `docs/`, `evidencias/`, `README.md` | 10% + 30% (qualidade do repositório) | quem vai apresentar | (definir) |

Sugestão: quem apresenta fica com a frente D, porque é quem mais precisa entender o todo, e acompanha os ensaios das frentes A e B.

---

## 8. Cronograma até a apresentação

| Dia | Situação / atividade | Marco |
|---|---|---|
| seg 30/11 | concluído: implantação, seis workflows, Dataflow, consolidação, coleta dos logs e atualização documental | evidências técnicas preservadas; não equivale a ensaio cronometrado |
| ter 01/12 | proposto: capturas, validação do WhatsApp, revisão/publicação do código e HTML, PDF e primeiro ensaio cronometrado | material revisado e roteiro ajustado |
| qua 02/12 | proposto: conferir links e entregar até 20h, com folga para o prazo de 23h59 | confirmação da entrega |
| qui 03/12 | proposto: ensaio no computador e na rede da apresentação, vídeo de contingência | roteiro de até nove minutos |
| sex 04/12 | apresentação | demonstração ao vivo em até dez minutos |

Os responsáveis e horários dos ensaios ainda precisam ser definidos. As datas acima não registram atividades futuras como concluídas.

---

## 9. Custos e como mantê-los baixos

O plano original continha estimativas de tabela consultadas em 23/11: cerca de US$ 0,0168/h para a VM `e2-small` e US$ 0,17/h de worker Dataflow, mais Streaming Engine. Esses números são **referências históricas de planejamento**, não uma apuração da fatura, garantia de camada gratuita ou confirmação de saldo de créditos.

Estado observado ao encerrar a validação de 30/11:

- Dataflow drenado; execução contínua da gold cancelada.
- VM do n8n mantida ligada, com três workflows agendados. Fechar o Cloud Shell não interrompe essa cobrança nem as consultas dos agendamentos.
- Lote completo executado uma vez na validação, com 18.133.584.473 bytes processados; não precisa ser reexecutado durante a apresentação.
- BigQuery, Cloud Run, armazenamento e imagens podem continuar gerando consumo. O saldo de créditos e a fatura precisam ser consultados no faturamento antes de afirmar que os créditos cobrem todo o período.

Drene o Dataflow ao terminar cada sessão e decida quando parar a VM. O script `90_desligar.sh pausar` para também o n8n; não o execute enquanto a equipe quiser manter os agendamentos. Um alerta de orçamento pode ajudar a acompanhar o consumo, mas não foi configurado nem validado nesta revisão.

---

## 10. Riscos e plano B

| Risco | Chance | Efeito | Prevenção | Plano B |
|---|---|---|---|---|
| O Flex Template não constrói (nome da imagem base, versão) | média | sem o workflow 04 | build já validado em 30/11; preservar a imagem testada | rodar o mesmo pipeline com `DataflowRunner` direto do Cloud Shell (comando no topo de `dataflow/main.py`); continua sendo Dataflow, e o 04 passa a só drenar |
| Workers demoram para subir na hora | alta, se ligar em cima da hora | 3 a 5 minutos de tela parada | ligar pelo workflow 04 de 20 a 30 minutos antes | mostrar o job já ligado e contar que o 04 o ligou |
| Partida a frio da API ou do Atlas | média | 10 a 20 s na primeira chamada | `--min-instances 1` na véspera | |
| Fluxo esgotado (as 2.000 escolas já enviadas) | alta, depois de vários ensaios | o 01 para com mensagem | selecionar replay explícito com `pular_escolas=0` (Etapa 5) | `--republicar` na gold (Etapa 2c) gera uma rajada sem o produtor |
| Rede da sala ou túnel IAP falhando | média | sem acesso ao n8n | testar o túnel na véspera, no computador e na rede do dia | 15 prints já salvos; PDF e vídeo do ensaio ainda a produzir |
| Passar de 10 minutos | alta sem ensaio | zero em Apresentação | dois ensaios cronometrados; roteiro de 9 minutos | cortar as partes marcadas como "corta se atrasar" no roteiro |
| Permissão faltando | média na primeira vez | 403 em algum nó | Etapa 4d completa antes do ensaio | ler o erro, conceder o papel |
| Custo esquecido ligado | baixa | alguns dólares por dia | drenar Dataflow; parar a VM quando os agendamentos não forem necessários | alerta de orçamento |
| Alguém edita um workflow na interface e o JSON do repositório fica velho | média | entregável desatualizado | regra da seção 5 | exportar de novo antes da tag |

**Gravem a demonstração do 2º ensaio** (gravador de tela, 9 minutos). Se tudo falhar no dia, a pessoa narra o vídeo. Não é o ideal, mas é muito melhor que uma tela de erro.

---

## 11. O PDF e a apresentação

### 11.1 O PDF (sugestão: até 10 slides, um por minuto)

1. **Capa:** título, equipe, disciplina, **link do GitHub**.
2. **O problema e o que mudou:** do Trabalho 2 para o 3 em uma frase; o que o enunciado pedia.
3. **Arquitetura:** o diagrama (`docs/img/arquitetura_t3.png`), com as peças novas destacadas. Na apresentação, este slide é substituído pela arquitetura interativa (`/arquitetura/` no Atlas, modo Apresentar), percorrendo a história "O caminho de uma escola" com a seta do teclado.
4. **Dataflow por dentro:** as etapas (validar, agrupar, chamar a API, anexar, gravar, dead letter) e os números reais (escolas por requisição, latência p50 e p95, chamadas por evento).
5. **Tratamento de erros:** os quatro motivos da dead letter e o caminho de cada um; o reprocessamento pelo 06.
6. **Orquestração:** os 6 workflows numa tabela e o print de um deles.
7. **Saúde e alertas:** registros reais em `ops_saude_servicos` (consulta 9); envio controlado pelo WhatsApp no fluxo 03 com recebimento confirmado; o envio do 02 não foi retestado.
8. **Integração com Silver/Gold:** `gold_predicoes_ideb` com as duas origens e a concordância API x BigQuery ML (consulta 5).
9. **O produto:** o Atlas com o painel ao vivo.
10. **Qualidade, limitações e próximos passos:** testes, sem chaves, o que é aproximado (dados do fluxo, posições, custos das ações).

**Números já disponíveis para os slides:** 1.963 eventos previstos (não escolas únicas), 88 janelas, lote máximo de 50 e p50 de 79,29 ms da chamada à API; 1.825 versões atuais comparadas com BQML, diferença máxima 5,64e-7; 29.638 escolas no Atlas. A latência da chamada HTTP não é a latência total desde a bronze. Não preencher p95 ou contagem de chamadas com estimativas: usar medições identificadas por execução. Os indicadores do print Ao vivo de 01/12 pertencem a outra janela e não substituem as métricas históricas de 30/11.

### 11.2 A apresentação

O roteiro minuto a minuto, com o que dizer e o que clicar, está em [ROTEIRO_APRESENTACAO.md](ROTEIRO_APRESENTACAO.md). A regra de ouro: **a demonstração ao vivo é a prova dos 60% da prática**, então ela vem cedo (a partir do minuto 2) e exige aquecimento antes de começar: os 90 segundos de espera do workflow não garantem que um produtor iniciado a frio já terminou.

---

## 12. Perguntas prováveis do professor

**Por que o Dataflow não lê direto os eventos brutos?** Porque a API precisa da escola completa (85 features), que só existe depois da junção com estado das cinco fontes no job da gold. O Dataflow consome o evento de domínio que a gold publica. Assim a lógica de junção tem um dono só.

**Quantas chamadas à API vocês fazem?** Uma para até 50 escolas. Numa rajada de 1.825 escolas o mínimo seria 37 chamadas; com os 4 fragmentos e a espera máxima de 2 s, o número real fica um pouco acima disso (consulta 3 mostra o valor medido).

**E se a API cair?** Novas tentativas com espera exponencial para 429 e 5xx, respeitando `Retry-After`. Se continuar fora, o lote vai para a dead letter como `api_indisponivel` e o workflow 06 republica no tópico a cada 30 minutos. O 03 verifica a saúde a cada cinco minutos e grava no BigQuery. O envio ao WhatsApp foi configurado nos fluxos 02/03 na interface e validado com mensagem de teste no 03. As falhas HTTP foram testadas localmente; no GCP foi validada a recuperação de uma entrada controlada da DLQ.

**E se uma escola vier com dado errado?** Se o erro é de formato, ela nem chega à API (contrato validado no Dataflow). Se a API recusar (422), o lote é dividido ao meio até isolar a escola; as outras seguem e ela vai para a dead letter com o detalhe do erro.

**Exatamente uma vez?** Pelo menos uma vez, como o Pub/Sub. Cada evento tem `evento_id` e a view `vw_predicoes_dedup` resolve duplicatas.

**Por que n8n e não Airflow?** O enunciado aceita os dois. Para os seis fluxos deste trabalho, escolhemos n8n com execução contínua na VM, dados persistentes e interface visual que permite acompanhar cada etapa da demonstração.

**Como o n8n se autentica no GCP?** Pelo metadata server da VM, com a conta `sa-n8n-ideb`. Não há chave JSON em lugar nenhum, e a interface só é acessível por túnel IAP.

**A predição da API é a mesma do BigQuery ML?** A comparação direta das 1.825 versões atuais da gold em 30/11 teve diferença máxima de 5,63847864398781e-7, sem divergência acima de 0,001. A view teve 1.826 correspondências históricas, incluindo o evento de teste. Concordância entre implementações não é uma medida de acurácia contra o IDEB observado.

**Os dados são reais?** São registros reais de 2019 com ruído e defeitos controlados, gravados como ano 2023. O Atlas mostra as escolas reais de 2019 da gold histórica.

**Quanto custa?** As referências históricas estão na seção 9; o valor efetivo depende do tempo de execução e das consultas. O saldo de créditos não foi reconferido nesta revisão.

---

## 13. Checklists

### Concluído e documentado em 30/11

- [x] Seis workflows executados no GCP; 02, 03 e 06 publicados.
- [x] Dataflow consumiu Pub/Sub, chamou a API e gravou predições/janelas no BigQuery.
- [x] API × BQML conferidos nas 1.825 versões atuais; cinco checagens de qualidade aprovadas.
- [x] DLQ de JSON/contrato e recuperação de evento controlado validadas; limites registrados.
- [x] Lote completo executado e contagens históricas preservadas, sem retreinar modelo.
- [x] Atlas publicado com 29.638 escolas e preparação final concluída.
- [x] 19 arquivos de evidência, relatório e consultas reproduzíveis preservados.
- [x] Parâmetros de 01/04 restaurados; gerador e seis JSON conferidos.
- [x] HTML interno e externo iguais, nome e links corrigidos; rota testada localmente.
- [x] README, plano, roteiro e documentação dos componentes atualizados.

### Antes de entregar (meta interna: 02/12 às 20h; prazo oficial: 23h59)

- [x] Revisar as alterações antes do commit (01/12): código, arquivos de entrega, links e teste do Atlas.
- [x] Fazer commit e publicar o código revisado na `main` (`95c75a0`).
- [x] Reunir em commit os 15 prints, registros de implantação/demonstração, migração WhatsApp e guia de execução da equipe.
- [ ] Fazer push desta revisão; definir/criar a tag `t3-entrega`.
- [x] Publicar a atualização do HTML no Atlas e conferir os links públicos (01/12).
- [x] Salvar e indexar os 15 prints de Dataflow, workflows, consultas selecionadas do BigQuery e Atlas (01/12).
- [x] Repetir o fluxo ao vivo e confirmar o novo Dataflow Drained com zero workers (01/12).
- [x] Conferir e cancelar a execução contínua `gold-ideb-9xqjj` após o replay de 01/12; estado Cancelada e zero tarefas em execução confirmados.
- [ ] Conferir os parâmetros salvos de 01/04 após o replay de 01/12.
- [x] Configurar WhatsApp na interface e confirmar recebimento de teste pelo fluxo 03; envio do 02 não retestado por decisão do usuário.
- [x] Sincronizar os JSON e o gerador dos fluxos 02/03 com a configuração de WhatsApp da interface (01/12; parâmetros portáveis e comparação com os exports).
- [x] Republicar o HTML da arquitetura no Atlas com a referência ao WhatsApp (01/12; revisão `atlas-ideb-wa20261201201150`, seis rotas HTTP 200).
- [x] Conferir os arquivos candidatos ao commit em 01/12: nenhuma credencial real identificada; deixar o `.DS_Store` da raiz fora da seleção.
- [ ] PDF com equipe, link do GitHub, arquitetura, resultados reais e limitações (sugestão: até dez slides).
- [ ] PDF entregue e confirmação guardada.

### Véspera (03/12)

- [ ] Ensaio cronometrado no computador e na rede do dia; roteiro em até nove minutos.
- [ ] Túnel IAP e login no n8n testados nesse computador.
- [ ] Definir `JANELA_DEMO` para o ensaio; autorremediação só se houver decisão e teste específicos.
- [ ] Replay configurado explicitamente com `pular_escolas=0`, pois o avanço automático está esgotado.
- [ ] Vídeo do ensaio salvo localmente e PDF disponível para contingência.

### Dia da apresentação, 30 minutos antes

- [ ] Confirmar VM ligada, túnel aberto e n8n logado.
- [ ] Workflow 04 em `iniciar`; Dataflow Running com workers processando.
- [ ] API, Atlas, produtor e gold aquecidos; conferir conclusão do produtor.
- [ ] Execução recente de 01 com resultados no BigQuery e no painel Ao vivo (última hora).
- [ ] Abas do roteiro abertas; WhatsApp identificado como teste controlado do fluxo 03.

### Depois da apresentação

- [ ] Drenar Dataflow e encerrar a execução contínua da gold após concluir o processamento.
- [ ] Parar a VM quando a equipe não precisar mais dos agendamentos (`90_desligar.sh pausar`).
- [ ] Se foram aumentadas, retornar as instâncias mínimas da API e do Atlas a zero.

---

## 14. Decisões que a equipe precisa tomar

1. Quem apresenta, quem fica de apoio e responsáveis/revisores da seção 7.
2. Horários dos ensaios cronometrados antes da entrega e na véspera da apresentação.
3. Como apresentar a notificação pelo WhatsApp: recebimento do teste do fluxo 03 confirmado; fluxo 02 configurado pelo usuário, sem novo teste de envio. O monitoramento no BigQuery já foi validado.
4. Se haverá autorremediação real na demonstração. Hoje está desabilitada; não é necessário habilitá-la para mostrar os seis workflows já testados.
5. Mostrar o workflow 05 por sua execução registrada, evitando repetir a consulta pesada durante os dez minutos.
6. Quando congelar a versão final de entrega e quando desligar a VM após o período combinado. Código e HTML já foram publicados.
