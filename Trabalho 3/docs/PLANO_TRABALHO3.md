# Trabalho 3: plano de execução da equipe

**Entrega:** quarta-feira, 02/12/2026, até 23h59 (PDF com o link do GitHub + repositório)
**Apresentação:** sexta-feira, 04/12/2026, no máximo 10 minutos, uma pessoa apresenta. Passou de 10 minutos, a nota de Apresentação é zero.
**Situação em 23/11:** todo o código do Trabalho 3 está escrito e testado localmente, sem GCP. **Nada do Trabalho 3 foi implantado ainda.** Implantar, ensaiar, colher evidências e montar o PDF é o trabalho dos próximos dias, e é o que este documento organiza.

Este documento é para a equipe. Ele explica o que o professor pede, como cada pedido está sendo atendido, o que já está pronto, o que falta, e em que ordem fazer. Cada etapa tem os comandos, como conferir que deu certo e o que fazer se não der.

---

## Sumário

1. [O que o enunciado pede e como pontua](#1-o-que-o-enunciado-pede-e-como-pontua)
2. [Matriz: requisito, implementação, evidência](#2-matriz-requisito-implementação-evidência)
3. [A arquitetura e as decisões que a sustentam](#3-a-arquitetura-e-as-decisões-que-a-sustentam)
4. [O que está pronto e o que falta](#4-o-que-está-pronto-e-o-que-falta)
5. [Como levar esta pasta para o repositório](#5-como-levar-esta-pasta-para-o-repositório)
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
| R10 | Monitorar a saúde dos serviços e jobs do Cloud Run | 03 a cada 5 minutos: `/saude` da API, serviços prontos, última execução de cada job, gold rodando, Dataflow ativo, checagens no BigQuery; histórico em `ops_saude_servicos`, alerta no Discord, autorremediação opcional | `03_saude_e_alertas.json` | consulta 9 e um alerta no Discord |
| R11 | Rodar em produção e demonstrar ao vivo | tudo implantado por `infra/t3/`; roteiro de 10 minutos | `infra/t3/`, `docs/ROTEIRO_APRESENTACAO.md` | a própria apresentação |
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

**Versão interativa: [docs/arquitetura/index.html](arquitetura/index.html).** Abra o arquivo no navegador (ou, depois da Etapa 3, em `URL_DO_ATLAS/arquitetura/`). Cada peça clicada mostra o que faz, os números, as ligações, os arquivos no repositório e um comando ou SQL para conferir. As cinco histórias guiadas percorrem o sistema passo a passo e o botão **Requisitos** acende no diagrama onde cada item da matriz da seção 2 é atendido. É a melhor forma de cada pessoa da equipe entender o todo antes de implantar, e é o slide de arquitetura da apresentação (seção 11). Quando servida pelo Atlas, a página lê `/api/estado` e pinta cada peça com o resultado da última verificação do workflow 03 do n8n (verde, amarelo ou vermelho).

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

**D4. Duas inferências do mesmo modelo, conferidas entre si.** O streaming usa a API (é o que o enunciado pede). O lote histórico usa `ML.PREDICT` no BigQuery (mais barato para 30 mil escolas de uma vez e sem tráfego HTTP). A view `vw_comparacao_api_bqml` compara as duas para as mesmas escolas e versões, e a checagem `divergencia_api_bqml_24h` do workflow 03 alerta se passarem de 0,001. No Trabalho 2 a diferença medida foi de no máximo 5e-7.

**D5. n8n numa VM pequena, e não Airflow.** O Cloud Composer custa algumas centenas de dólares por mês e demora cerca de 25 minutos para subir. Rodar o n8n no Cloud Run também não serve: os agendamentos precisam de um processo sempre ligado e o banco SQLite do n8n se perderia a cada nova instância. Uma `e2-small` custa cerca de US$ 0,017 por hora, fica parada fora dos ensaios e mostra cada workflow como um desenho legível na tela. O enunciado aceita os dois orquestradores.

**D6. Sem chave de conta de serviço em lugar nenhum.** O n8n pede o token ao metadata server da VM (conta `sa-n8n-ideb`, escopo `cloud-platform`) e chama as APIs REST do Google com `Authorization: Bearer`. A interface do n8n não tem IP público: só o intervalo do IAP (35.235.240.0/20) chega na porta 5678. É um ponto de segurança fácil de explicar e que costuma impressionar.

**D7. O SQL dos workflows mora em procedimentos versionados.** Cada nó do BigQuery no n8n faz só `CALL trabalho_pdm.sp_...()`. O SQL fica em `sql/09` e `sql/10`, revisado como código, e o workflow fica curto e legível (critério de código). `sql/10` é gerado a partir dos próprios arquivos de `lote/`, então o lote continua com uma única fonte de verdade.

**D8. A dead letter nunca é atualizada.** Linhas recém-inseridas por streaming ficam num buffer onde o BigQuery não aceita `UPDATE`. Em vez de marcar a linha como reprocessada, o workflow 06 grava em `ops_dlq_reprocessados`, e `vw_dlq_pendente` mostra o que falta. Simples e sem erro de buffer.

**D9. O Atlas é o front-end do enunciado.** A POC do mapa virou um serviço no Cloud Run com o mesmo visual, agora alimentado pelo BigQuery: um job gera os dados do mapa a partir do modelo e da gold, e o painel "Ao vivo" mostra o resultado do Dataflow em tempo real. É a parte da apresentação que dá sentido ao resto: mostra para que serve a predição.

### 3.3 Uma observação sobre os dados, para todos falarem igual

Os eventos do fluxo continuam sendo **registros reais de 2019 com ruído e defeitos controlados, gravados como ano 2023**, com código próprio (UF + 99 + sequência). É a mesma descrição do Trabalho 2 e deve ser repetida sem variação. O Atlas mostra as **escolas reais de 2019** da gold histórica (cerca de 30 mil) com a predição em lote. O painel "Ao vivo" mostra as escolas do fluxo, que por terem código próprio aparecem perto da sede do município e não abrem o cartão de uma escola real.

O fluxo tem **2.000 escolas**. O workflow 01 descobre sozinho a próxima escola ainda não enviada (consulta a maior `escola_seq` em `bronze_stream_eventos`), então cada execução manda escolas novas. Quando as 2.000 acabarem, o workflow para com uma mensagem clara e é hora de zerar as tabelas de streaming (Etapa 5). Reenviar escolas já enviadas não gera eventos novos, porque a gold não muda de versão com dado idêntico.

---

## 4. O que está pronto e o que falta

### 4.1 Pronto e testado localmente

| Peça | Estado | Como foi testado |
|---|---|---|
| Publicação das escolas prontas no job da gold | pronto | `testes/teste_publicacao_prontas.py`: 200 eventos no 1º ciclo, 0 nos seguintes, todos passam no contrato do Dataflow |
| Dataflow `ideb-predicao` | pronto | `teste_pipeline_local.py` (12 verificações, 300 escolas + 5 defeituosas, 503 e 422 injetados, 21 chamadas para 305 eventos) e `teste_streaming_local.py` (TestStream, 3 janelas) |
| Flex Template (Dockerfile, metadata.json) | escrito, **não construído** | só o GCP confirma (Etapa 2) |
| SQL 07 a 11 | escrito, sintaxe conferida com um parser de BigQuery | **não executado no BigQuery real** (Etapa 1) |
| 6 workflows do n8n | prontos | importados e executados num n8n 2.46.4 real contra um servidor falso das APIs do Google: 15 execuções, 49 verificações, caminhos de sucesso e de falha |
| Atlas (serviço e job) | pronto | `teste_atlas_local.py` (19 verificações; reproduz a POC escola a escola) e a página aberta num navegador sem cabeça, em computador e celular |
| Arquitetura interativa | pronta | aberta num navegador sem cabeça nos temas claro e escuro, no celular e servida pelo Atlas com `/api/estado` simulado |
| Scripts de implantação `infra/t3/` | escritos, sintaxe conferida | **não executados** |
| README com diagrama | pronto | |
| PDF, evidências, ensaios | **a fazer** | |

### 4.2 O que só o GCP real vai confirmar

Testes locais pegam a maior parte dos erros de lógica, mas estes pontos dependem do ambiente real. São os primeiros lugares para olhar se algo falhar:

1. **Permissões (IAM).** `10_preparar.sh` concede os papéis que o desenho precisa (tabela na Etapa 1). Se uma chamada do n8n voltar 403, o corpo da resposta diz qual permissão faltou; conceda o papel e rode de novo.
2. **Imagem do Flex Template.** O `dataflow/Dockerfile` copia o lançador de `gcr.io/dataflow-templates-base/python312-template-launcher-base` e o entrypoint de `apache/beam_python3.12_sdk:2.77.0`. Se o Cloud Build não achar alguma imagem, confira o nome na documentação "Flex Template base images" e ajuste a linha. Plano B na seção 10.
3. **`CALL` pelo `jobs.query`.** O n8n lê o resultado do último `SELECT` de cada procedimento. Se o procedimento demorar mais que 120 s, a resposta volta com `jobComplete: false` e o workflow registra "falha"; para o lote pesado já usamos `jobs.insert` com laço (workflow 05).
4. **Assinatura BigQuery do tópico novo.** A tabela `bronze_eventos_escolas_prontas` foi criada com o esquema que o Pub/Sub exige com `--write-metadata`. Se a criação da assinatura reclamar de esquema, compare com `bronze_stream_eventos` do Trabalho 2.
5. **Tempo de partida do Dataflow.** Os workers de streaming levam de 3 a 5 minutos para começar a processar. Ligue antes.

---

## 5. Como levar esta pasta para o repositório

Esta pasta é uma cópia do repositório `Giuliohbb/pdm-ideb-lote-streaming` (commit `93af16e`) com o Trabalho 3 por cima. Arquivos novos ou alterados:

- **novos:** `dataflow/`, `orquestracao/`, `atlas/`, `infra/t3/`, `produtor/Dockerfile`, `sql/07` a `sql/11`, `sql/gerar_procedimento_lote.py`, `testes/teste_publicacao_prontas.py`, `docs/PLANO_TRABALHO3.md`, `docs/ROTEIRO_APRESENTACAO.md`, `docs/img/`
- **alterados:** `README.md` (seção do Trabalho 3 no topo), `.gitignore`, `pipeline/construir_gold.py` (publica as escolas prontas), `pipeline/requirements.txt` (cliente do Pub/Sub)

Uma pessoa faz isto, uma vez:

```bash
git clone https://github.com/Giuliohbb/pdm-ideb-lote-streaming.git
cd pdm-ideb-lote-streaming
git checkout -b trabalho3
# descompacte o zip numa pasta ao lado e copie por cima (rsync preserva o .git do clone):
rsync -a --exclude .git ../pdm_trabalho3/ ./
git status            # deve listar só os arquivos da lista acima
git add -A && git commit -m "Trabalho 3: Dataflow com chamada à API, orquestração n8n e Atlas"
git push -u origin trabalho3
```

Depois do primeiro ensaio que der certo, abram um pull request para `main` e façam o merge. O link do PDF deve apontar para a `main`.

**Combinem uma regra simples:** cada frente trabalha nas suas pastas (seção 7) e faz commits pequenos. Os JSON do n8n são o entregável: se alguém editar um workflow na interface, exporte e sobrescreva o JSON no mesmo dia.

---

## 6. Etapas, passo a passo

Todas as etapas com GCP rodam no **Cloud Shell**, na raiz do repositório, com o projeto `platinum-avenue-505512-t5` selecionado. As variáveis comuns estão em `infra/t3/variaveis.sh`. Para mudar algo sem editar o arquivo versionado, crie `infra/t3/variaveis.local.sh`.

### Etapa 0. Todos: rodar os testes locais (30 minutos, sem custo)

**Objetivo:** cada pessoa entende o que foi construído e confirma que o pacote está íntegro na sua máquina ou no Cloud Shell.

```bash
python -m venv .venv && source .venv/bin/activate
pip install "apache-beam[gcp]==2.77.0" fastapi uvicorn httpx pandas numpy google-cloud-pubsub
python dataflow/testes/teste_pipeline_local.py
python dataflow/testes/teste_streaming_local.py
python testes/teste_publicacao_prontas.py
cd atlas && pip install -r requirements.txt && python -m testes.teste_atlas_local && cd ..
```

Opcional, para quem cuidar do n8n (Linux com root, Node 24):

```bash
npm install -g n8n@2.46.4
sudo bash orquestracao/n8n/testes/rodar_testes.sh
```

**Pronto quando:** todos os testes terminam com "ok" ou "tudo certo". Para ver o Atlas no navegador: `cd atlas && python -m preparar.preparar_atlas --fonte local --saida saida_local && ATLAS_ORIGEM=saida_local MODO_AO_VIVO=simulado uvicorn app.main:app --port 8080`.

### Etapa 1. Base comum no GCP (frente A, cerca de 40 minutos)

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

**2c. Teste de carga controlado: republicar a gold de streaming.** A gold do Trabalho 2 já tem cerca de 1.825 escolas. Republicá-las é o melhor primeiro teste: gera uma rajada real sem depender do produtor nem da limpeza. (Faça isso antes de zerar as tabelas de streaming; com a gold vazia não há o que republicar.)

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

```bash
bash infra/t3/40_atlas.sh
```

O script roda `sp_predicoes_lote(2019)` (inferência em lote no BigQuery ML para cerca de 30 mil escolas), constrói a imagem do Atlas, publica e executa o job `atlas-preparar` e publica o serviço `atlas-ideb`. No fim imprime a URL.

**Como conferir:**
- `curl -s $URL/saude` responde `"status": "ok"` com o número de escolas;
- `$URL/arquitetura/` abre o mapa da arquitetura; com o n8n rodando, as peças ganham a bolinha de saúde (verde, amarela ou vermelha) da última verificação do workflow 03;
- o mapa abre; busque um município, abra uma escola e passe pelas três abas;
- o log do job deve mostrar "diferença máxima entre pesos e ML.PREDICT" na casa de 1e-6 (o job aborta se passar de 0,001, o que protege contra modelo trocado);
- com o Dataflow ligado e alguma rajada recente, o botão **Ao vivo** mostra as escolas chegando.

**Pronto quando:** o Atlas abre em computador e celular, as três abas funcionam e o painel ao vivo mostra dados reais.

**Se der errado:** `gcloud run jobs executions list --job atlas-preparar --region us-central1` e os logs da execução. Erro de memória com as 30 mil escolas: aumente `--memory` do job para 4Gi em `40_atlas.sh`.

**Melhoria opcional (só se sobrar tempo):** carregar coordenadas reais na tabela `ref_catalogo_escolas` (Catálogo de Escolas do INEP). Sem ela, cada escola fica perto da sede do município, o que o próprio Atlas informa.

### Etapa 4. n8n na VM (frente B, cerca de 1 hora; é 25% da nota)

**4a. Criar o webhook de alerta no Discord:** num canal da equipe, Configurações do canal > Integrações > Webhooks > Novo webhook > Copiar URL.

**4b. Criar a VM e subir o n8n:**

```bash
ALERTA_WEBHOOK_URL='https://discord.com/api/webhooks/...' bash infra/t3/50_vm_n8n.sh
```

O script cria a regra de firewall que só aceita o IAP, cria a VM `n8n-ideb` (`e2-small`, Debian 12, conta `sa-n8n-ideb`), instala o Docker, copia `orquestracao/n8n/` para a VM, gera o `.env` com os valores do projeto, sobe o n8n, importa os 6 workflows e publica os agendados (02, 03 e 06).

**4c. Acessar a interface:**

```bash
bash infra/t3/50_vm_n8n.sh tunel     # deixe este terminal aberto
```

Abra http://localhost:5678 e crie a conta de dono (e-mail e senha da equipe, ficam só na VM). Quem não tem o `gcloud` instalado no computador pode abrir o túnel no próprio Cloud Shell com `PORTA_LOCAL=8080 bash infra/t3/50_vm_n8n.sh tunel` e usar a "Visualização da Web" na porta 8080. **Testem isso antes**, porque é por onde a pessoa que apresenta vai entrar.

**4d. Executar cada workflow à mão uma vez**, nesta ordem, e olhar o resultado de cada nó:

1. **03 Saúde**: deve terminar com a maioria das linhas "ok". Com o Dataflow desligado e `JANELA_DEMO=nao`, o Dataflow aparece como "alerta", o que é esperado;
2. **04 Ligar ou drenar** com `acao = iniciar`: confere no console que o job apareceu; depois rode com `drenar`;
3. **02 Lote diário**: deve rodar o lote, o MERGE, as checagens e o job do Atlas;
4. **01 Gerar eventos** com o Dataflow ligado: depois de 90 s, o nó "Resumo" mostra quantas predições chegaram;
5. **06 Reprocessar**: se a dead letter não tiver `api_indisponivel`, termina sem fazer nada (correto);
6. **05 Lote sob demanda**: **só se a equipe quiser mostrar**; ele refaz as silvers e a gold do Trabalho 1 e lê tabelas grandes (a bronze de docentes tem cerca de 134 milhões de linhas). Rodem uma vez num horário tranquilo, para ter a execução registrada, e não na apresentação.

**4e. Forçar um alerta para o print:** com `JANELA_DEMO=sim` no `.env` da VM e o Dataflow desligado, execute o 03: o Discord recebe a mensagem. Para mudar o `.env` na VM:

```bash
gcloud compute ssh n8n-ideb --zone us-central1-a --tunnel-through-iap
cd ~/orquestracao/n8n/vm && nano .env && sudo docker compose up -d --force-recreate
```

**Pronto quando:** os 6 workflows aparecem na interface, os 3 agendados estão publicados, cada um rodou pelo menos uma vez com sucesso, `ops_execucoes` e `ops_saude_servicos` têm linhas (consultas 9 e 10) e um alerta chegou no Discord.

**Se der errado:**
- os workflows não aparecem: importe de novo depois de criar a conta de dono (`sudo docker compose exec -T n8n n8n import:workflow --separate --input=/workflows`);
- um nó HTTP devolve 403: o corpo diz a permissão que faltou (seção 4.2, item 1);
- o nó "Token GCP" falha: a VM precisa ter sido criada com `--scopes cloud-platform` e a conta `sa-n8n-ideb`;
- editou um workflow agendado na interface: clique em "Publish", senão o agendamento continua na versão anterior.

### Etapa 5. Ensaio ponta a ponta (todos, 2 horas, duas vezes)

**Preparação do ambiente (uma vez antes de cada ensaio geral):**

```bash
bash infra/limpar_ambiente.sh zerar     # tabelas de streaming do T2 vazias: as 2.000 escolas voltam a ser novas
bash infra/t3/90_desligar.sh zerar      # tabelas do T3 vazias
```

Depois, siga o roteiro de `docs/ROTEIRO_APRESENTACAO.md` com cronômetro, com a pessoa que vai apresentar. Anotem onde passou do tempo e o que travou.

**Pronto quando:** o roteiro inteiro cabe em 9 minutos, duas vezes seguidas, sem intervenção de outra pessoa.

### Etapa 6. Evidências e documentação (frente D, ao longo da semana)

Salvem em `evidencias/t3/` (prints em PNG e saídas de consulta em TXT), com nomes que digam o que são:

- grafo do Dataflow rodando e os contadores (`chamadas_api`, `tamanho_lote`, `latencia_chamada_ms`);
- resultado das consultas 1, 3, 5, 6, 8, 9 e 10 de `sql/11`;
- os 6 workflows abertos no n8n e a lista de execuções;
- um alerta no Discord;
- o Atlas: Brasil, uma escola (abas "Por que" e "Plano") e o painel ao vivo com dados reais.

Atualizem a seção do Trabalho 3 no README com os números reais (substituindo os dos testes locais) e com a URL do Atlas.

### Etapa 7. Congelar o código e entregar (todos)

- Segunda, 30/11: último merge de código na `main`. Criem a tag `git tag t3-entrega && git push --tags`.
- Terça, 01/12: PDF final (seção 11), com o link do repositório na capa.
- Quarta, 02/12: entrega até as 20h (folga de 4 horas antes do prazo).

### Etapa 8. Depois de cada ensaio e depois da apresentação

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
| B. Orquestração | Etapa 4; webhook do Discord; prints dos workflows; teste do acesso por túnel no computador de quem apresenta | `orquestracao/`, `infra/t3/50`, `90` | 25% | (definir) | (definir) |
| C. Produto Atlas | Etapa 3; textos da interface; conferência em celular; (opcional) catálogo de escolas | `atlas/`, `infra/t3/40` | parte dos 35% (front-end) e a apresentação | (definir) | (definir) |
| D. Documentação e apresentação | Etapas 6 e 7; PDF; roteiro; cronômetro dos ensaios; checklist de entrega | `docs/`, `evidencias/`, `README.md` | 10% + 30% (qualidade do repositório) | quem vai apresentar | (definir) |

Sugestão: quem apresenta fica com a frente D, porque é quem mais precisa entender o todo, e acompanha os ensaios das frentes A e B.

---

## 8. Cronograma até a apresentação

| Dia | O que fazer | Frentes | Marco |
|---|---|---|---|
| seg 23/11 | distribuir o pacote; todos fazem a Etapa 0; definir responsáveis (seção 14); subir a branch `trabalho3` | todas | todos rodaram os testes |
| ter 24/11 | Etapa 1; Etapa 2a | A | base no GCP e template construído |
| qua 25/11 | Etapa 2b a 2f; Etapa 3 | A, C | Dataflow enriquecendo de verdade; Atlas no ar |
| qui 26/11 | Etapa 4 | B | n8n com os 6 workflows e alerta no Discord |
| sex 27/11 | **1º ensaio integrado** (Etapa 5); lista de problemas | todas | o fluxo inteiro rodou uma vez |
| sáb 28 e dom 29/11 | correções; evidências (Etapa 6); rascunho do PDF | todas, D | rascunho do PDF |
| seg 30/11 | **2º ensaio, cronometrado**; congelar o código (tag) | todas | roteiro em até 9 minutos |
| ter 01/12 | PDF final; revisão do README; checklist da seção 13 | D | PDF pronto |
| qua 02/12 | **entrega até as 20h** | D | entregue |
| qui 03/12 | ensaio geral final, no computador e na rede que serão usados; preparar o plano B | todas | tudo testado na véspera |
| sex 04/12 | apresentação | quem apresenta + 1 de apoio | |

---

## 9. Custos e como mantê-los baixos

Preços de tabela em us-central1, consultados em 23/11/2026 (confiram na calculadora do Google se algo mudar):

| Recurso | Preço | Uso previsto | Estimativa |
|---|---|---|---|
| Dataflow, 1 worker `n1-standard-2` com Streaming Engine | US$ 0,069 por vCPU-hora, US$ 0,003557 por GB-hora de memória, disco de 30 GB, mais as unidades de computação do Streaming Engine (US$ 0,089 cada), cobradas pelo volume processado | ligado só nos ensaios e na apresentação, cerca de 10 horas no total | cerca de US$ 0,17 por hora de worker, mais o Streaming Engine; algo como US$ 2 a 4 no total |
| VM `e2-small` do n8n | US$ 0,0168 por hora (cerca de US$ 12 por mês se ficar ligada) | ligada nos dias de trabalho, parada no resto | US$ 1 a 2 |
| Cloud Run (limpeza, API, Atlas, jobs) | camada gratuita cobre o uso previsto | instância mínima só no dia da apresentação | centavos |
| BigQuery | 1 TB de consulta gratuito por mês | o workflow 03 consulta algumas tabelas a cada 5 minutos; o painel ao vivo, a cada 5 s com a página aberta | dentro da camada gratuita, **se a VM ficar parada fora dos ensaios** |
| Pub/Sub, Cloud Storage, Artifact Registry | | poucos GB | centavos |

As duas regras que evitam surpresa: **drenar o Dataflow ao terminar** (`30_dataflow.sh drenar`) e **parar a VM** (`90_desligar.sh pausar`). Recomendo criar um alerta de orçamento de US$ 20 no projeto (Faturamento > Orçamentos e alertas).

---

## 10. Riscos e plano B

| Risco | Chance | Efeito | Prevenção | Plano B |
|---|---|---|---|---|
| O Flex Template não constrói (nome da imagem base, versão) | média | sem o workflow 04 | construir na terça, com folga | rodar o mesmo pipeline com `DataflowRunner` direto do Cloud Shell (comando no topo de `dataflow/main.py`); continua sendo Dataflow, e o 04 passa a só drenar |
| Workers demoram para subir na hora | alta, se ligar em cima da hora | 3 a 5 minutos de tela parada | ligar pelo workflow 04 de 20 a 30 minutos antes | mostrar o job já ligado e contar que o 04 o ligou |
| Partida a frio da API ou do Atlas | média | 10 a 20 s na primeira chamada | `--min-instances 1` na véspera | |
| Fluxo esgotado (as 2.000 escolas já enviadas) | alta, depois de vários ensaios | o 01 para com mensagem | zerar antes do ensaio geral (Etapa 5) | `--republicar` na gold (Etapa 2c) gera uma rajada sem o produtor |
| Rede da sala ou túnel IAP falhando | média | sem acesso ao n8n | testar o túnel na véspera, no computador e na rede do dia | gravação em vídeo da demonstração do ensaio de segunda; prints no PDF |
| Passar de 10 minutos | alta sem ensaio | zero em Apresentação | dois ensaios cronometrados; roteiro de 9 minutos | cortar as partes marcadas como "corta se atrasar" no roteiro |
| Permissão faltando | média na primeira vez | 403 em algum nó | Etapa 4d completa antes do ensaio | ler o erro, conceder o papel |
| Custo esquecido ligado | baixa | alguns dólares por dia | checklist de pausar depois de cada sessão | alerta de orçamento |
| Alguém edita um workflow na interface e o JSON do repositório fica velho | média | entregável desatualizado | regra da seção 5 | exportar de novo antes da tag |

**Gravem a demonstração do 2º ensaio** (gravador de tela, 9 minutos). Se tudo falhar no dia, a pessoa narra o vídeo. Não é o ideal, mas é muito melhor que uma tela de erro.

---

## 11. O PDF e a apresentação

### 11.1 O PDF (até 10 slides, um por minuto)

1. **Capa:** título, equipe, disciplina, **link do GitHub**.
2. **O problema e o que mudou:** do Trabalho 2 para o 3 em uma frase; o que o enunciado pedia.
3. **Arquitetura:** o diagrama (`docs/img/arquitetura_t3.png`), com as peças novas destacadas. Na apresentação, este slide é substituído pela arquitetura interativa (`/arquitetura/` no Atlas, modo Apresentar), percorrendo a história "O caminho de uma escola" com a seta do teclado.
4. **Dataflow por dentro:** as etapas (validar, agrupar, chamar a API, anexar, gravar, dead letter) e os números reais (escolas por requisição, latência p50 e p95, chamadas por evento).
5. **Tratamento de erros:** os quatro motivos da dead letter e o caminho de cada um; o reprocessamento pelo 06.
6. **Orquestração:** os 6 workflows numa tabela e o print de um deles.
7. **Saúde e alertas:** disponibilidade medida (consulta 9) e o alerta no Discord.
8. **Integração com Silver/Gold:** `gold_predicoes_ideb` com as duas origens e a concordância API x BigQuery ML (consulta 5).
9. **O produto:** o Atlas com o painel ao vivo.
10. **Qualidade, limitações e próximos passos:** testes, sem chaves, o que é aproximado (dados do fluxo, posições, custos das ações).

### 11.2 A apresentação

O roteiro minuto a minuto, com o que dizer e o que clicar, está em [ROTEIRO_APRESENTACAO.md](ROTEIRO_APRESENTACAO.md). A regra de ouro: **a demonstração ao vivo é a prova dos 60% da prática**, então ela vem cedo (a partir do minuto 2) e não depende de nada que possa demorar mais de 90 segundos.

---

## 12. Perguntas prováveis do professor

**Por que o Dataflow não lê direto os eventos brutos?** Porque a API precisa da escola completa (85 features), que só existe depois da junção com estado das cinco fontes no job da gold. O Dataflow consome o evento de domínio que a gold publica. Assim a lógica de junção tem um dono só.

**Quantas chamadas à API vocês fazem?** Uma para até 50 escolas. Numa rajada de 1.825 escolas o mínimo seria 37 chamadas; com os 4 fragmentos e a espera máxima de 2 s, o número real fica um pouco acima disso (consulta 3 mostra o valor medido).

**E se a API cair?** Novas tentativas com espera exponencial para 429 e 5xx, respeitando `Retry-After`. Se continuar fora, o lote vai para a dead letter como `api_indisponivel` e o workflow 06 republica no tópico a cada 30 minutos. O 03 alerta no Discord na hora.

**E se uma escola vier com dado errado?** Se o erro é de formato, ela nem chega à API (contrato validado no Dataflow). Se a API recusar (422), o lote é dividido ao meio até isolar a escola; as outras seguem e ela vai para a dead letter com o detalhe do erro.

**Exatamente uma vez?** Pelo menos uma vez, como o Pub/Sub. Cada evento tem `evento_id` e a view `vw_predicoes_dedup` resolve duplicatas.

**Por que n8n e não Airflow?** O enunciado aceita os dois. O Composer custaria centenas de dólares por mês e 25 minutos para subir. O n8n numa VM de US$ 0,017 por hora faz o mesmo trabalho e cada workflow é legível na tela.

**Como o n8n se autentica no GCP?** Pelo metadata server da VM, com a conta `sa-n8n-ideb`. Não há chave JSON em lugar nenhum, e a interface só é acessível por túnel IAP.

**A predição da API é a mesma do BigQuery ML?** Sim, a consulta 5 compara as duas para as mesmas escolas e versões; a diferença máxima fica abaixo de 0,001 (no Trabalho 2 foi 5e-7), e o workflow 03 alerta se passar disso.

**Os dados são reais?** São registros reais de 2019 com ruído e defeitos controlados, gravados como ano 2023. O Atlas mostra as escolas reais de 2019 da gold histórica.

**Quanto custa?** Ligado, cerca de US$ 0,20 a 0,30 por hora, quase tudo do Dataflow. Desligado, centavos por dia.

---

## 13. Checklists

### Antes de entregar (até 02/12, 20h)

- [ ] `main` com todo o código do Trabalho 3 e a tag `t3-entrega`
- [ ] JSON dos 6 workflows iguais aos que estão na VM (exportados depois da última edição)
- [ ] README com a seção do Trabalho 3, o diagrama e os números reais
- [ ] `evidencias/t3/` com os prints e as saídas da Etapa 6
- [ ] nenhum arquivo `.env` real, chave ou URL de webhook no repositório (`git grep -n "discord.com/api/webhooks"` não acha nada)
- [ ] PDF com o link do GitHub na capa, no máximo 10 slides
- [ ] PDF entregue e confirmado

### Véspera (03/12)

- [ ] ensaio geral no computador e na rede do dia, com cronômetro
- [ ] túnel do n8n testado nesse computador
- [ ] `JANELA_DEMO=sim` e `AUTO_REMEDIAR=sim` no `.env` da VM
- [ ] escolas novas disponíveis no fluxo (consulta: `SELECT MAX(SAFE_CAST(JSON_VALUE(attributes, '$.escola_seq') AS INT64)) FROM trabalho_pdm.bronze_stream_eventos` menor que 1.900)
- [ ] vídeo do ensaio salvo localmente (plano B)

### Dia da apresentação, 30 minutos antes

- [ ] `bash infra/t3/50_vm_n8n.sh ligar`, túnel aberto, n8n logado
- [ ] workflow 04 com `iniciar`; job do Dataflow em Running
- [ ] `gcloud run services update api-ideb --region us-central1 --min-instances 1`
- [ ] `gcloud run services update atlas-ideb --region us-central1 --min-instances 1`
- [ ] job da gold rodando (o 01 inicia se não estiver, mas é melhor já estar)
- [ ] uma execução do 01 dez minutos antes, para aquecer tudo e já ter pontos no Atlas
- [ ] abas abertas na ordem do roteiro: arquitetura interativa (`/arquitetura/`), n8n, console do Dataflow, BigQuery com as consultas, Atlas, Discord

### Depois da apresentação

- [ ] `bash infra/t3/90_desligar.sh pausar`
- [ ] instância mínima da API de volta a 0

---

## 14. Decisões que a equipe precisa tomar

1. **Quem apresenta** (e quem fica de apoio, ao lado, para o plano B).
2. **Responsáveis e revisores** de cada frente (seção 7).
3. **API pública ou privada.** Hoje é pública (Trabalho 2, para o `/docs` e o `curl`). Privada é mais segura, mas exige `api_autenticacao=id_token` no Dataflow e um ajuste no nó `API /saude` do workflow 03 (token de identidade do metadata server). Minha recomendação: manter pública até a apresentação e citar a opção privada como próximo passo.
4. **Mostrar ou não o workflow 05 ao vivo.** Recomendo mostrar só a execução registrada, por causa do tempo e do volume.
5. **Canal do Discord** que recebe os alertas.
6. **Horários dos dois ensaios integrados** (sexta 27/11 e segunda 30/11).
