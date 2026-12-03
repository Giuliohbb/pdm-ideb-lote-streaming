# Previsão do IDEB: lote, streaming, API e orquestração no GCP

**Disciplina:** Processamento de Dados Massivos (UFG)
**Equipe:** Christian de Sousa Ramos, Giulio Henrique Borges Basso, Igor Garbin Manzan Mazo e Wallisson Policarpo Teodoro
**Projeto GCP:** `platinum-avenue-505512-t5` · **Região:** `us-central1` · **Dataset:** `trabalho_pdm`

| Acesso | Endereço |
|---|---|
| Atlas do IDEB previsto (produto) | https://atlas-ideb-upzhdqc3wq-uc.a.run.app |
| Arquitetura interativa | https://atlas-ideb-upzhdqc3wq-uc.a.run.app/arquitetura/ |
| API de predição (documentação) | https://api-ideb-upzhdqc3wq-uc.a.run.app/docs |
| Modelo no Vertex AI Model Registry | `modelo-ideb`, versão 2 (`9113764471460855808`) |

O projeto prevê o IDEB dos anos finais do ensino fundamental (6º ao 9º ano) por escola, a partir de dados públicos do INEP (IDEB, Censo Escolar, Censo Docente, indicadores educacionais e INSE). Ao longo dos três trabalhos, um pipeline em lote no BigQuery virou uma arquitetura híbrida: o histórico treina o modelo, eventos chegam pelo Pub/Sub, são limpos e consolidados em tempo real, enriquecidos por uma API de predição chamada de dentro do Dataflow, orquestrados pelo n8n e exibidos num mapa web.

## Sumário

1. [Organização do repositório](#1-organização-do-repositório)
2. [Arquitetura](#2-arquitetura)
3. [Trabalho 1: pipeline em lote e modelo](#3-trabalho-1-pipeline-em-lote-e-modelo)
4. [Trabalho 2: streaming, modelo em produção e API](#4-trabalho-2-streaming-modelo-em-produção-e-api)
5. [Trabalho 3: Dataflow, n8n e Atlas](#5-trabalho-3-dataflow-n8n-e-atlas)
6. [Resultados da validação no GCP](#6-resultados-da-validação-no-gcp)
7. [Como executar](#7-como-executar)
8. [Limitações](#8-limitações)

## 1. Organização do repositório

| Pasta | Conteúdo |
|---|---|
| [`Trabalho 3/`](Trabalho%203/) | **versão final e completa**: lote (T1), streaming e API (T2), Dataflow, n8n e Atlas (T3) |
| [`Trabalho 2/`](Trabalho%202/) | estado do código na entrega do Trabalho 2, preservado para referência |

Dentro de `Trabalho 3/`:

```
lote/            T1  bronze, silver, gold e modelo em SQL (BigQuery ML)
semente/         T2  CSVs reais de 2019 exportados do BigQuery, base do gerador de eventos
gerador/         T2  gera as bronzes "sujas" do fluxo a partir da semente (determinístico)
produtor/        T2  publica as bronzes no Pub/Sub (Cloud Run Job no T3)
pipeline/        T2  serviço de limpeza (Cloud Run) e job da gold em micro-lotes; esquema.py é a fonte única das colunas
modelo/          T2  metadados do artefato e correção v1 -> v2 do modelo exportado
api/             T2  API REST de predição (FastAPI + TensorFlow), exemplos e cliente de validação
dataflow/        T3  pipeline Apache Beam ideb-predicao (Flex Template)
orquestracao/    T3  seis workflows n8n, docker-compose da VM e testes com APIs falsas do Google
atlas/           T3  front-end: serviço web e job de preparação dos dados do mapa
sql/             01-06 tabelas, views e MERGEs do streaming (T2) · 07-11 tabelas, procedimentos e consultas finais (T3)
infra/           scripts de implantação do T2 (raiz) e do T3 (infra/t3/)
testes/          testes locais sem GCP
evidencias/      saídas e prints da implantação real (T2 na raiz, T3 em evidencias/t3/)
docs/            diagrama da arquitetura (PNG e Mermaid) e a arquitetura interativa (HTML)
```

## 2. Arquitetura

![Arquitetura](Trabalho%203/docs/img/arquitetura_t3.png)

Fonte do diagrama: [`arquitetura_t3.mmd`](Trabalho%203/docs/img/arquitetura_t3.mmd).

**O caminho de um evento.** O produtor publica registros brutos das cinco fontes; o serviço de limpeza aplica as regras sem estado e grava as silvers; a cada 30 s o job da gold deduplica, agrega docentes, junta as fontes e, para cada escola que entrou ou mudou de versão, publica um evento `escola_pronta`. O Dataflow consome esses eventos, chama a API em lotes, anexa a predição e grava no BigQuery. O Atlas mostra as escolas recém-enriquecidas a cada 5 s e o n8n dispara, agenda e monitora tudo.

A [arquitetura interativa](Trabalho%203/docs/arquitetura/arquitetura_interativa.html) (também servida em `/arquitetura/` no Atlas) é o mesmo sistema num mapa clicável: cada peça mostra o que faz, os arquivos no repositório e um comando ou SQL para conferir, e o botão **Requisitos** destaca onde cada item do enunciado é atendido.

## 3. Trabalho 1: pipeline em lote e modelo

Arquitetura medalhão 100% SQL no BigQuery ([`lote/`](Trabalho%203/lote/)): `01_bronze` (cópia das tabelas da Base dos Dados) → `02_silver` (limpeza, tipagem, deduplicação por `id_escola + ano`) → `03_gold` (junção das cinco fontes em `gold_ideb_features`, escola x ano, 87 colunas) → `04_modelo` (BigQuery ML).

**Decisões principais**

- **Sem vazamento no alvo.** Taxa de aprovação, indicador de rendimento e notas do SAEB compõem a fórmula do IDEB e ficaram fora das features.
- **IDEB nulo descartado (~38% das linhas).** O INEP suprime o cálculo em turmas pequenas, o que pode concentrar a perda em escolas pequenas ou rurais.
- **Censo de 455 para ~62 colunas**, por bloco temático. Nulo vira 0, porque no censo declaratório ausência significa "não possui".
- **INNER JOIN nas cinco fontes.** A gold fica sem nulos, ao custo de cobertura: das 311.340 linhas de IDEB restam 84.998, nos anos em que as cinco fontes existem (2013, 2015 e 2019).
- **Split temporal.** Treino em 2013 e 2015, avaliação em 2019, simulando a previsão de um ano não visto.

**Métricas do `modelo_ideb`** (regressão linear; o `modelo_ideb_boosted` foi só um experimento comparativo):

| Avaliação | MAE | R² |
|---|---:|---:|
| Interna (`ML.EVALUATE` sem fornecer dados) | 0,467 | 0,532 |
| 2019 fornecido explicitamente | 0,558 | 0,376 |
| Escolas do fluxo de streaming (T2) | 0,542 | 0,449 |

## 4. Trabalho 2: streaming, modelo em produção e API

| Requisito | Implementação |
|---|---|
| Dados fluindo continuamente em JSON para o Pub/Sub | `produtor/produtor.py`, um tópico para as cinco tabelas com o atributo `tabela` |
| Pipeline em tempo real que consome, limpa e grava no BigQuery | `pipeline/servico_limpeza.py` (Cloud Run, push do Pub/Sub) e `pipeline/construir_gold.py` (Cloud Run Job) |
| Relação entre lote e streaming no BigQuery | camadas de streaming espelham as do lote; `vw_gold_ideb_unificada` une as duas golds com a coluna `origem_dado` |
| Modelo registrado como artefato de produção | `EXPORT MODEL` para o Cloud Storage e registro no Vertex AI Model Registry (`infra/registrar_modelo.sh`) |
| API REST conteinerizada no Cloud Run | `api/` e `infra/implantar_api.sh` |

### Decisões de arquitetura

- **Um produtor, um tópico.** Cinco tópicos multiplicariam a infraestrutura sem ganho; se for preciso separar, o Pub/Sub filtra assinaturas por atributo.
- **Um serviço de limpeza com uma função por tabela** (`limpar_ideb`, `limpar_censo_escola`...): a organização de cinco limpadores com um único deploy.
- **Gold em micro-lotes.** Regras sem estado (tipo, formato, faixa, filtro de etapa) rodam por mensagem. Regras com estado (deduplicação, agregação de docentes, junção) precisam de várias linhas e rodariam uma consulta por mensagem, cada uma cobrando no mínimo 10 MB. Por isso o job da gold faz um `MERGE` a cada 30 s e só promove uma escola completa e sem novidades há 20 s (marca d'água simples). Dado atrasado gera `versao = 2`.
- **Idempotência.** O Pub/Sub entrega pelo menos uma vez; o serviço usa o `messageId` como `insertId` e as views resolvem o resto pela chave de negócio. Mensagens que falham 5 vezes vão para a dead letter.

| Camada | Lote (T1) | Streaming (T2) |
|---|---|---|
| Bronze | `bronze_*` | `bronze_stream_eventos` (JSON cru, assinatura BigQuery) |
| Silver | `silver_*` (5) | `silver_stream_*` (append-only) e views `vw_silver_stream_*` com deduplicação e agregação |
| Gold | `gold_ideb_features` | `gold_ideb_features_stream` (mesmas 87 colunas, mais `versao`) |
| Predição | `ML.PREDICT` sob demanda | `predicoes_ideb_stream` e a API |

### Os dados do fluxo

Os eventos partem de **3.106 escolas reais de 2019** (`semente/`), amostradas de forma estratificada por região, quintil de INSE, rede e localização. 2019 é o único ano completo que o modelo não viu no treino. O gerador cria 2.000 escolas derivadas, cada uma com código próprio (UF + `99` + sequência, para não colidir com a escola real), ruído controlado (INSE ±0,04, IDEB ±0,15, matrículas proporcionais), corpo docente reconstruído linha a linha (docente x turma) e ano gravado como 2023. A fidelidade foi conferida: correlação IDEB x INSE de 0,544 (0,546 na semente) e correlação de 0,987 no IDEB entre cada escola do fluxo e a escola real de origem.

Sobre esses dados, o gerador injeta **defeitos controlados** (40 regras, abaixo). Cada linha afetada é registrada num gabarito com o valor sujo e o valor limpo, o que permite verificar a limpeza de forma automática.

| Bronze | Mensagens | Aceitas | Descartadas (regra do T1) | Quarentena |
|---|---:|---:|---:|---:|
| `bronze_ideb_escola` | 4.121 | 1.947 | 2.146 | 28 |
| `bronze_censo_escola` | 2.038 | 2.029 | 0 | 9 |
| `bronze_indicadores_escola` | 2.031 | 2.027 | 0 | 4 |
| `bronze_inse_escola` | 2.068 | 1.995 | 55 | 18 |
| `bronze_censo_docente` | 58.702 | 47.698 | 10.769 | 235 |
| mensagens corrompidas | 118 | 0 | 0 | 118 |

São **69.078 mensagens**, que resultam em **1.825 escolas** na gold de streaming. Aplicadas às linhas reais de 2019, sem ruído nem defeitos, as regras reproduzem a gold do lote nas 74 colunas que não vêm dos docentes, sem diferença.

<details>
<summary><b>Catálogo de defeitos e regras de limpeza</b> (clique para expandir)</summary>

Cada mensagem termina em um destino: **aceito** (limpo e gravado na silver), **descartado** (filtro de negócio herdado do T1, não é erro) ou **quarentena** (erro que impede o uso; o payload fica na auditoria). Os códigos aparecem na coluna `regras_aplicadas` da `auditoria_limpeza_stream`. "Nova" indica regra criada porque, no streaming, o dado chega em JSON sem tipos.

**Regras com estado** (views de consolidação, a cada micro-lote): G01 reenvio do mesmo registro (fica a versão mais recente); IDB06 IDEB duplicado com valores diferentes (fica o maior, regra do T1); INS03 dois INSE para a mesma escola (fica o de mais alunos, regra do T1); DOC03 vínculo docente repetido (conta uma vez); agregação docente x turma → escola; junção das cinco fontes (só entra escola completa e estável).

| Código | Problema | Regra | Destino | Origem | Ocorrências* |
|---|---|---|---|---|---:|
| G02 | `id_escola` sujo (`35.990.001`, espaços, número) | só dígitos, exige 8 | aceito | nova | 703 |
| G03 | `id_escola` ausente ou `"NA"` | descarta | quarentena | T1 | 144 |
| G04 | `ano` como texto ou decimal | inteiro entre 2005 e 2030 | aceito | nova | 606 |
| G05 | `sigla_uf` em caixa ou espaços errados | normaliza; UF inexistente vai para quarentena | aceito | nova | 63 |
| G06 | JSON truncado | não há o que limpar | quarentena | nova | 118 |
| G07 | campo inesperado (mudança de layout) | ignora | aceito | nova | 133 |
| G08 | número enviado como texto | converte | aceito | nova | 72 |
| IDB01 | outras etapas (anos iniciais, médio) | mantém só anos finais | descartado | T1 | 2.077 |
| IDB02 | etapa com caixa ou espaços diferentes | normaliza antes do filtro | aceito | nova | 115 |
| IDB03 | IDEB suprimido (`"-"`, `"*"`) | descarta | descartado | T1 | 69 |
| IDB04 | vírgula decimal (`"4,7"`) | troca por ponto | aceito | nova | 78 |
| IDB05 | IDEB fora de 0 a 10 (`47.0`) | rejeita | quarentena | nova | 16 |
| IDB07 | componentes da fórmula do IDEB | projeção remove (evita vazamento) | aceito | T1 | todas |
| CEN01 | atributo nulo | COALESCE para 0 | aceito | T1 | 2.029 |
| CEN02 | flag como texto (`"Sim"`, `"true"`) | 0/1 | aceito | nova | 171 |
| CEN03 | sentinela `-1` | nulo, depois COALESCE | aceito | nova | 80 |
| CEN04 | categoria fora do código do treino (`"Municipal"`) | converte; desconhecida vai para quarentena | aceito | nova | 150 |
| CEN05 | quantidade em texto (`"1.234"`) | inteiro | aceito | nova | 95 |
| CEN06 | `id_municipio` mal formatado | 7 dígitos com UF válida | aceito | nova | 49 |
| CEN07 | 391 colunas fora do recorte | projeção para as do T1 | aceito | T1 | todas |
| IND01 | marcador `"--"` | nulo | aceito | nova | 15 |
| IND02 | vírgula decimal | troca por ponto | aceito | nova | 169 |
| IND03 | percentual com símbolo (`"63,8%"`) | remove e converte | aceito | nova | 85 |
| IND04 | complexidade de gestão com grafia variada | `"nivel 3"` (domínio do treino) | aceito | nova | 152 |
| IND05 | valor fora da faixa do indicador | anula o campo | aceito | nova | 25 |
| INS01 | INSE nulo | descarta | descartado | T1 | 55 |
| INS02 | vírgula decimal | troca por ponto | aceito | nova | 164 |
| INS04 | INSE fora de 1 a 9 | rejeita | quarentena | nova | 9 |
| DOC01 | vínculo em outra etapa | mantém 6º ao 9º ano | descartado | T1 | 8.990 |
| DOC02 | vínculo sem etapa | descarta | descartado | T1 | 1.779 |
| DOC04 | idade implausível (`2`, `999`, `"abc"`) | fora de 16 a 90 vira nulo | aceito | nova | 479 |
| DOC05 | escolaridade em texto | código do dicionário (`"4"`) | aceito | nova | 1.861 |
| DOC06 | flags em texto | 0/1 | aceito | nova | 1.764 |
| DOC07 | `id_docente` ausente | rejeita | quarentena | nova | 125 |
| DOC08 | tipo de contratação em texto | código (`"1"` = efetivo) | aceito | nova | 1.282 |
| DOC09 | etapa como número ou decimal | código em texto | aceito | nova | 1.196 |

\* No conjunto padrão (2.000 escolas, semente 42).

</details>

### Modelo em produção

`infra/registrar_modelo.sh` leva o `modelo_ideb` para fora do BigQuery: `EXPORT MODEL` grava um TensorFlow SavedModel no Cloud Storage (com a codificação das seis colunas categóricas embutida), um `metadados_modelo.json` guarda médias de treino, categorias vistas e métricas, e `gcloud ai models upload` registra o artefato no Vertex AI Model Registry.

**Por que a versão em produção é a v2.** Ao comparar a API com o `ML.PREDICT`, nenhuma de 300 escolas ficou dentro da tolerância: o artefato exportado trazia dois blocos de pesos em ordem trocada (`tipo_localizacao_diferenciada` e `tipo_localizacao`). A cópia corrigida foi publicada como v2, sem retreino e sem alterar o modelo no BigQuery ML, e passou a concordar em 10.000 de 10.000 registros. O procedimento é reproduzível com `modelo/corrigir_exportacao_v2.py`; o diagnóstico da v1 está em `evidencias/historico/`.

### API de predição

Imagem Python 3.12 com FastAPI e TensorFlow, construída pelo Cloud Build e executada no Cloud Run com conta de serviço própria (só leitura). O modelo não vai na imagem: a API baixa o artefato de `MODELO_URI` na partida, então trocar de versão é mudar uma variável.

| Rota | Função |
|---|---|
| `POST /predicao` | recebe de 1 a 1.000 escolas com as 85 features e devolve o IDEB previsto |
| `GET /escolas/{id}/predicao` | busca a escola na gold unificada (lote e streaming) e prevê na hora, ao lado da predição do BigQuery |
| `GET /modelo` | versão, origem do artefato, métricas e features |
| `GET /saude` | 200 com o modelo carregado, 503 caso contrário |

```bash
curl -X POST "$URL_API/predicao" -H "Content-Type: application/json" -d @api/exemplos/uma_escola.json
```

Antes de prever, a API valida tipos e campos (422 com a lista de problemas) e aplica as mesmas convenções do BigQuery ML, para que a previsão servida seja idêntica ao `ML.PREDICT`: normaliza categorias, preenche número nulo com a média de treino e trata categoria nunca vista como peso zero, sempre com um aviso na resposta. Um segundo backend opcional (`BACKEND=vertex`) consulta um Endpoint do Vertex AI em vez do modelo em memória.

## 5. Trabalho 3: Dataflow, n8n e Atlas

| Requisito | Implementação | Onde |
|---|---|---|
| Pub/Sub → Dataflow | o job da gold publica `escola_pronta` no tópico `ideb-escolas-prontas`; Dataflow `ideb-predicao` (Beam 2.77, Flex Template) consome | `pipeline/construir_gold.py`, `dataflow/` |
| Dataflow chama a API no Cloud Run durante o processamento | lotes de até 50 escolas, sessão HTTP reaproveitada, retry exponencial para 429/5xx, bisseção para isolar escola recusada | `dataflow/ideb_dataflow/transformacoes.py`, `cliente_api.py` |
| Anexa o resultado ao payload | cada linha é o evento original mais `ideb_previsto`, versão do modelo, avisos e latências | `dataflow/ideb_dataflow/pipeline.py` |
| Salva no BigQuery e disponibiliza para front-end | `silver_predicoes_stream`, `dlq_predicoes_stream`, `gold_metricas_janela_stream` e painel "Ao vivo" do Atlas | `sql/07`, `atlas/` |
| Integração com Silver/Gold | silver de predições → `gold_predicoes_ideb` (streaming e lote), views de consistência API x BQML | `sql/08`, `sql/09` |
| Orquestrador com workflows de geradores, lote e saúde | n8n com seis workflows | `orquestracao/n8n/workflows/` |

### Decisões de arquitetura

- **A gold publica os eventos; o Dataflow não lê a bronze crua.** A API precisa das 85 features, que só existem depois da junção, da agregação e da deduplicação que o job da gold já faz com estado. Refazer isso no Dataflow duplicaria a lógica. O `evento_id` (`id_escola-ano-vVERSAO`) é a chave de idempotência.
- **Lotes em vez de uma chamada por evento.** `GroupIntoBatches(50, 2 s)` transforma uma rajada de 1.825 escolas em algumas dezenas de requisições; os 2 s garantem que uma escola sozinha não fica esperando o lote encher. Quatro chaves de fragmento permitem até quatro lotes em paralelo.
- **Erros separados por tipo.** JSON inválido ou fora do contrato não chega à API. Erro transitório recebe novas tentativas e, se persistir, vai para a dead letter como `api_indisponivel` para ser republicado pelo workflow 06. Um 4xx num lote é dividido ao meio até isolar a escola problemática; as demais seguem.
- **Duas inferências do mesmo modelo, conferidas entre si.** O streaming usa a API; o lote histórico (~30 mil escolas) usa `ML.PREDICT`, mais barato e sem tráfego HTTP. A view `vw_comparacao_api_bqml` e uma checagem do workflow 03 alertam se a diferença passar de 0,001.
- **Sem chave de conta de serviço.** O n8n obtém tokens do metadata server da VM e chama as APIs REST do Google com `Bearer`. O painel não é exposto publicamente: o acesso é por túnel SSH sobre IAP.
- **SQL versionado em procedimentos.** Cada nó BigQuery do n8n faz só `CALL trabalho_pdm.sp_...()`; o SQL fica em `sql/09` e `sql/10` (este gerado a partir dos próprios arquivos de `lote/`).
- **A dead letter nunca é atualizada.** Linhas recém-inseridas por streaming não aceitam `UPDATE`; o reprocessamento é registrado em `ops_dlq_reprocessados` e a view `vw_dlq_pendente` mostra o que falta.

### Dataflow `ideb-predicao`

1. **DecodificarValidar:** JSON inválido ou fora do contrato (85 features, tipos, `id_escola` com 8 dígitos) vai para a dead letter com o motivo.
2. **ChavePorFragmento + GroupIntoBatches(50, 2 s):** agrupa até 50 escolas por requisição.
3. **ChamarApiCloudRun:** `requests.Session` por worker, `urllib3.Retry` para 429 e 5xx respeitando `Retry-After`, bisseção em caso de 4xx.
4. **Janelas:** `FixedWindows(60 s)` por UF, com contagem, médias e latência, gravadas em `gold_metricas_janela_stream`.

Métricas expostas no console: `eventos_lidos`, `eventos_invalidos`, `chamadas_api`, `chamadas_api_falha`, `novas_tentativas_http`, `predicoes_ok`, `eventos_dead_letter`, `latencia_chamada_ms`, `tamanho_lote`.

### Orquestração com n8n

n8n 2.46.4 em Docker numa VM `e2-small`, com SQLite em volume persistente para manter agendamentos.

| # | Workflow | Gatilho | Função |
|---|---|---|---|
| 01 | Gerar eventos | manual | garante gold e Dataflow ativos, executa o Cloud Run Job `produtor-ideb` e conta as predições que chegaram |
| 02 | Lote diário | 3 h + manual | `sp_predicoes_lote` (ML.PREDICT), `sp_merge_gold_predicoes`, checagens de qualidade e job `atlas-preparar` |
| 03 | Saúde e alertas | a cada 5 min | `/saude` da API, serviços e jobs do Cloud Run, Dataflow e checagens no BigQuery; grava em `ops_saude_servicos` e alerta por WhatsApp |
| 04 | Ciclo do Dataflow | manual | lança o Flex Template ou drena os jobs ativos |
| 05 | Pipeline do T1 | manual | `CALL sp_lote_silver_gold()` com espera até o fim e refaz as predições do lote |
| 06 | Reprocessar dead letter | a cada 30 min | devolve ao tópico os eventos com `motivo = api_indisponivel` |

Os JSON em `orquestracao/n8n/workflows/` são gerados por `orquestracao/n8n/ferramentas/gerar_workflows.py`. A integração de WhatsApp usa as variáveis `WHATSAPP_URL` e `WHATSAPP_DESTINATARIO` e uma credencial Header Auth criada no próprio n8n, sem segredo no repositório.

### Atlas do IDEB previsto

O front-end do projeto, no Cloud Run: mapa das 29.638 escolas reais de 2019 com o IDEB previsto, a contribuição de cada grupo de características para a previsão, um simulador de ações de melhoria e o painel **Ao vivo** com as escolas enriquecidas pelo Dataflow na última hora.

O job `atlas-preparar` lê os pesos do modelo e a gold, **recalcula a predição e aborta se divergir do `ML.PREDICT` em mais de 0,001** (proteção contra modelo trocado), calcula contribuições, grupos de escolas parecidas e ações candidatas, e grava dois JSON no Cloud Storage. O serviço recarrega esses arquivos a cada 5 minutos, sem novo deploy, e o painel ao vivo consulta `vw_predicoes_ao_vivo` com cache de 5 s compartilhado entre visitantes.

## 6. Resultados da validação no GCP

Implantação e execução real em 30/11/2026, com nova demonstração em 01/12/2026.

| Verificação | Resultado |
|---|---|
| Pipeline de streaming (T2) | 69.078 mensagens, 1.825 escolas na gold de streaming |
| API x `ML.PREDICT` (T2) | 1.825 de 1.825 escolas dentro da tolerância; diferença máxima 5,6×10⁻⁷ |
| Dataflow → API → BigQuery | 1.963 predições em 88 janelas por UF; lote máximo 50; mediana da chamada à API 79 ms |
| API x `ML.PREDICT` sobre a gold atual (T3) | 1.825 versões comparadas, nenhuma diferença acima de 0,001 |
| n8n | seis workflows executados; 02, 03 e 06 publicados com agendamento; cinco checagens de qualidade aprovadas |
| Lote completo pelo workflow 05 | contagens preservadas: 26.534 escolas em 2013, 28.826 em 2015, 29.638 em 2019 |
| Gold de predições | 1.825 linhas `streaming_api` e 29.638 `lote_bqml` |
| Dead letter | JSON inválido e contrato incompleto roteados corretamente; evento de indisponibilidade republicado e previsto |
| Atlas | publicado com 29.638 escolas; recálculo com os pesos difere do `ML.PREDICT` em no máximo ~2×10⁻¹³ |
| Alertas | mensagem do workflow 03 entregue no WhatsApp |

**Como ler esses números.** As 1.963 predições incluem versões intermediárias geradas no replay, não 1.963 escolas distintas. Os 79 ms medem a chamada à API, não o trajeto completo desde a bronze. A concordância API x BQML mede se as duas implementações do modelo produzem o mesmo resultado, não a acurácia contra o IDEB observado. O cenário `api_indisponivel` foi um evento inserido de forma controlada (a API real não foi derrubada); os testes de 503 e 422 usaram uma API falsa local.

### Evidências

As saídas brutas da validação de 30/11 estão em [`Trabalho 3/evidencias/t3/validacao_2026-11-30/`](Trabalho%203/evidencias/t3/validacao_2026-11-30/) e as consultas para reproduzi-las em [`consultas_validacao_gcp.sql`](Trabalho%203/evidencias/t3/consultas_validacao_gcp.sql). As evidências do T2 estão em [`Trabalho 3/evidencias/`](Trabalho%203/evidencias/).

| Arquivo | O que comprova |
|---|---|
| `dataflow_estado_final.json` | job `ideb-predicao` terminou em `JOB_STATE_DRAINED` |
| `dataflow_metricas_finais.json` | 1.963 predições, 88 janelas, lote máximo 50, mediana da chamada à API 79 ms |
| `comparacao_gold_atual.txt` | 1.825 versões atuais da gold comparadas com `ML.PREDICT`, zero diferenças acima de 0,001 |
| `consolidacao_final.txt` | view `vw_comparacao_api_bqml` (1.826 comparações) e gold de predições por origem |
| `produtor_resultado.log` | replay de 50 escolas: 1.745 mensagens publicadas, zero falhas |
| `republicar_gold_resultado.json` | execução que republicou as 1.825 escolas da gold como eventos `escola_pronta` |
| `teste_dlq_insercao.log` | inserção do evento controlado de `api_indisponivel` reprocessado pelo workflow 06 |
| `n8n_execucoes_real.json` | trilha de `ops_execucoes` com cada etapa dos workflows, inclusive a falha inicial corrigida no workflow 04 |
| `n8n_saude_real.txt` | registros do workflow 03 em `ops_saude_servicos` |
| `qualidade_apos_dataflow.txt` | as cinco checagens de qualidade após o processamento |
| `gold_lote_antes.txt`, `gold_lote_depois.txt` | contagens por ano antes e depois do workflow 05, preservadas |
| `atlas_estado_final.json` | execução final do job `atlas-preparar` concluída com sucesso |
| `gold_encerramento.log` | cancelamento da execução contínua da gold ao fim do teste |

| Captura | Conteúdo |
|---|---|
| [01_dataflow_grafo](Trabalho%203/evidencias/t3/01_dataflow_grafo.png) | grafo do job `ideb-predicao` |
| [02_dataflow_metricas](Trabalho%203/evidencias/t3/02_dataflow_metricas.png) | latência do sistema no Dataflow |
| [03_n8n_fluxos](Trabalho%203/evidencias/t3/03_n8n_fluxos.png) | os seis workflows, com 02, 03 e 06 publicados |
| [04_n8n_fluxo01_execucao](Trabalho%203/evidencias/t3/04_n8n_fluxo01_execucao.png) | execução do workflow 01 |
| [05_n8n_fluxo03_monitoramento](Trabalho%203/evidencias/t3/05_n8n_fluxo03_monitoramento.png) | execução do monitoramento |
| [06_n8n_fluxo02_lote](Trabalho%203/evidencias/t3/06_n8n_fluxo02_lote.png) | execução agendada do lote diário |
| [07_bigquery_predicoes_stream](Trabalho%203/evidencias/t3/07_bigquery_predicoes_stream.png) | predições gravadas pelo Dataflow |
| [08_bigquery_comparacao_api_bqml](Trabalho%203/evidencias/t3/08_bigquery_comparacao_api_bqml.png) | 1.826 comparações API x BQML, zero divergências |
| [09_bigquery_gold_origens](Trabalho%203/evidencias/t3/09_bigquery_gold_origens.png) | gold de predições por origem |
| [10_bigquery_dlq_motivos](Trabalho%203/evidencias/t3/10_bigquery_dlq_motivos.png) | dead letter por motivo |
| [11_n8n_fluxo06_reprocessamento](Trabalho%203/evidencias/t3/11_n8n_fluxo06_reprocessamento.png) | reprocessamento da dead letter |
| [12_atlas_visao_geral](Trabalho%203/evidencias/t3/12_atlas_visao_geral.png) | Brasil: média prevista 4,38, observada 4,61 em 2019 |
| [13_atlas_escola_explicacao](Trabalho%203/evidencias/t3/13_atlas_escola_explicacao.png) | explicação da previsão de uma escola |
| [14_atlas_escola_plano](Trabalho%203/evidencias/t3/14_atlas_escola_plano.png) | simulação de ações de melhoria |
| [15_atlas_ao_vivo](Trabalho%203/evidencias/t3/15_atlas_ao_vivo.png) | painel ao vivo alimentado pelo BigQuery |

## 7. Como executar

Todos os comandos abaixo partem de `Trabalho 3/`.

### Testes locais (sem GCP)

```bash
cd "Trabalho 3"
pip install -r requirements-local.txt

# dados do fluxo: a pasta dados/ não é versionada (a bronze de docentes passa de 100 MB);
# o gerador é determinístico e reproduz os mesmos arquivos em ~20 s
python gerador/gerar_bronzes_fluxo.py --semente semente --saida dados --n-escolas 2000 --ano 2023

python testes/teste_ponta_a_ponta.py --dados dados    # pipeline de streaming contra o gabarito
pip install -r api/requirements.txt httpx
python testes/teste_api.py                            # API com modelo no formato do EXPORT MODEL
python testes/teste_publicacao_prontas.py             # publicação dos eventos escola_pronta

pip install "apache-beam[gcp]==2.77.0" fastapi uvicorn
python dataflow/testes/teste_pipeline_local.py        # Dataflow com API falsa (503 e 422 injetados)
python dataflow/testes/teste_streaming_local.py       # modo streaming com TestStream e janelas

cd atlas && pip install -r requirements-test.txt && python -m testes.teste_atlas_local && cd ..
sudo bash orquestracao/n8n/testes/rodar_testes.sh     # workflows num n8n real contra APIs falsas do Google
```

| Teste | Resultado |
|---|---|
| Pipeline de streaming | 69.078 mensagens no destino esperado; 11.313 defeitos detectados pela regra certa; gold idêntica ao gabarito (1.825 linhas, 87 colunas); MERGE incremental em 16 micro-lotes chega à mesma gold |
| API | previsões idênticas à referência para 1.825 escolas do fluxo e 3.106 reais (diferença máxima 5×10⁻⁷); 36 verificações |
| Dataflow em lote | 300 escolas + 5 defeituosas, 21 chamadas para 305 eventos; 12 verificações |
| Dataflow em streaming | 90 predições em 3 janelas, 8 chamadas |
| Publicação de escolas prontas | 200 eventos no primeiro ciclo, 0 nos seguintes, todos dentro do contrato |
| Atlas | 19 verificações |
| Workflows n8n | 15 execuções, 49 verificações |

### Implantação no GCP

Os scripts são idempotentes, explicam no cabeçalho o que fazem e exigem papel de Proprietário (ou equivalente) no projeto.

```bash
# Trabalho 2
bash infra/implantar.sh            # Pub/Sub, serviço de limpeza, job da gold, tabelas e views
bash infra/registrar_modelo.sh     # EXPORT MODEL + Vertex AI Model Registry (não rodar sobre a v2 corrigida)
bash infra/implantar_api.sh        # imagem da API + Cloud Run

# Trabalho 3
bash infra/t3/10_preparar.sh       # APIs, bucket, tabelas, views e procedimentos (sql/07 a 10)
bash infra/t3/30_dataflow.sh construir && bash infra/t3/30_dataflow.sh iniciar
bash infra/t3/40_atlas.sh          # job de preparação e serviço do Atlas
bash infra/t3/50_vm_n8n.sh         # VM, Docker e importação dos workflows
bash infra/t3/50_vm_n8n.sh tunel   # acesso ao painel do n8n por IAP (http://localhost:5678)

# Encerrar
bash infra/t3/30_dataflow.sh drenar
bash infra/t3/90_desligar.sh pausar     # drena o Dataflow, para a VM do n8n e tira a instância mínima do Atlas
```

As consultas comentadas para a demonstração estão em `sql/11_consultas_finais.sql` (T3) e `sql/03_monitoramento_demo.sql` (T2).

## 8. Limitações

1. **Os eventos derivam de escolas reais de 2019, não de registros de 2023.** Têm ruído, defeitos controlados, código próprio e corpo docente reconstruído. Por isso a avaliação no streaming não é um teste novo de generalização: tende a repetir a avaliação de 2019.
2. **O ano gravado desloca a predição.** `ano` é uma feature numérica com peso de 0,066 por ano, então rotular os eventos como 2023 soma cerca de 0,26 ponto a toda predição em relação a 2019. É um exemplo de drift por feature temporal; gerar com `--ano 2019` elimina o efeito.
3. **Colunas do censo que mudaram entre os anos.** Em 2019, oito atributos vêm sempre nulos da Base dos Dados e viram 0 (como `quantidade_funcionario`), e doze colunas constantes no treino variam e têm peso zero. O streaming herda isso do lote.
4. **Agregado de docentes reconstruído.** O SQL original da `silver_censo_docente_agregado` não ficou no histórico de jobs; nomes e tipos vêm do DDL de produção e as expressões foram inferidas das estatísticas reais da gold.
5. **Turmas por docente reduzidas** (média de 1,35 contra 4 a 5 na realidade) para manter o volume demonstrável; as contagens de docentes distintos não mudam.
6. **Posição no mapa aproximada.** Sem o catálogo de escolas do INEP, cada escola é posicionada perto da sede do município. Os custos das ações no simulador são relativos (1 a 4), e as contribuições mostradas são do modelo linear, não efeitos causais.
7. **Partida a frio da API.** Com zero instâncias, a primeira requisição espera o TensorFlow carregar (10 a 20 s).
8. **Autorremediação não validada em produção.** O workflow 03 pode reiniciar a gold parada durante uma janela de demonstração, mas isso só foi testado contra APIs falsas.
