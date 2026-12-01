# Dataflow `ideb-predicao`: escolas prontas enriquecidas pela API

## Validação real em 30/11/2026

O Flex Template foi construído e executado no projeto `platinum-avenue-505512-t5`, região `us-central1`. O job `2026-11-30_13_30_25-15992760489537240360` (`ideb-predicao-202611302130`) chegou a **JOB_STATE_DRAINED**, às 18:44:13 de Brasília, após o processamento.

| Medida observada | Resultado |
|---|---:|
| Predições / eventos distintos | 1.963 / 1.963 |
| Janelas por UF / soma dos eventos nas janelas | 88 / 1.963 |
| Maior lote | 50 |
| Mediana da chamada à API | 79,29 ms |
| Versões atuais da gold comparadas diretamente com `ML.PREDICT` | 1.825 |
| Divergências acima de 0,001 | 0 |
| Maior diferença absoluta API × BQML | 5,63847864398781e-7 |

As predições incluem versões intermediárias geradas no replay, não escolas únicas. A view de comparação teve 1.826 correspondências históricas; a comparação direta acima conferiu separadamente a gold atual. A latência HTTP não representa a latência ponta a ponta.

Dois eventos publicados intencionalmente no Pub/Sub foram classificados como `json_invalido` e `contrato`. Um terceiro evento foi inserido na DLQ como simulação explícita de `api_indisponivel`; o workflow 06 republicou esse evento, e o Dataflow gerou a predição. A API real não sofreu interrupção provocada; os testes de novas tentativas e isolamento por 422 usaram API falsa localmente.

Evidências: [relatório completo](../evidencias/t3/validacao_fluxos_dataflow_2026-11-30.md), [métricas finais](../evidencias/t3/validacao_2026-11-30/dataflow_metricas_finais.json), [comparação atual](../evidencias/t3/validacao_2026-11-30/comparacao_gold_atual.txt) e [consultas reproduzíveis](../evidencias/t3/consultas_validacao_gcp.sql).

Pipeline Apache Beam 2.77.0 (Python) que atende o núcleo do Trabalho 3: consome eventos do Pub/Sub, faz chamadas HTTP à API de predição no Cloud Run durante o processamento, anexa o resultado ao payload e grava no BigQuery.

## Demonstração e encerramento em 01/12/2026

Um novo replay de 50 escolas foi mostrado no Atlas Ao vivo. O Dataflow `ideb-predicao-202612011807` terminou **Drained, com zero workers**, e a execução contínua `gold-ideb-9xqjj` foi cancelada separadamente, com **zero tarefas em execução**. Os padrões restaurados em 30/11 não comprovam os valores salvos após a demonstração de hoje: conferir 01/04 antes do próximo ensaio. [Registro completo](../evidencias/t3/validacao_demonstracao_2026-12-01.md) e [15 prints](../evidencias/t3/LEIAME.md#as-15-capturas-para-a-entrega).

## O que entra e o que sai

**Entrada:** assinatura `sub-escolas-prontas-dataflow` do tópico `ideb-escolas-prontas`. Cada mensagem é publicada pelo job `gold-ideb` quando uma escola fica completa na gold de streaming ou muda de versão:

```json
{"tipo": "escola_pronta", "evento_id": "35990001-2023-v1", "id_escola": "35990001", "ano": 2023,
 "versao_gold": 1, "gold_atualizado_em": "...", "origem": "gold-ideb", "escola": { ...87 colunas da gold... }}
```

**Saídas:**

| Tabela | Conteúdo |
|---|---|
| `silver_predicoes_stream` | o evento com a predição anexada (`ideb_previsto`, `modelo_versao`, avisos da API), latências e tamanho do lote |
| `dlq_predicoes_stream` | o que não pôde ser enriquecido, com o motivo e o payload original |
| `gold_metricas_janela_stream` | médias por UF em janelas fixas de 60 s, calculadas dentro do Dataflow |

## Etapas

1. **DecodificarValidar** (`transformacoes.DecodificarEvento`): JSON inválido ou fora do contrato (as 85 features da API, tipos, `id_escola` com 8 dígitos) vai para a dead letter com `motivo = json_invalido | contrato`. O contrato está em `contrato.py`, copiado de `api/app/features.py`.
2. **ChavePorFragmento + GroupIntoBatches(50, 2 s)**: agrupa até 50 escolas por requisição, ou o que houver em 2 segundos. As chaves (`crc32 % 4`) permitem até 4 lotes em paralelo sem perder a eficiência do lote.
3. **ChamarApiCloudRun** (`ChamarApiEmLote`): uma `requests.Session` por worker, com `urllib3.Retry` para 429 e 5xx (espera exponencial, respeita `Retry-After`) e tempo limite por chamada. Se a API recusar o lote com 4xx, o lote é dividido ao meio até isolar a escola problemática (cerca de 2·log2(n) chamadas), que vai para a dead letter com `motivo = contrato_api`; as outras seguem. Se a API continuar fora do ar depois das tentativas, o lote vai para a dead letter com `motivo = api_indisponivel`, e o workflow 06 do n8n republica esses eventos depois.
4. **Janelas**: `FixedWindows(60 s)` por UF, com contagem, médias e latência.

Métricas do Beam (aparecem no console do Dataflow): `eventos_lidos`, `eventos_invalidos`, `chamadas_api`, `chamadas_api_falha`, `novas_tentativas_http`, `predicoes_ok`, `eventos_dead_letter`, `latencia_chamada_ms`, `tamanho_lote`.

## Testes locais (sem GCP)

```bash
pip install "apache-beam[gcp]==2.77.0" fastapi uvicorn
python dataflow/testes/teste_pipeline_local.py     # 300 escolas + 5 defeituosas, API falsa com 503 e 422 injetados (12 verificações)
python dataflow/testes/teste_streaming_local.py    # TestStream em modo streaming, janelas de 60 s
```

Os testes usam o PrismRunner (o DirectRunner antigo não aceita o temporizador de tempo real do `GroupIntoBatches`) e uma API falsa (`testes/api_falsa.py`) que calcula a mesma regressão linear do `modelo_ideb` com os pesos de `semente/`.

## Flex Template

`Dockerfile` monta uma imagem só, que serve de lançador do template e de contêiner dos workers (com as dependências já instaladas). `metadata.json` declara os parâmetros.

Correções verificadas no GCP: Cloud Build com canal de worker `2026.09` conforme o script de construção, compatível com as camadas da imagem Beam; instalação explícita de `build`, `setuptools` e `wheel` no launcher Python 3.12 e criação do pacote durante o build; `stagingLocation` explícito no lançamento pelo workflow 04. O primeiro lançamento que falhou está preservado como diagnóstico, e o estado final bem-sucedido deve ser usado para comprovar a execução. Veja as [notas da implantação](../docs/NOTAS_DA_IMPLANTACAO.md).

```bash
bash infra/t3/30_dataflow.sh construir   # Cloud Build + gcloud dataflow flex-template build
bash infra/t3/30_dataflow.sh iniciar     # ou o workflow 04 do n8n
bash infra/t3/30_dataflow.sh drenar      # sempre depois do ensaio ou da apresentação
```

O job roda com 1 worker `n1-standard-2` e Streaming Engine. Custa enquanto está ligado: drene sempre que terminar.
