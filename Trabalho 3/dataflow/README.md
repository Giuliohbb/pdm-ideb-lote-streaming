# Dataflow `ideb-predicao`: escolas prontas enriquecidas pela API

Pipeline Apache Beam 2.77.0 (Python) que atende o núcleo do Trabalho 3: consome eventos do Pub/Sub, faz chamadas HTTP à API de predição no Cloud Run durante o processamento, anexa o resultado ao payload e grava no BigQuery.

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

```bash
bash infra/t3/30_dataflow.sh construir   # Cloud Build + gcloud dataflow flex-template build
bash infra/t3/30_dataflow.sh iniciar     # ou o workflow 04 do n8n
bash infra/t3/30_dataflow.sh drenar      # sempre depois do ensaio ou da apresentação
```

O job roda com 1 worker `n1-standard-2` e Streaming Engine. Custa enquanto está ligado: drene sempre que terminar.
