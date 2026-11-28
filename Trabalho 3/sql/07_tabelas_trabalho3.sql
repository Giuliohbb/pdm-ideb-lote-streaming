-- =============================================================================
-- Trabalho 3: tabelas novas no dataset trabalho_pdm.
-- Idempotente (CREATE TABLE IF NOT EXISTS). Rodar com:
--   bq query --use_legacy_sql=false < sql/07_tabelas_trabalho3.sql
--
-- Camadas do Trabalho 3, ao lado das do lote (fase 1) e do streaming (fase 2):
--   bronze  bronze_eventos_escolas_prontas   evento cru publicado pelo job da gold (assinatura BigQuery)
--   silver  silver_predicoes_stream          cada evento enriquecido pelo Dataflow com a predição da API
--           dlq_predicoes_stream             o que o Dataflow não conseguiu enriquecer, com o motivo
--   gold    gold_predicoes_ideb              última predição por escola e ano (streaming via API + lote via BigQuery ML)
--           gold_metricas_janela_stream      agregados por UF em janelas fixas de 60 s, calculados no Dataflow
--   ops     ops_saude_servicos, ops_execucoes, ops_dlq_reprocessados   gravadas pelo orquestrador (n8n)
--   ref     ref_municipios, ref_catalogo_escolas                        coordenadas para o Atlas
-- =============================================================================

-- Bronze: evento "escola_pronta" exatamente como foi publicado (auditoria e reprocessamento).
-- Mesmo esquema exigido pela assinatura BigQuery do Pub/Sub com --write-metadata.
CREATE TABLE IF NOT EXISTS `platinum-avenue-505512-t5.trabalho_pdm.bronze_eventos_escolas_prontas` (
  subscription_name STRING,
  message_id STRING,
  publish_time TIMESTAMP,
  data STRING,
  attributes STRING
)
PARTITION BY DATE(publish_time)
OPTIONS (description = 'T3. Eventos escola_pronta crus, gravados pela assinatura BigQuery do topico ideb-escolas-prontas.');

-- Silver: append-only, pelo menos uma vez (o Dataflow grava por streaming inserts).
-- Duplicatas eventuais são resolvidas na view vw_predicoes_dedup pelo evento_id.
CREATE TABLE IF NOT EXISTS `platinum-avenue-505512-t5.trabalho_pdm.silver_predicoes_stream` (
  evento_id STRING OPTIONS (description = 'id_escola-ano-vVERSAO, chave de idempotencia'),
  id_escola STRING,
  ano INT64,
  versao_gold INT64,
  sigla_uf STRING,
  id_municipio STRING,
  rede STRING,
  tipo_localizacao STRING,
  inse FLOAT64,
  ideb_real FLOAT64,
  ideb_previsto FLOAT64 OPTIONS (description = 'Resposta do POST /predicao da api-ideb no Cloud Run'),
  erro_absoluto FLOAT64,
  avisos STRING OPTIONS (description = 'Lista JSON de avisos da API (nulos, categorias novas)'),
  modelo_nome STRING,
  modelo_versao STRING,
  modelo_backend STRING,
  latencia_api_ms FLOAT64 OPTIONS (description = 'Tempo de inferencia medido dentro da API'),
  latencia_chamada_ms FLOAT64 OPTIONS (description = 'Ida e volta HTTP medida pelo worker do Dataflow'),
  tamanho_lote INT64 OPTIONS (description = 'Escolas na mesma requisicao'),
  origem_evento STRING,
  gold_atualizado_em TIMESTAMP OPTIONS (description = 'Quando a escola ficou pronta na gold de streaming'),
  publicado_em TIMESTAMP OPTIONS (description = 'Publish time do evento no Pub/Sub'),
  processado_em TIMESTAMP OPTIONS (description = 'Quando o Dataflow recebeu a predicao'),
  rotulo_execucao STRING
)
PARTITION BY DATE(processado_em)
CLUSTER BY sigla_uf, id_escola
OPTIONS (description = 'T3. Escolas prontas enriquecidas pelo Dataflow com a predicao da API no Cloud Run.');

-- Dead letter do Dataflow. Nunca é atualizada (linhas no buffer de streaming não aceitam UPDATE);
-- o reprocessamento é registrado em ops_dlq_reprocessados.
CREATE TABLE IF NOT EXISTS `platinum-avenue-505512-t5.trabalho_pdm.dlq_predicoes_stream` (
  evento_id STRING,
  id_escola STRING,
  motivo STRING OPTIONS (description = 'json_invalido | contrato | contrato_api | api_indisponivel'),
  detalhe STRING,
  payload STRING OPTIONS (description = 'Mensagem original, para reprocessar'),
  tentativas INT64,
  registrado_em TIMESTAMP
)
PARTITION BY DATE(registrado_em)
CLUSTER BY motivo
OPTIONS (description = 'T3. Eventos que o Dataflow nao conseguiu enriquecer, com o motivo.');

CREATE TABLE IF NOT EXISTS `platinum-avenue-505512-t5.trabalho_pdm.gold_metricas_janela_stream` (
  janela_inicio TIMESTAMP,
  janela_fim TIMESTAMP,
  sigla_uf STRING,
  escolas INT64,
  ideb_previsto_medio FLOAT64,
  ideb_real_medio FLOAT64,
  erro_medio FLOAT64,
  latencia_media_ms FLOAT64,
  gravado_em TIMESTAMP
)
PARTITION BY DATE(janela_inicio)
CLUSTER BY sigla_uf
OPTIONS (description = 'T3. Agregados por UF em janelas fixas, calculados dentro do Dataflow.');

-- Gold: uma linha por escola e ano, a predição mais recente, venha ela do streaming (API) ou do lote (BigQuery ML).
CREATE TABLE IF NOT EXISTS `platinum-avenue-505512-t5.trabalho_pdm.gold_predicoes_ideb` (
  id_escola STRING,
  ano INT64,
  origem STRING OPTIONS (description = 'streaming_api (Dataflow + Cloud Run) ou lote_bqml (ML.PREDICT)'),
  versao_gold INT64,
  sigla_uf STRING,
  id_municipio STRING,
  rede STRING,
  tipo_localizacao STRING,
  inse FLOAT64,
  ideb_real FLOAT64,
  ideb_previsto FLOAT64,
  erro_absoluto FLOAT64,
  modelo_versao STRING,
  evento_id STRING,
  previsto_em TIMESTAMP,
  atualizado_em TIMESTAMP
)
CLUSTER BY sigla_uf, id_escola
OPTIONS (description = 'T3. Predicao mais recente por escola e ano, consolidada por MERGE (sp_merge_gold_predicoes e sp_predicoes_lote).');

-- Operação (gravadas pelo n8n)
CREATE TABLE IF NOT EXISTS `platinum-avenue-505512-t5.trabalho_pdm.ops_saude_servicos` (
  verificado_em TIMESTAMP,
  execucao_n8n STRING,
  componente STRING,
  status STRING OPTIONS (description = 'ok | alerta | falha'),
  detalhe STRING
)
PARTITION BY DATE(verificado_em)
CLUSTER BY componente
OPTIONS (description = 'T3. Resultado de cada verificacao de saude feita pelo workflow 03 do n8n.');

CREATE TABLE IF NOT EXISTS `platinum-avenue-505512-t5.trabalho_pdm.ops_execucoes` (
  registrado_em TIMESTAMP,
  workflow STRING,
  execucao_n8n STRING,
  etapa STRING,
  status STRING,
  detalhe STRING
)
PARTITION BY DATE(registrado_em)
OPTIONS (description = 'T3. Trilha das execucoes dos workflows do n8n.');

CREATE TABLE IF NOT EXISTS `platinum-avenue-505512-t5.trabalho_pdm.ops_dlq_reprocessados` (
  evento_id STRING,
  reprocessado_em TIMESTAMP,
  execucao_n8n STRING
)
OPTIONS (description = 'T3. Eventos da dead letter republicados pelo workflow 06 do n8n.');

-- Referências para o Atlas
CREATE TABLE IF NOT EXISTS `platinum-avenue-505512-t5.trabalho_pdm.ref_municipios` (
  codigo_ibge STRING,
  nome STRING,
  latitude FLOAT64,
  longitude FLOAT64,
  codigo_uf INT64
)
OPTIONS (description = 'T3. Sede dos municipios (IBGE), carregada de atlas/dados_referencia/municipios.csv.');

CREATE TABLE IF NOT EXISTS `platinum-avenue-505512-t5.trabalho_pdm.ref_catalogo_escolas` (
  id_escola STRING,
  nome_escola STRING,
  latitude FLOAT64,
  longitude FLOAT64
)
OPTIONS (description = 'T3 (opcional). Nome e coordenadas do Catalogo de Escolas do INEP.');
