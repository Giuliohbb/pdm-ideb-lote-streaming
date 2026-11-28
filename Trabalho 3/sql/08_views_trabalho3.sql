-- =============================================================================
-- Trabalho 3: views sobre as tabelas novas.
--   bq query --use_legacy_sql=false < sql/08_views_trabalho3.sql
-- =============================================================================

-- Uma linha por evento: o Dataflow grava pelo menos uma vez, então um reenvio pode duplicar.
CREATE OR REPLACE VIEW `platinum-avenue-505512-t5.trabalho_pdm.vw_predicoes_dedup` AS
SELECT *
FROM `platinum-avenue-505512-t5.trabalho_pdm.silver_predicoes_stream`
WHERE ideb_previsto IS NOT NULL
QUALIFY ROW_NUMBER() OVER (PARTITION BY evento_id ORDER BY processado_em DESC) = 1;

-- Posição de cada escola: coordenada do Catálogo de Escolas do INEP quando existir; senão, sede do
-- município com um deslocamento determinístico (mesma escola, mesmo ponto), sinalizado em posicao_aproximada.
CREATE OR REPLACE VIEW `platinum-avenue-505512-t5.trabalho_pdm.vw_posicao_escolas` AS
WITH escolas AS (
  SELECT DISTINCT id_escola, id_municipio FROM `platinum-avenue-505512-t5.trabalho_pdm.gold_predicoes_ideb`
)
SELECT
  e.id_escola,
  e.id_municipio,
  m.nome AS municipio,
  c.nome_escola,
  COALESCE(c.latitude,
           m.latitude + (MOD(ABS(FARM_FINGERPRINT(CONCAT(e.id_escola, 'y'))), 2001) / 1000 - 1) * 0.06) AS latitude,
  COALESCE(c.longitude,
           m.longitude + (MOD(ABS(FARM_FINGERPRINT(CONCAT(e.id_escola, 'x'))), 2001) / 1000 - 1) * 0.06) AS longitude,
  c.latitude IS NULL AS posicao_aproximada
FROM escolas AS e
LEFT JOIN `platinum-avenue-505512-t5.trabalho_pdm.ref_municipios` AS m ON m.codigo_ibge = e.id_municipio
LEFT JOIN `platinum-avenue-505512-t5.trabalho_pdm.ref_catalogo_escolas` AS c ON c.id_escola = e.id_escola;

-- Painel "ao vivo" do Atlas: o que o Dataflow enriqueceu na última hora.
CREATE OR REPLACE VIEW `platinum-avenue-505512-t5.trabalho_pdm.vw_predicoes_ao_vivo` AS
SELECT
  p.evento_id, p.id_escola, p.ano, p.versao_gold, p.sigla_uf, p.id_municipio, m.nome AS municipio,
  p.rede, p.ideb_real, p.ideb_previsto, p.erro_absoluto, p.modelo_versao,
  p.latencia_chamada_ms, p.tamanho_lote,
  TIMESTAMP_DIFF(p.processado_em, p.gold_atualizado_em, MILLISECOND) / 1000 AS segundos_desde_gold,
  p.processado_em,
  m.latitude + (MOD(ABS(FARM_FINGERPRINT(CONCAT(p.id_escola, 'y'))), 2001) / 1000 - 1) * 0.06 AS latitude,
  m.longitude + (MOD(ABS(FARM_FINGERPRINT(CONCAT(p.id_escola, 'x'))), 2001) / 1000 - 1) * 0.06 AS longitude
FROM `platinum-avenue-505512-t5.trabalho_pdm.vw_predicoes_dedup` AS p
LEFT JOIN `platinum-avenue-505512-t5.trabalho_pdm.ref_municipios` AS m ON m.codigo_ibge = p.id_municipio
WHERE p.processado_em >= TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL 60 MINUTE);

-- Consistência entre os dois caminhos de inferência do mesmo modelo:
-- streaming (Dataflow -> API no Cloud Run) x micro-lote (ML.PREDICT no job da gold).
CREATE OR REPLACE VIEW `platinum-avenue-505512-t5.trabalho_pdm.vw_comparacao_api_bqml` AS
SELECT
  a.id_escola, a.ano, a.versao_gold, a.sigla_uf,
  a.ideb_previsto AS previsto_api,
  b.ideb_previsto AS previsto_bqml,
  ABS(a.ideb_previsto - b.ideb_previsto) AS diferenca,
  a.processado_em
FROM `platinum-avenue-505512-t5.trabalho_pdm.vw_predicoes_dedup` AS a
JOIN `platinum-avenue-505512-t5.trabalho_pdm.predicoes_ideb_stream` AS b
  ON b.id_escola = a.id_escola AND b.ano = a.ano AND b.versao_gold = a.versao_gold;

-- Desempenho minuto a minuto do caminho de tempo real.
CREATE OR REPLACE VIEW `platinum-avenue-505512-t5.trabalho_pdm.vw_desempenho_pipeline` AS
WITH pred AS (
  SELECT
    TIMESTAMP_TRUNC(processado_em, MINUTE) AS minuto,
    COUNT(*) AS predicoes,
    COUNT(DISTINCT id_escola) AS escolas,
    APPROX_QUANTILES(TIMESTAMP_DIFF(processado_em, gold_atualizado_em, MILLISECOND) / 1000, 100)[OFFSET(50)] AS s_gold_ate_predicao_p50,
    APPROX_QUANTILES(TIMESTAMP_DIFF(processado_em, gold_atualizado_em, MILLISECOND) / 1000, 100)[OFFSET(95)] AS s_gold_ate_predicao_p95,
    APPROX_QUANTILES(TIMESTAMP_DIFF(processado_em, publicado_em, MILLISECOND) / 1000, 100)[OFFSET(50)] AS s_pubsub_ate_predicao_p50,
    APPROX_QUANTILES(latencia_chamada_ms, 100)[OFFSET(50)] AS ms_chamada_api_p50,
    APPROX_QUANTILES(latencia_chamada_ms, 100)[OFFSET(95)] AS ms_chamada_api_p95,
    AVG(tamanho_lote) AS escolas_por_requisicao
  FROM `platinum-avenue-505512-t5.trabalho_pdm.silver_predicoes_stream`
  GROUP BY minuto
),
dlq AS (
  SELECT TIMESTAMP_TRUNC(registrado_em, MINUTE) AS minuto, COUNT(*) AS dead_letter
  FROM `platinum-avenue-505512-t5.trabalho_pdm.dlq_predicoes_stream`
  GROUP BY minuto
)
SELECT p.*, IFNULL(d.dead_letter, 0) AS dead_letter,
       SAFE_DIVIDE(IFNULL(d.dead_letter, 0), p.predicoes + IFNULL(d.dead_letter, 0)) AS taxa_dead_letter
FROM pred AS p
LEFT JOIN dlq AS d USING (minuto);

-- O que ainda está pendente na dead letter (o reprocessamento é registrado à parte).
CREATE OR REPLACE VIEW `platinum-avenue-505512-t5.trabalho_pdm.vw_dlq_pendente` AS
SELECT d.*
FROM `platinum-avenue-505512-t5.trabalho_pdm.dlq_predicoes_stream` AS d
LEFT JOIN `platinum-avenue-505512-t5.trabalho_pdm.ops_dlq_reprocessados` AS r USING (evento_id)
WHERE r.evento_id IS NULL;

-- Fonte do Atlas: predição mais recente por escola, com posição, nome e meta do INEP.
CREATE OR REPLACE VIEW `platinum-avenue-505512-t5.trabalho_pdm.vw_atlas_escolas` AS
WITH meta AS (
  SELECT CAST(id_escola AS STRING) AS id_escola, ano, ANY_VALUE(projecao) AS meta_inep
  FROM `platinum-avenue-505512-t5.trabalho_pdm.bronze_ideb_escola`
  WHERE STARTS_WITH(LOWER(anos_escolares), 'finais')
  GROUP BY 1, 2
)
SELECT g.*, p.municipio, p.nome_escola, p.latitude, p.longitude, p.posicao_aproximada, meta.meta_inep
FROM `platinum-avenue-505512-t5.trabalho_pdm.gold_predicoes_ideb` AS g
LEFT JOIN `platinum-avenue-505512-t5.trabalho_pdm.vw_posicao_escolas` AS p USING (id_escola)
LEFT JOIN meta USING (id_escola, ano);
