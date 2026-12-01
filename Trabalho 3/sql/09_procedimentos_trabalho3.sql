-- =============================================================================
-- Trabalho 3: procedimentos armazenados chamados pelo orquestrador (n8n).
--   bq query --use_legacy_sql=false < sql/09_procedimentos_trabalho3.sql
--
-- Por que procedimentos: o SQL fica versionado no repositório e revisado como código, e o workflow
-- do n8n faz só "CALL trabalho_pdm.sp_...()", o que deixa cada nó curto e legível.
-- =============================================================================

-- Consolida a gold de predições com o que o Dataflow gravou (streaming via API).
-- Uma linha por escola e ano: vence a maior versão da gold; na mesma versão, a predição mais recente.
CREATE OR REPLACE PROCEDURE `platinum-avenue-505512-t5.trabalho_pdm.sp_merge_gold_predicoes`()
BEGIN
  MERGE `platinum-avenue-505512-t5.trabalho_pdm.gold_predicoes_ideb` AS T
  USING (
    SELECT *
    FROM `platinum-avenue-505512-t5.trabalho_pdm.vw_predicoes_dedup`
    QUALIFY ROW_NUMBER() OVER (PARTITION BY id_escola, ano ORDER BY versao_gold DESC, processado_em DESC) = 1
  ) AS S
  ON T.id_escola = S.id_escola AND T.ano = S.ano
  WHEN MATCHED AND (T.origem != 'streaming_api' OR S.versao_gold > T.versao_gold
                    OR (S.versao_gold = T.versao_gold AND S.processado_em > T.previsto_em)) THEN UPDATE SET
    origem = 'streaming_api', versao_gold = S.versao_gold, sigla_uf = S.sigla_uf, id_municipio = S.id_municipio,
    rede = S.rede, tipo_localizacao = S.tipo_localizacao, inse = S.inse, ideb_real = S.ideb_real,
    ideb_previsto = S.ideb_previsto, erro_absoluto = S.erro_absoluto, modelo_versao = S.modelo_versao,
    evento_id = S.evento_id, previsto_em = S.processado_em, atualizado_em = CURRENT_TIMESTAMP()
  WHEN NOT MATCHED THEN INSERT (id_escola, ano, origem, versao_gold, sigla_uf, id_municipio, rede, tipo_localizacao,
    inse, ideb_real, ideb_previsto, erro_absoluto, modelo_versao, evento_id, previsto_em, atualizado_em)
  VALUES (S.id_escola, S.ano, 'streaming_api', S.versao_gold, S.sigla_uf, S.id_municipio, S.rede, S.tipo_localizacao,
    S.inse, S.ideb_real, S.ideb_previsto, S.erro_absoluto, S.modelo_versao, S.evento_id, S.processado_em,
    CURRENT_TIMESTAMP());
  SELECT 'sp_merge_gold_predicoes' AS etapa, @@row_count AS linhas_afetadas;
END;

-- Inferência em lote: o mesmo modelo, rodando no BigQuery ML sobre a gold histórica de um ano.
-- Alimenta o Atlas com todas as escolas de 2019 (a API cuida das escolas que chegam pelo streaming).
CREATE OR REPLACE PROCEDURE `platinum-avenue-505512-t5.trabalho_pdm.sp_predicoes_lote`(ano_ref INT64)
BEGIN
  MERGE `platinum-avenue-505512-t5.trabalho_pdm.gold_predicoes_ideb` AS T
  USING (
    SELECT id_escola, ano, sigla_uf, id_municipio, rede, tipo_localizacao, inse,
           ideb AS ideb_real, predicted_ideb AS ideb_previsto
    FROM ML.PREDICT(MODEL `platinum-avenue-505512-t5.trabalho_pdm.modelo_ideb`, (
      SELECT * FROM `platinum-avenue-505512-t5.trabalho_pdm.gold_ideb_features` WHERE ano = ano_ref))
  ) AS S
  ON T.id_escola = S.id_escola AND T.ano = S.ano
  WHEN MATCHED AND T.origem = 'lote_bqml' THEN UPDATE SET
    ideb_real = S.ideb_real, ideb_previsto = S.ideb_previsto, erro_absoluto = ABS(S.ideb_real - S.ideb_previsto),
    previsto_em = CURRENT_TIMESTAMP(), atualizado_em = CURRENT_TIMESTAMP()
  WHEN NOT MATCHED THEN INSERT (id_escola, ano, origem, versao_gold, sigla_uf, id_municipio, rede, tipo_localizacao,
    inse, ideb_real, ideb_previsto, erro_absoluto, modelo_versao, evento_id, previsto_em, atualizado_em)
  VALUES (S.id_escola, S.ano, 'lote_bqml', NULL, S.sigla_uf, S.id_municipio, S.rede, S.tipo_localizacao,
    S.inse, S.ideb_real, S.ideb_previsto, ABS(S.ideb_real - S.ideb_previsto), 'modelo_ideb (BigQuery ML)', NULL,
    CURRENT_TIMESTAMP(), CURRENT_TIMESTAMP());
  SELECT 'sp_predicoes_lote' AS etapa, @@row_count AS linhas_afetadas;
END;

-- Checagens de qualidade e integração. Devolve uma linha por checagem; o n8n alerta se houver 'alerta'.
CREATE OR REPLACE PROCEDURE `platinum-avenue-505512-t5.trabalho_pdm.sp_checagens_qualidade`()
BEGIN
  WITH
  gold_sem_predicao AS (
    -- versões da gold de streaming que ficaram prontas há mais de 10 min e não têm predição da API
    SELECT COUNT(*) AS n
    FROM `platinum-avenue-505512-t5.trabalho_pdm.gold_ideb_features_stream` AS g
    LEFT JOIN `platinum-avenue-505512-t5.trabalho_pdm.vw_predicoes_dedup` AS p
      ON p.id_escola = g.id_escola AND p.ano = g.ano AND p.versao_gold = g.versao
    WHERE p.evento_id IS NULL AND g.atualizado_em < TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL 10 MINUTE)
  ),
  ultima_hora AS (
    SELECT
      (SELECT COUNT(*) FROM `platinum-avenue-505512-t5.trabalho_pdm.silver_predicoes_stream`
        WHERE processado_em > TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL 1 HOUR)) AS pred,
      (SELECT COUNT(*) FROM `platinum-avenue-505512-t5.trabalho_pdm.dlq_predicoes_stream`
        WHERE registrado_em > TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL 1 HOUR)) AS dlq
  ),
  divergencia AS (
    SELECT IFNULL(MAX(diferenca), 0) AS d
    FROM `platinum-avenue-505512-t5.trabalho_pdm.vw_comparacao_api_bqml`
    WHERE processado_em > TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL 24 HOUR)
  ),
  dlq_reprocessavel AS (
    SELECT COUNT(*) AS n FROM `platinum-avenue-505512-t5.trabalho_pdm.vw_dlq_pendente` WHERE motivo = 'api_indisponivel'
  ),
  gold_nula AS (
    SELECT COUNT(*) AS n FROM `platinum-avenue-505512-t5.trabalho_pdm.gold_predicoes_ideb` WHERE ideb_previsto IS NULL
  )
  SELECT 'versoes_gold_sem_predicao' AS checagem, CAST(n AS FLOAT64) AS valor, 0.0 AS limite,
         IF(n > 0, 'alerta', 'ok') AS status,
         'escolas prontas ha mais de 10 min sem predicao da API (Dataflow parado ou atrasado?)' AS explicacao
  FROM gold_sem_predicao
  UNION ALL
  SELECT 'taxa_dead_letter_1h', ROUND(SAFE_DIVIDE(dlq, pred + dlq), 4), 0.05,
         IF(SAFE_DIVIDE(dlq, pred + dlq) > 0.05, 'alerta', 'ok'), 'fracao dos eventos da ultima hora que foram para a dead letter'
  FROM ultima_hora
  UNION ALL
  SELECT 'divergencia_api_bqml_24h', ROUND(d, 6), 0.001, IF(d > 0.001, 'alerta', 'ok'),
         'maior diferenca entre a predicao da API e o ML.PREDICT para a mesma escola e versao'
  FROM divergencia
  UNION ALL
  SELECT 'dlq_reprocessavel_pendente', CAST(n AS FLOAT64), 0.0, IF(n > 0, 'alerta', 'ok'),
         'eventos que falharam por indisponibilidade da API e aguardam o workflow 06'
  FROM dlq_reprocessavel
  UNION ALL
  SELECT 'gold_predicoes_sem_valor', CAST(n AS FLOAT64), 0.0, IF(n > 0, 'alerta', 'ok'),
         'linhas da gold de predicoes sem ideb_previsto'
  FROM gold_nula;
END;

-- Eventos da dead letter que podem ser reenviados (a API estava fora do ar), já em base64 para o Pub/Sub.
CREATE OR REPLACE PROCEDURE `platinum-avenue-505512-t5.trabalho_pdm.sp_dlq_para_reprocessar`(limite INT64)
BEGIN
  -- LIMIT aceita parâmetro de consulta, mas não a variável local do procedimento.
  EXECUTE IMMEDIATE """
  SELECT evento_id, TO_BASE64(CAST(payload AS BYTES)) AS data_b64, id_escola
  FROM `platinum-avenue-505512-t5.trabalho_pdm.vw_dlq_pendente`
  WHERE motivo = 'api_indisponivel' AND evento_id IS NOT NULL
  QUALIFY ROW_NUMBER() OVER (PARTITION BY evento_id ORDER BY registrado_em DESC) = 1
  ORDER BY evento_id
  LIMIT @limite
  """ USING limite AS limite;
END;

CREATE OR REPLACE PROCEDURE `platinum-avenue-505512-t5.trabalho_pdm.sp_registrar_dlq_reprocessados`(ids ARRAY<STRING>, execucao STRING)
BEGIN
  INSERT INTO `platinum-avenue-505512-t5.trabalho_pdm.ops_dlq_reprocessados` (evento_id, reprocessado_em, execucao_n8n)
  SELECT id, CURRENT_TIMESTAMP(), execucao FROM UNNEST(ids) AS id;
  SELECT 'sp_registrar_dlq_reprocessados' AS etapa, ARRAY_LENGTH(ids) AS registrados;
END;
