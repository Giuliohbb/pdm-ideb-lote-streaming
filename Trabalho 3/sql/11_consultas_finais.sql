-- =============================================================================
-- Trabalho 3: consultas finais (demonstração ao vivo e números da apresentação).
-- Rode uma por vez no console do BigQuery. Cada uma diz o que mostra e em qual slide entra.
-- =============================================================================

-- 1. Funil ponta a ponta da última hora: do evento cru à predição gravada pelo Dataflow.  [slide de arquitetura / demo]
SELECT 'mensagens cruas no Pub/Sub (bronze)' AS etapa, COUNT(*) AS quantidade
FROM `platinum-avenue-505512-t5.trabalho_pdm.bronze_stream_eventos`
WHERE publish_time > TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL 1 HOUR)
UNION ALL
SELECT 'aceitas pela limpeza (silvers)', COUNTIF(status = 'aceito')
FROM `platinum-avenue-505512-t5.trabalho_pdm.auditoria_limpeza_stream`
WHERE processado_em > TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL 1 HOUR)
UNION ALL
SELECT 'escolas prontas na gold (eventos publicados)', COUNT(*)
FROM `platinum-avenue-505512-t5.trabalho_pdm.bronze_eventos_escolas_prontas`
WHERE publish_time > TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL 1 HOUR)
UNION ALL
SELECT 'enriquecidas pelo Dataflow com a API', COUNT(*)
FROM `platinum-avenue-505512-t5.trabalho_pdm.vw_predicoes_dedup`
WHERE processado_em > TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL 1 HOUR)
UNION ALL
SELECT 'na dead letter do Dataflow', COUNT(*)
FROM `platinum-avenue-505512-t5.trabalho_pdm.dlq_predicoes_stream`
WHERE registrado_em > TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL 1 HOUR);

-- 2. As últimas escolas enriquecidas: o que o professor vê "chegar".  [demo]
SELECT processado_em, id_escola, sigla_uf, municipio, ROUND(ideb_previsto, 2) AS ideb_previsto,
       ideb_real, ROUND(latencia_chamada_ms) AS ms_api, tamanho_lote, ROUND(segundos_desde_gold, 1) AS s_desde_gold
FROM `platinum-avenue-505512-t5.trabalho_pdm.vw_predicoes_ao_vivo`
ORDER BY processado_em DESC
LIMIT 20;

-- 3. Desempenho do caminho de tempo real (última hora).  [slide de métricas]
SELECT
  COUNT(*) AS predicoes,
  APPROX_QUANTILES(TIMESTAMP_DIFF(processado_em, gold_atualizado_em, MILLISECOND) / 1000, 100)[OFFSET(50)] AS s_gold_ate_predicao_p50,
  APPROX_QUANTILES(TIMESTAMP_DIFF(processado_em, gold_atualizado_em, MILLISECOND) / 1000, 100)[OFFSET(95)] AS s_gold_ate_predicao_p95,
  APPROX_QUANTILES(latencia_chamada_ms, 100)[OFFSET(50)] AS ms_chamada_api_p50,
  APPROX_QUANTILES(latencia_chamada_ms, 100)[OFFSET(95)] AS ms_chamada_api_p95,
  ROUND(AVG(latencia_api_ms), 2) AS ms_inferencia_dentro_da_api,
  ROUND(AVG(tamanho_lote), 1) AS escolas_por_requisicao
FROM `platinum-avenue-505512-t5.trabalho_pdm.silver_predicoes_stream`
WHERE processado_em > TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL 1 HOUR);

-- 4. Vazão minuto a minuto.  [slide de métricas, gráfico]
SELECT * FROM `platinum-avenue-505512-t5.trabalho_pdm.vw_desempenho_pipeline`
WHERE minuto > TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL 1 HOUR)
ORDER BY minuto;

-- 5. Os dois caminhos de inferência concordam? API no Cloud Run (via Dataflow) x ML.PREDICT.  [slide de validação]
SELECT COUNT(*) AS escolas_comparadas,
       COUNTIF(diferenca < 0.001) AS dentro_de_0_001,
       MAX(diferenca) AS maior_diferenca
FROM `platinum-avenue-505512-t5.trabalho_pdm.vw_comparacao_api_bqml`;

-- 6. Dead letter por motivo e reprocessamento.  [slide de tratamento de erros]
SELECT d.motivo, COUNT(*) AS eventos, COUNT(r.evento_id) AS reprocessados
FROM `platinum-avenue-505512-t5.trabalho_pdm.dlq_predicoes_stream` AS d
LEFT JOIN `platinum-avenue-505512-t5.trabalho_pdm.ops_dlq_reprocessados` AS r USING (evento_id)
GROUP BY d.motivo
ORDER BY eventos DESC;

-- 7. Janelas de 60 s calculadas dentro do Dataflow (últimas 10 janelas).  [demo]
SELECT janela_inicio, sigla_uf, escolas, ideb_previsto_medio, ideb_real_medio, latencia_media_ms
FROM `platinum-avenue-505512-t5.trabalho_pdm.gold_metricas_janela_stream`
WHERE janela_inicio > TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL 15 MINUTE)
ORDER BY janela_inicio DESC, escolas DESC
LIMIT 30;

-- 8. Gold de predições: lote (BigQuery ML) e streaming (API) lado a lado.  [slide de integração]
SELECT origem, ano, COUNT(*) AS escolas, ROUND(AVG(ideb_previsto), 3) AS ideb_previsto_medio,
       ROUND(AVG(erro_absoluto), 3) AS mae, MAX(atualizado_em) AS ultima_atualizacao
FROM `platinum-avenue-505512-t5.trabalho_pdm.gold_predicoes_ideb`
GROUP BY origem, ano
ORDER BY origem, ano;

-- 9. Disponibilidade medida pelo orquestrador nas últimas 24 h.  [slide de orquestração]
SELECT componente, COUNT(*) AS verificacoes, COUNTIF(status = 'ok') AS ok,
       COUNTIF(status = 'falha') AS falhas,
       ROUND(100 * COUNTIF(status = 'ok') / COUNT(*), 1) AS pct_ok, MAX(verificado_em) AS ultima
FROM `platinum-avenue-505512-t5.trabalho_pdm.ops_saude_servicos`
WHERE verificado_em > TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL 24 HOUR)
GROUP BY componente
ORDER BY componente;

-- 10. Trilha das execuções do orquestrador.  [slide de orquestração]
SELECT registrado_em, workflow, etapa, status, detalhe
FROM `platinum-avenue-505512-t5.trabalho_pdm.ops_execucoes`
ORDER BY registrado_em DESC
LIMIT 30;
