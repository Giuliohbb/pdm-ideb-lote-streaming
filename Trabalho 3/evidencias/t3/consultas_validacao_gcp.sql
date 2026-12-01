-- Validação somente leitura do caminho Pub/Sub -> Dataflow -> API -> BigQuery.
-- Execute após consumir a fila e novamente após drenar o Dataflow.
SELECT rotulo_execucao, COUNT(*) AS predicoes, COUNT(DISTINCT evento_id) AS eventos,
       MIN(processado_em) AS primeira, MAX(processado_em) AS ultima,
       MAX(tamanho_lote) AS maior_lote,
       APPROX_QUANTILES(latencia_chamada_ms, 100)[OFFSET(50)] AS api_ms_p50
FROM `platinum-avenue-505512-t5.trabalho_pdm.silver_predicoes_stream`
GROUP BY rotulo_execucao;

SELECT COUNT(*) AS comparacoes, MAX(diferenca) AS maior_diferenca,
       COUNTIF(diferenca > 0.001) AS divergencias
FROM `platinum-avenue-505512-t5.trabalho_pdm.vw_comparacao_api_bqml`;

-- A tabela de predições do T2 pode conservar versões anteriores. Compara também
-- todas as versões atuais diretamente com ML.PREDICT, após o replay do produtor.
WITH b AS (
  SELECT id_escola, ano, versao, predicted_ideb
  FROM ML.PREDICT(MODEL `platinum-avenue-505512-t5.trabalho_pdm.modelo_ideb`,
    (SELECT * FROM `platinum-avenue-505512-t5.trabalho_pdm.gold_ideb_features_stream`))
), p AS (
  SELECT * FROM `platinum-avenue-505512-t5.trabalho_pdm.vw_predicoes_dedup`
  QUALIFY ROW_NUMBER() OVER (
    PARTITION BY id_escola, ano ORDER BY versao_gold DESC, processado_em DESC) = 1
)
SELECT COUNT(*) AS escolas_atuais_comparadas,
       MAX(ABS(p.ideb_previsto - b.predicted_ideb)) AS maior_diferenca,
       COUNTIF(ABS(p.ideb_previsto - b.predicted_ideb) > 0.001) AS divergencias
FROM b JOIN p ON p.id_escola = b.id_escola AND p.ano = b.ano AND p.versao_gold = b.versao;

SELECT motivo, COUNT(*) AS eventos
FROM `platinum-avenue-505512-t5.trabalho_pdm.dlq_predicoes_stream`
GROUP BY motivo;

SELECT COUNT(*) AS janelas, SUM(escolas) AS escolas_nas_janelas
FROM `platinum-avenue-505512-t5.trabalho_pdm.gold_metricas_janela_stream`;

SELECT origem, COUNT(*) AS escolas
FROM `platinum-avenue-505512-t5.trabalho_pdm.gold_predicoes_ideb`
GROUP BY origem;

CALL `platinum-avenue-505512-t5.trabalho_pdm.sp_checagens_qualidade`();
