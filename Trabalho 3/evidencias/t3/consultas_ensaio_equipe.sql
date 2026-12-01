-- Guia: ../../docs/GUIA_EXECUCAO_EQUIPE.md
-- Somente leitura. Use GoogleSQL no dataset US. Execute como script completo;
-- cada SELECT gera uma aba de resultados. Substitua os dois valores abaixo.
-- Copie inicio de SELECT CURRENT_TIMESTAMP(), executado ANTES de disparar o 01.
-- rotulo_dataflow é o NOME ideb-predicao-... do job, não seu ID numérico.
DECLARE inicio TIMESTAMP DEFAULT NULL;
DECLARE rotulo_dataflow STRING DEFAULT '';
ASSERT inicio IS NOT NULL AS 'Preencha inicio com o timestamp UTC anotado antes do fluxo 01';
ASSERT inicio <= CURRENT_TIMESTAMP() AS 'inicio não pode estar no futuro';
ASSERT STARTS_WITH(rotulo_dataflow, 'ideb-predicao-') AS 'Preencha o nome do Dataflow deste ensaio';

-- A. Movimento após o início: etapas têm granularidades distintas.
-- 50 escolas selecionadas não significam 50 mensagens, versões ou predições.
SELECT 'bronze crua' AS etapa, COUNT(*) AS registros
FROM `platinum-avenue-505512-t5.trabalho_pdm.bronze_stream_eventos`
WHERE publish_time >= inicio
UNION ALL
SELECT 'limpeza aceita', COUNTIF(status = 'aceito')
FROM `platinum-avenue-505512-t5.trabalho_pdm.auditoria_limpeza_stream`
WHERE processado_em >= inicio
UNION ALL
SELECT 'escolas prontas publicadas', COUNT(*)
FROM `platinum-avenue-505512-t5.trabalho_pdm.bronze_eventos_escolas_prontas`
WHERE publish_time >= inicio
UNION ALL
SELECT 'predições da revisão atual', COUNT(DISTINCT evento_id)
FROM `platinum-avenue-505512-t5.trabalho_pdm.silver_predicoes_stream`
WHERE processado_em >= inicio AND rotulo_execucao = rotulo_dataflow;

-- B. Liga o evento cru no Pub/Sub à predição feita por este Dataflow.
WITH eventos AS (
  SELECT JSON_VALUE(data, '$.evento_id') AS evento_id, MAX(publish_time) AS publicado
  FROM `platinum-avenue-505512-t5.trabalho_pdm.bronze_eventos_escolas_prontas`
  WHERE publish_time >= inicio
  GROUP BY evento_id
), predicoes AS (
  SELECT * FROM `platinum-avenue-505512-t5.trabalho_pdm.silver_predicoes_stream`
  WHERE processado_em >= inicio AND rotulo_execucao = rotulo_dataflow
  QUALIFY ROW_NUMBER() OVER (PARTITION BY evento_id ORDER BY processado_em DESC) = 1
)
SELECT p.evento_id, p.id_escola, p.versao_gold, e.publicado, p.processado_em,
       p.ideb_previsto, p.modelo_versao, p.latencia_chamada_ms, p.tamanho_lote,
       p.rotulo_execucao
FROM predicoes p JOIN eventos e USING (evento_id)
ORDER BY p.processado_em DESC LIMIT 20;

-- C. Cobertura das versões ATUAIS da gold; não basta um JOIN que omita faltantes.
WITH predicoes AS (
  SELECT DISTINCT id_escola, ano, versao_gold
  FROM `platinum-avenue-505512-t5.trabalho_pdm.vw_predicoes_dedup`
)
SELECT COUNT(*) AS versoes_atuais,
       COUNTIF(p.id_escola IS NOT NULL) AS com_predicao,
       COUNTIF(p.id_escola IS NULL) AS sem_predicao
FROM `platinum-avenue-505512-t5.trabalho_pdm.gold_ideb_features_stream` g
LEFT JOIN predicoes p ON p.id_escola = g.id_escola AND p.ano = g.ano AND p.versao_gold = g.versao;

-- D. Métricas do ensaio atual; percentis são por linha/escola, não por chamada única.
SELECT COUNT(*) AS linhas, COUNT(DISTINCT evento_id) AS eventos,
       MIN(processado_em) AS primeira, MAX(processado_em) AS ultima,
       MAX(tamanho_lote) AS maior_lote,
       APPROX_QUANTILES(latencia_chamada_ms, 100)[OFFSET(50)] AS ms_http_p50,
       APPROX_QUANTILES(latencia_chamada_ms, 100)[OFFSET(95)] AS ms_http_p95,
       APPROX_QUANTILES(TIMESTAMP_DIFF(processado_em, gold_atualizado_em, MILLISECOND), 100)[OFFSET(50)] AS ms_gold_ate_predicao_p50
FROM `platinum-avenue-505512-t5.trabalho_pdm.silver_predicoes_stream`
WHERE processado_em >= inicio AND rotulo_execucao = rotulo_dataflow;

-- E. Depois do 02: duas origens na gold e consistência com a última silver.
SELECT origem, ano, COUNT(*) AS escolas, MAX(atualizado_em) AS ultima_atualizacao
FROM `platinum-avenue-505512-t5.trabalho_pdm.gold_predicoes_ideb`
GROUP BY origem, ano ORDER BY origem, ano;

WITH ultima AS (
 SELECT * FROM `platinum-avenue-505512-t5.trabalho_pdm.vw_predicoes_dedup`
 QUALIFY ROW_NUMBER() OVER (PARTITION BY id_escola, ano ORDER BY versao_gold DESC, processado_em DESC) = 1
)
SELECT COUNT(*) AS escolas_na_silver,
       COUNTIF(g.id_escola IS NULL) AS ausentes_na_gold,
       COUNTIF(g.id_escola IS NOT NULL AND (
         g.origem != 'streaming_api' OR g.versao_gold IS NULL OR g.versao_gold != s.versao_gold
         OR g.ideb_previsto IS NULL OR ABS(g.ideb_previsto - s.ideb_previsto) > 0.001
       )) AS divergentes_na_gold
FROM ultima s LEFT JOIN `platinum-avenue-505512-t5.trabalho_pdm.gold_predicoes_ideb` g
ON g.id_escola = s.id_escola AND g.ano = s.ano;

-- F. Auditoria recente: conferir o ID da execução que vocês acabaram de disparar.
SELECT registrado_em, workflow, execucao_n8n, etapa, status, detalhe
FROM `platinum-avenue-505512-t5.trabalho_pdm.ops_execucoes`
WHERE registrado_em >= inicio ORDER BY registrado_em DESC;

SELECT verificado_em, execucao_n8n, componente, status, detalhe
FROM `platinum-avenue-505512-t5.trabalho_pdm.ops_saude_servicos`
WHERE verificado_em >= inicio
QUALIFY ROW_NUMBER() OVER (PARTITION BY componente ORDER BY verificado_em DESC) = 1
ORDER BY componente;

-- G. A tabela histórica de DLQ não é a fila pendente. Não somar as duas.
SELECT motivo, COUNT(*) AS pendentes
FROM `platinum-avenue-505512-t5.trabalho_pdm.vw_dlq_pendente`
GROUP BY motivo;
