-- Arquivo gerado por sql/gerar_procedimento_lote.py a partir de lote/. Não edite à mão.
-- Pipeline em lote do Trabalho 1 (silver -> gold) como procedimento, disparado pelo workflow 05 do n8n.
--   bq query --use_legacy_sql=false < sql/10_procedimento_lote.sql
--   CALL `platinum-avenue-505512-t5.trabalho_pdm.sp_lote_silver_gold`();

CREATE OR REPLACE PROCEDURE `platinum-avenue-505512-t5.trabalho_pdm.sp_lote_silver_gold`()
BEGIN
  -- ===== lote/02_silver/silver_ideb_escola.sql =====
  -- Silver: dado limpo, tipado, deduplicado — fiel à fonte, sem decisões de
  -- integração (essas ficam pra Gold).
  --
  -- Decisões:
  -- - Filtro de etapa: ensino = "fundamental", anos_escolares = "finais (6-9)".
  --   A tabela bronze tem granularidade escola+ano+ETAPA; sem esse filtro,
  --   uma mesma escola apareceria várias vezes por ano (uma linha por etapa
  --   oferecida), duplicando no join da Gold.
  -- - ideb IS NOT NULL: ~38% das linhas têm IDEB nulo — o INEP suprime o
  --   cálculo em turmas com poucos participantes na prova (cohort mínimo).
  --   Isso tende a concentrar a supressão em escolas pequenas/rurais —
  --   possível viés de seleção, documentar como limitação.
  -- - Colunas descartadas (taxa_aprovacao, indicador_rendimento, notas SAEB,
  --   projecao): são componentes matemáticos do próprio IDEB
  --   (IDEB ≈ indicador_rendimento × nota_saeb_media_padronizada). Usá-las
  --   como feature seria o modelo "decorar a fórmula" em vez de aprender
  --   relação causal com características da escola (vazamento de dado).
  -- - Dedup por id_escola + ano via QUALIFY ROW_NUMBER().

  CREATE OR REPLACE TABLE `platinum-avenue-505512-t5.trabalho_pdm.silver_ideb_escola` AS

  SELECT
    id_escola,
    ano,
    ideb
  FROM `platinum-avenue-505512-t5.trabalho_pdm.bronze_ideb_escola`

  WHERE ensino = "fundamental"
    AND anos_escolares = "finais (6-9)"
    AND ideb IS NOT NULL

  QUALIFY ROW_NUMBER() OVER (PARTITION BY id_escola, ano ORDER BY ideb DESC) = 1;

  -- ===== lote/02_silver/silver_censo_escola.sql =====
  -- Silver: dado limpo, tipado, deduplicado.
  --
  -- 455 colunas na origem, ~62 mantidas — selecionadas por bloco temático
  -- (infraestrutura, espaços pedagógicos, tecnologia, corpo técnico, etc.),
  -- não coluna por coluna. Blocos descartados por inteiro: vínculos
  -- administrativos/CNPJ (burocrático, sem relação com desempenho
  -- pedagógico), locais de funcionamento atípicos, dormitórios/piscina/
  -- salas de nicho, organização curricular detalhada, reserva de vaga,
  -- órgãos colegiados — baixo valor preditivo esperado ou granularidade
  -- excessiva pro recorte (anos finais).
  --
  -- Tratamento de nulo — diferente do IDEB/INSE: aqui usamos COALESCE(0)
  -- em vez de descartar a linha. No censo escolar (pesquisa declaratória),
  -- ausência de valor tipicamente significa "a escola não possui aquele
  -- item", não "dado desconhecido". Descartar a linha inteira perderia a
  -- escola por causa de 1 entre ~60 campos.
  --
  -- Dedup por id_escola + ano via QUALIFY ROW_NUMBER().

  CREATE OR REPLACE TABLE `platinum-avenue-505512-t5.trabalho_pdm.silver_censo_escola` AS
  SELECT
    id_escola,
    ano,
    sigla_uf,
    id_municipio,
    rede,
    tipo_localizacao,
    tipo_localizacao_diferenciada,

    -- infraestrutura predial
    COALESCE(local_funcionamento_predio_escolar, 0) AS local_funcionamento_predio_escolar,
    COALESCE(predio_compartilhado, 0) AS predio_compartilhado,
    COALESCE(agua_potavel, 0) AS agua_potavel,
    COALESCE(energia_rede_publica, 0) AS energia_rede_publica,
    COALESCE(esgoto_rede_publica, 0) AS esgoto_rede_publica,
    COALESCE(lixo_servico_coleta, 0) AS lixo_servico_coleta,

    -- espaços pedagógicos
    COALESCE(biblioteca, 0) AS biblioteca,
    COALESCE(laboratorio_ciencias, 0) AS laboratorio_ciencias,
    COALESCE(laboratorio_informatica, 0) AS laboratorio_informatica,
    COALESCE(quadra_esportes, 0) AS quadra_esportes,
    COALESCE(patio_coberto, 0) AS patio_coberto,
    COALESCE(refeitorio, 0) AS refeitorio,
    COALESCE(cozinha, 0) AS cozinha,
    COALESCE(sala_multiuso, 0) AS sala_multiuso,
    COALESCE(banheiro, 0) AS banheiro,
    COALESCE(banheiro_pne, 0) AS banheiro_pne,
    COALESCE(area_verde, 0) AS area_verde,
    COALESCE(auditorio, 0) AS auditorio,
    COALESCE(sala_atendimento_especial, 0) AS sala_atendimento_especial,
    COALESCE(dependencia_pne, 0) AS dependencia_pne,
    COALESCE(acessibilidade_inexistente, 0) AS acessibilidade_inexistente,

    -- capacidade física
    COALESCE(quantidade_sala_existente, 0) AS quantidade_sala_existente,
    COALESCE(quantidade_sala_utilizada_climatizada, 0) AS quantidade_sala_utilizada_climatizada,

    -- tecnologia
    COALESCE(equipamento_computador, 0) AS equipamento_computador,
    COALESCE(equipamento_lousa_digital, 0) AS equipamento_lousa_digital,
    COALESCE(equipamento_multimidia, 0) AS equipamento_multimidia,
    COALESCE(quantidade_computador_aluno, 0) AS quantidade_computador_aluno,
    COALESCE(quantidade_computador, 0) AS quantidade_computador,
    COALESCE(internet, 0) AS internet,
    COALESCE(internet_alunos, 0) AS internet_alunos,
    COALESCE(banda_larga, 0) AS banda_larga,

    -- corpo técnico/apoio
    COALESCE(quantidade_funcionario, 0) AS quantidade_funcionario,
    COALESCE(profissional_coordenador, 0) AS profissional_coordenador,
    COALESCE(profissional_psicologo, 0) AS profissional_psicologo,
    COALESCE(profissional_assistente_social, 0) AS profissional_assistente_social,
    COALESCE(profissional_bibliotecario, 0) AS profissional_bibliotecario,
    COALESCE(alimentacao, 0) AS alimentacao,

    -- seleção e turno
    COALESCE(exame_selecao, 0) AS exame_selecao,
    COALESCE(diurno, 0) AS diurno,
    COALESCE(noturno, 0) AS noturno,

    -- outras etapas atendidas (contexto)
    COALESCE(etapa_ensino_fundamental_anos_iniciais, 0) AS etapa_ensino_fundamental_anos_iniciais,
    COALESCE(etapa_ensino_medio, 0) AS etapa_ensino_medio,
    COALESCE(etapa_ensino_eja, 0) AS etapa_ensino_eja,
    COALESCE(etapa_ensino_especial, 0) AS etapa_ensino_especial,

    -- matrícula (tamanho e composição, etapa anos finais)
    COALESCE(quantidade_matricula_fundamental_anos_finais, 0) AS qtd_matricula_anos_finais,
    COALESCE(quantidade_matricula_fundamental, 0) AS qtd_matricula_fundamental,
    COALESCE(quantidade_matricula_feminino, 0) AS qtd_matricula_feminino,
    COALESCE(quantidade_matricula_masculino, 0) AS qtd_matricula_masculino,
    COALESCE(quantidade_matricula_branca, 0) AS qtd_matricula_branca,
    COALESCE(quantidade_matricula_preta, 0) AS qtd_matricula_preta,
    COALESCE(quantidade_matricula_parda, 0) AS qtd_matricula_parda,
    COALESCE(quantidade_matricula_indigena, 0) AS qtd_matricula_indigena,
    COALESCE(quantidade_matricula_zona_residencia_rural, 0) AS qtd_matricula_zona_rural,
    COALESCE(quantidade_matricula_utiliza_transporte_publico, 0) AS qtd_matricula_transporte_publico,

    -- docentes e turmas (contexto — a versão agregada de docentes vem de
    -- outra fonte, ver silver_censo_docente_agregado.sql)
    COALESCE(quantidade_docente_fundamental_anos_finais, 0) AS qtd_docente_anos_finais,
    COALESCE(quantidade_docente_educacao_basica, 0) AS qtd_docente_educacao_basica,
    COALESCE(quantidade_turma_fundamental_anos_finais, 0) AS qtd_turma_anos_finais

  FROM `basedosdados.br_inep_censo_escolar.escola`
  WHERE id_escola IS NOT NULL
  QUALIFY ROW_NUMBER() OVER (PARTITION BY id_escola, ano ORDER BY id_escola) = 1;

  -- ===== lote/02_silver/silver_indicadores_escola.sql =====
  -- Silver: dado limpo, tipado, deduplicado.
  --
  -- Fonte complementar do INEP com indicadores já calculados a nível de
  -- escola: ATU (adequação da formação docente), HAD (média de horas-aula
  -- diárias), AFD (esforço docente), IRD (regularidade docente), IED
  -- (esforço docente por nível de complexidade) e ICG (complexidade de
  -- gestão da escola).
  --
  -- Por que entra: indicadores prontos e validados pelo próprio INEP,
  -- complementares às características brutas do censo.
  --
  -- Dedup por id_escola + ano via QUALIFY ROW_NUMBER().

  CREATE OR REPLACE TABLE `platinum-avenue-505512-t5.trabalho_pdm.silver_indicadores_escola` AS
  SELECT
    id_escola,
    ano,
    atu_ef_anos_finais,
    had_ef_anos_finais,
    afd_ef_anos_finais_grupo_1,
    ird_media_regularidade_docente,
    ied_ef_anos_finais_nivel_1,
    ied_ef_anos_finais_nivel_2,
    ied_ef_anos_finais_nivel_3,
    ied_ef_anos_finais_nivel_4,
    ied_ef_anos_finais_nivel_5,
    ied_ef_anos_finais_nivel_6,
    icg_nivel_complexidade_gestao_escola
  FROM `basedosdados.br_inep_indicadores_educacionais.escola`
  WHERE id_escola IS NOT NULL
  QUALIFY ROW_NUMBER() OVER (PARTITION BY id_escola, ano ORDER BY id_escola) = 1;

  -- ===== lote/02_silver/silver_inse_escola.sql =====
  -- Silver: dado limpo, tipado, deduplicado.
  --
  -- Histórico da decisão (relevante pra apresentação — mostra iteração real,
  -- não decisão de primeira tentativa):
  -- 1ª versão testada: manteve os percentuais por nível (percentual_nivel_1
  --    a 8), motivada por teste de correlação com a média `inse`
  --    (correlação moderada, ~-0.62 a +0.50 — não ±1.0 — indicando que os
  --    percentuais carregam informação de heterogeneidade que a média
  --    sozinha não captura).
  -- Verificação feita em seguida: contagem de não-nulos por nível mostrou
  --    que anos mais antigos (ex: 2013) têm os percentuais nulos mesmo com
  --    `inse` preenchido.
  -- Decisão final (esta versão): descartar os percentuais e manter só
  --    `inse`, pra não perder cobertura temporal por causa de colunas com
  --    alta taxa de nulo em anos antigos. Trade-off: simplicidade e
  --    cobertura de anos vs. granularidade de distribuição socioeconômica.
  --
  -- Cobertura de anos: INSE só existe em 2013, 2015, 2019, 2021, 2023
  -- (falta 2017, que existe no IDEB) — tratado na integração (Gold), não aqui.
  --
  -- Dedup por id_escola + ano, desempate por maior `quantidade_alunos_inse`
  -- (mais alunos considerados no cálculo = medida mais confiável).

  CREATE OR REPLACE TABLE `platinum-avenue-505512-t5.trabalho_pdm.silver_inse_escola` AS
  SELECT
    id_escola,
    ano,
    inse
  FROM `platinum-avenue-505512-t5.trabalho_pdm.bronze_inse_escola`
  WHERE inse IS NOT NULL
  QUALIFY ROW_NUMBER() OVER (PARTITION BY id_escola, ano ORDER BY quantidade_alunos_inse DESC) = 1;

  -- ===== lote/02_silver/silver_censo_docente_agregado.sql =====
  -- Silver: agregação do corpo docente por escola/ano.
  --
  -- Grão de origem: docente x turma x etapa (não escola). Um mesmo docente
  -- aparece em várias linhas quando leciona em várias turmas, por isso toda
  -- contagem usa COUNT(DISTINCT id_docente): evita viesar o perfil a favor
  -- de quem dá aula em mais turmas.
  --
  -- Recorte: só turmas do Fundamental Anos Finais (etapas 19, 20, 21 e 41 =
  -- 6º, 7º, 8º e 9º ano do EF de 9 anos), coerente com o recorte do IDEB.
  -- Códigos do censo: escolaridade '4' = ensino superior; tipo_contratacao
  -- '1' = efetivo (concursado); tipo_docente 1 = docente titular
  -- (exclui auxiliares, tradutores e tutores).
  --
  -- Procedência: o SQL original desta tabela não ficou no histórico de jobs
  -- do grupo. Esta versão foi reconstruída no Trabalho 2: nomes, tipos e
  -- ordem das colunas são os da tabela em produção (semente/ddl_tabelas.csv,
  -- conferido em testes/teste_ponta_a_ponta.py) e as expressões foram
  -- conferidas contra as estatísticas reais da tabela. É a mesma lógica da
  -- view de streaming vw_silver_stream_censo_docente_agregado (sql/02_views.sql).

  CREATE OR REPLACE TABLE `platinum-avenue-505512-t5.trabalho_pdm.silver_censo_docente_agregado` AS
  SELECT
    id_escola,
    ano,
    COUNT(DISTINCT id_docente) AS qtd_docente_anos_finais,
    ROUND(AVG(idade), 1) AS idade_media_docente,
    COUNT(DISTINCT IF(escolaridade = '4', id_docente, NULL)) AS qtd_docente_escolaridade_superior,
    COUNT(DISTINCT IF(licenciatura_1 = 1, id_docente, NULL)) AS qtd_docente_licenciatura,
    COUNT(DISTINCT IF(especializacao = 1, id_docente, NULL)) AS qtd_docente_especializacao,
    COUNT(DISTINCT IF(mestrado = 1, id_docente, NULL)) AS qtd_docente_mestrado,
    COUNT(DISTINCT IF(doutorado = 1, id_docente, NULL)) AS qtd_docente_doutorado,
    COUNT(DISTINCT IF(tipo_contratacao = '1', id_docente, NULL)) AS qtd_docente_efetivo,
    COUNT(DISTINCT IF(tipo_docente = 1, id_docente, NULL)) AS qtd_docente_tipo_docente_regular,
    COUNT(DISTINCT IF(disciplina_matematica = 1, id_docente, NULL)) AS qtd_docente_disciplina_matematica,
    COUNT(DISTINCT IF(disciplina_lingua_portuguesa = 1, id_docente, NULL)) AS qtd_docente_disciplina_lingua_portuguesa
  FROM `platinum-avenue-505512-t5.trabalho_pdm.bronze_censo_docente`
  WHERE id_escola IS NOT NULL
    AND etapa_ensino IN ('19', '20', '21', '41')
  GROUP BY id_escola, ano;

  -- ===== lote/03_gold/gold_ideb_features.sql =====
  -- Gold: junção das 5 Silvers pela chave id_escola + ano, pronta pra
  -- treinar o modelo.
  --
  -- Estratégia de join: JOIN simples (= INNER JOIN) em todas as 5 tabelas.
  -- Isso é uma decisão real com uma consequência importante e mensurável:
  -- silver_ideb_escola sozinha tem 311.340 linhas, mas gold_ideb_features
  -- tem só 84.998 (~27% do total) — a interseção das 5 fontes. O maior
  -- fator dessa queda é a cobertura de INSE, que só existe em
  -- 2013/2015/2019/2021/2023 (contra ~10 biênios do IDEB); indicadores e
  -- docente agregado também não cobrem 100% das combinações escola/ano.
  --
  -- Trade-off assumido (implícito na escolha de INNER JOIN em tudo):
  -- dataset "completo" sem NULL em nenhuma feature, ao custo de cobertura
  -- temporal reduzida à interseção das fontes. Vale mencionar isso na
  -- apresentação como uma decisão consciente de troca entre volume de
  -- dado e qualidade/completude de feature — não um bug.

  CREATE OR REPLACE TABLE `platinum-avenue-505512-t5.trabalho_pdm.gold_ideb_features` AS
  SELECT
    ideb.id_escola,
    ideb.ano,
    ideb.ideb,

    -- características estruturais da escola
    censo.* EXCEPT(id_escola, ano, qtd_docente_anos_finais),

    -- indicadores complementares (ATU, HAD, AFD, IRD, IED, ICG)
    ind.* EXCEPT(id_escola, ano),

    -- nível socioeconômico
    inse.* EXCEPT(id_escola, ano),

    -- corpo docente agregado
    doc.* EXCEPT(id_escola, ano)

  FROM `platinum-avenue-505512-t5.trabalho_pdm.silver_ideb_escola` AS ideb
  JOIN `platinum-avenue-505512-t5.trabalho_pdm.silver_censo_escola` AS censo
    USING (id_escola, ano)
  JOIN `platinum-avenue-505512-t5.trabalho_pdm.silver_indicadores_escola` AS ind
    USING (id_escola, ano)
  JOIN `platinum-avenue-505512-t5.trabalho_pdm.silver_inse_escola` AS inse
    USING (id_escola, ano)
  JOIN `platinum-avenue-505512-t5.trabalho_pdm.silver_censo_docente_agregado` AS doc
    USING (id_escola, ano);

  SELECT 'sp_lote_silver_gold' AS etapa, COUNT(*) AS linhas_gold, COUNT(DISTINCT ano) AS anos
  FROM `platinum-avenue-505512-t5.trabalho_pdm.gold_ideb_features`;
END;
