"""Contrato do evento "escola pronta" e montagem da instância enviada à API.

O evento é publicado pelo job gold-ideb (pipeline/construir_gold.py) no tópico ideb-escolas-prontas
sempre que uma escola entra na gold de streaming ou ganha uma versão nova. Formato:

    {
      "tipo": "escola_pronta",
      "evento_id": "35990001-2023-v1",
      "id_escola": "35990001", "ano": 2023, "versao_gold": 1,
      "gold_atualizado_em": "2026-12-04T13:02:11.123Z",
      "origem": "gold-ideb",
      "escola": { ...as 87 colunas da gold_ideb_features... }
    }

A API (api/app/esquema_api.py) recusa a requisição inteira com 422 se uma instância tiver campo a
mais ou a menos. Por isso o Dataflow confere o contrato antes de chamar a API e manda para a dead
letter o que não passa, em vez de derrubar o lote todo.

A lista FEATURES é cópia de api/app/features.py. O teste testes/teste_pipeline_local.py confere que
as duas continuam iguais.
"""
from __future__ import annotations

import math
import re
from typing import Any

FEATURES: list[tuple[str, str]] = [
    ('ano', 'INT64'),
    ('sigla_uf', 'STRING'),
    ('id_municipio', 'STRING'),
    ('rede', 'STRING'),
    ('tipo_localizacao', 'STRING'),
    ('tipo_localizacao_diferenciada', 'STRING'),
    ('local_funcionamento_predio_escolar', 'INT64'),
    ('predio_compartilhado', 'INT64'),
    ('agua_potavel', 'INT64'),
    ('energia_rede_publica', 'INT64'),
    ('esgoto_rede_publica', 'INT64'),
    ('lixo_servico_coleta', 'INT64'),
    ('biblioteca', 'INT64'),
    ('laboratorio_ciencias', 'INT64'),
    ('laboratorio_informatica', 'INT64'),
    ('quadra_esportes', 'INT64'),
    ('patio_coberto', 'INT64'),
    ('refeitorio', 'INT64'),
    ('cozinha', 'INT64'),
    ('sala_multiuso', 'INT64'),
    ('banheiro', 'INT64'),
    ('banheiro_pne', 'INT64'),
    ('area_verde', 'INT64'),
    ('auditorio', 'INT64'),
    ('sala_atendimento_especial', 'INT64'),
    ('dependencia_pne', 'INT64'),
    ('acessibilidade_inexistente', 'INT64'),
    ('quantidade_sala_existente', 'INT64'),
    ('quantidade_sala_utilizada_climatizada', 'INT64'),
    ('equipamento_computador', 'INT64'),
    ('equipamento_lousa_digital', 'INT64'),
    ('equipamento_multimidia', 'INT64'),
    ('quantidade_computador_aluno', 'INT64'),
    ('quantidade_computador', 'INT64'),
    ('internet', 'INT64'),
    ('internet_alunos', 'INT64'),
    ('banda_larga', 'INT64'),
    ('quantidade_funcionario', 'INT64'),
    ('profissional_coordenador', 'INT64'),
    ('profissional_psicologo', 'INT64'),
    ('profissional_assistente_social', 'INT64'),
    ('profissional_bibliotecario', 'INT64'),
    ('alimentacao', 'INT64'),
    ('exame_selecao', 'INT64'),
    ('diurno', 'INT64'),
    ('noturno', 'INT64'),
    ('etapa_ensino_fundamental_anos_iniciais', 'INT64'),
    ('etapa_ensino_medio', 'INT64'),
    ('etapa_ensino_eja', 'INT64'),
    ('etapa_ensino_especial', 'INT64'),
    ('qtd_matricula_anos_finais', 'INT64'),
    ('qtd_matricula_fundamental', 'INT64'),
    ('qtd_matricula_feminino', 'INT64'),
    ('qtd_matricula_masculino', 'INT64'),
    ('qtd_matricula_branca', 'INT64'),
    ('qtd_matricula_preta', 'INT64'),
    ('qtd_matricula_parda', 'INT64'),
    ('qtd_matricula_indigena', 'INT64'),
    ('qtd_matricula_zona_rural', 'INT64'),
    ('qtd_matricula_transporte_publico', 'INT64'),
    ('qtd_docente_educacao_basica', 'INT64'),
    ('qtd_turma_anos_finais', 'INT64'),
    ('atu_ef_anos_finais', 'FLOAT64'),
    ('had_ef_anos_finais', 'FLOAT64'),
    ('afd_ef_anos_finais_grupo_1', 'FLOAT64'),
    ('ird_media_regularidade_docente', 'FLOAT64'),
    ('ied_ef_anos_finais_nivel_1', 'FLOAT64'),
    ('ied_ef_anos_finais_nivel_2', 'FLOAT64'),
    ('ied_ef_anos_finais_nivel_3', 'FLOAT64'),
    ('ied_ef_anos_finais_nivel_4', 'FLOAT64'),
    ('ied_ef_anos_finais_nivel_5', 'FLOAT64'),
    ('ied_ef_anos_finais_nivel_6', 'FLOAT64'),
    ('icg_nivel_complexidade_gestao_escola', 'STRING'),
    ('inse', 'FLOAT64'),
    ('qtd_docente_anos_finais', 'INT64'),
    ('idade_media_docente', 'FLOAT64'),
    ('qtd_docente_escolaridade_superior', 'INT64'),
    ('qtd_docente_licenciatura', 'INT64'),
    ('qtd_docente_especializacao', 'INT64'),
    ('qtd_docente_mestrado', 'INT64'),
    ('qtd_docente_doutorado', 'INT64'),
    ('qtd_docente_efetivo', 'INT64'),
    ('qtd_docente_tipo_docente_regular', 'INT64'),
    ('qtd_docente_disciplina_matematica', 'INT64'),
    ('qtd_docente_disciplina_lingua_portuguesa', 'INT64')
]
NOMES = [n for n, _ in FEATURES]
TIPOS = dict(FEATURES)
_ID = re.compile(r"^\d{8}$")


class EventoInvalido(ValueError):
    """Evento que não pode virar uma instância válida para a API."""


def _vazio(v: Any) -> bool:
    return v is None or (isinstance(v, float) and math.isnan(v)) or (isinstance(v, str) and v.strip() == "")


def _converter(nome: str, valor: Any) -> Any:
    tipo = TIPOS[nome]
    if _vazio(valor):
        return None  # a API aceita nulo: número vira média de treino, texto vira categoria ausente
    if tipo == "STRING":
        if isinstance(valor, float) and valor.is_integer() and nome != "tipo_localizacao_diferenciada":
            return str(int(valor))
        return str(valor)
    if tipo == "INT64":
        if isinstance(valor, bool):
            return int(valor)
        f = float(valor)
        if not f.is_integer():
            raise EventoInvalido(f"{nome}: esperado inteiro, veio {valor!r}")
        return int(f)
    f = float(valor)
    if math.isnan(f) or math.isinf(f):
        return None
    return f


def montar_instancia(escola: dict) -> dict:
    """Devolve a instância no formato do POST /predicao (id_escola, ideb e as 85 features)."""
    if not isinstance(escola, dict):
        raise EventoInvalido("campo 'escola' ausente ou não é um objeto")
    faltando = [n for n in NOMES if n not in escola]
    if faltando:
        raise EventoInvalido(f"{len(faltando)} feature(s) ausente(s): {', '.join(faltando[:5])}")
    id_escola = str(escola.get("id_escola") or "")
    if not _ID.match(id_escola):
        raise EventoInvalido(f"id_escola inválido: {id_escola!r}")
    inst = {"id_escola": id_escola}
    try:
        inst["ideb"] = None if _vazio(escola.get("ideb")) else float(escola["ideb"])
        for n in NOMES:
            inst[n] = _converter(n, escola[n])
    except (TypeError, ValueError) as exc:
        raise EventoInvalido(str(exc)) from exc
    if inst["ano"] is None or not 2000 <= inst["ano"] <= 2100:
        raise EventoInvalido(f"ano fora da faixa: {inst['ano']!r}")
    return inst


def validar_evento(evento: Any) -> dict:
    """Confere o envelope do evento e devolve a instância pronta para a API."""
    if not isinstance(evento, dict):
        raise EventoInvalido("mensagem não é um objeto JSON")
    if evento.get("tipo") != "escola_pronta":
        raise EventoInvalido(f"tipo de evento inesperado: {evento.get('tipo')!r}")
    return montar_instancia(evento.get("escola"))
