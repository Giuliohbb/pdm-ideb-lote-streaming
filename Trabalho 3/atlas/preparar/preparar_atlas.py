"""Prepara os dados do Atlas do IDEB previsto (Cloud Run Job atlas-preparar).

Lê o modelo e a gold, calcula para cada escola o IDEB previsto, a contribuição de cada grupo de
características e as ações candidatas do plano de melhoria, e grava dois arquivos:

  atlas.json           o que o mapa precisa para abrir (uma linha compacta por escola, malha das UFs,
                       catálogo de ações, grupos de pares e métricas do modelo)
  atlas_detalhes.json  por escola: contribuições e ações candidatas (servido sob demanda pela API do Atlas
                       em /api/escolas/{id}, para o mapa abrir rápido mesmo com ~30 mil escolas)

Fontes:
  bigquery  produção. Pesos e estatísticas do modelo (ML.WEIGHTS e ML.FEATURE_INFO), gold histórica do ano,
            predição em lote (gold_predicoes_ideb, gravada por sp_predicoes_lote), meta do INEP (bronze do
            IDEB) e coordenadas do Catálogo de Escolas quando existirem.
  local     desenvolvimento e testes. Os mesmos dados exportados em semente/ (3.106 escolas de 2019).

Exemplos:
  python -m preparar.preparar_atlas --fonte local --semente ../semente --saida /tmp/atlas
  python -m preparar.preparar_atlas --fonte bigquery --projeto P --dataset trabalho_pdm --ano 2019 \
      --saida gs://P-pdm-trabalho3/atlas
"""
from __future__ import annotations

import argparse
import glob
import gzip
import hashlib
import json
import logging
import math
import os
import sys
from datetime import datetime, timezone
from pathlib import Path

import numpy as np
import pandas as pd

log = logging.getLogger("atlas-preparar")
REF = Path(__file__).resolve().parent.parent / "dados_referencia"

REG = {"N": "RO AC AM RR PA AP TO", "NE": "MA PI CE RN PB PE AL SE BA", "SE": "MG ES RJ SP", "S": "PR SC RS",
       "CO": "MS MT GO DF"}
UF2REG = {u: r for r, s in REG.items() for u in s.split()}
REDE = {1: "federal", 2: "estadual", 3: "municipal"}
LOC = {1: "urbana", 2: "rural"}
INSEQ = ["INSE baixo", "INSE médio", "INSE alto"]
REGN = {"N": "Norte", "NE": "Nordeste", "SE": "Sudeste", "S": "Sul", "CO": "Centro-Oeste"}
MIN_PARES = 25
GANHO_MINIMO = 0.005

# Catálogo de ações do plano de melhoria: id, rótulo, custo relativo (1 a 4), grupo, depende do município.
# Custos são provisórios até a integração com SimCAQ/FNDE (ver docs/PLANO_TRABALHO3.md).
ACOES = [
    ("energia", "Ligar a escola à rede pública de energia", 3, "Infraestrutura urbana", True),
    ("multimidia", "Equipar salas com projetor ou TV multimídia", 1, "Equipamentos", False),
    ("internet", "Conectar a escola à internet banda larga", 2, "Conectividade", False),
    ("bandalarga", "Migrar a conexão para banda larga", 1, "Conectividade", False),
    ("computador", "Adquirir computadores para a escola", 1, "Equipamentos", False),
    ("lixo", "Incluir a escola na coleta pública de lixo", 1, "Infraestrutura urbana", True),
    ("esgoto", "Ligar a escola à rede pública de esgoto", 4, "Infraestrutura urbana", True),
    ("quadra", "Construir quadra de esportes", 4, "Espaços", False),
    ("areaverde", "Criar área verde", 2, "Espaços", False),
    ("labinfo", "Montar laboratório de informática", 3, "Equipamentos", False),
    ("patio", "Cobrir o pátio", 3, "Espaços", False),
    ("aee", "Criar sala de atendimento educacional especializado", 2, "Inclusão", False),
    ("acessib", "Adaptar banheiro e dependências para PNE", 2, "Inclusão", False),
    ("refeitorio", "Construir refeitório", 3, "Espaços", False),
    ("labcien", "Montar laboratório de ciências", 3, "Equipamentos", False),
    ("afd", "Ampliar docentes com formação adequada à disciplina", 3, "Corpo docente", False),
    ("ird", "Aumentar a permanência do corpo docente", 2, "Corpo docente", False),
    ("had", "Ampliar a jornada diária dos anos finais", 4, "Jornada", False),
    ("mestrado", "Apoiar docentes em mestrado profissional", 2, "Corpo docente", False),
    ("especializ", "Apoiar docentes em especialização", 1, "Corpo docente", False),
    ("ied6", "Reduzir a sobrecarga docente (esforço nível 6)", 2, "Corpo docente", False),
]
AIDX = {a[0]: i for i, a in enumerate(ACOES)}
BINARIAS = {"energia": "energia_rede_publica", "multimidia": "equipamento_multimidia",
            "computador": "equipamento_computador", "lixo": "lixo_servico_coleta", "esgoto": "esgoto_rede_publica",
            "quadra": "quadra_esportes", "areaverde": "area_verde", "patio": "patio_coberto",
            "aee": "sala_atendimento_especial", "refeitorio": "refeitorio", "labcien": "laboratorio_ciencias"}
CONTINUAS_P75 = {"afd": "afd_ef_anos_finais_grupo_1", "ird": "ird_media_regularidade_docente",
                 "had": "had_ef_anos_finais", "mestrado": "qtd_docente_mestrado",
                 "especializ": "qtd_docente_especializacao"}
ITENS_INFRA = ["energia_rede_publica", "equipamento_multimidia", "internet", "banda_larga", "equipamento_computador",
               "laboratorio_informatica", "quadra_esportes", "patio_coberto", "biblioteca", "refeitorio",
               "banheiro_pne", "esgoto_rede_publica", "lixo_servico_coleta", "area_verde", "laboratorio_ciencias",
               "sala_atendimento_especial"]


# ====================================================================== leitura
def _pesos_categoria(v):
    """ML.WEIGHTS devolve category_weights como lista de structs; o CSV exportado traz um JSON."""
    if v is None or (isinstance(v, float) and math.isnan(v)):
        return []
    if isinstance(v, str):
        return json.loads(v).get("category_weights", [])
    return list(v)


def tercil(serie: pd.Series) -> np.ndarray:
    """0, 1 ou 2 pelo posto da escola, com limites fechados à direita.

    Feito à mão em vez de pd.qcut porque o qcut mudou o tratamento do valor exatamente no limite entre
    o pandas 2 e o 3, o que trocava escolas de faixa conforme a versão instalada.
    """
    posto = serie.rank(method="first").to_numpy(dtype=float)
    lim = np.quantile(posto, [1 / 3, 2 / 3])
    return np.where(posto <= lim[0], 0, np.where(posto <= lim[1], 1, 2))


def ler_local(semente: Path, ano: int):
    pesos = pd.read_csv(glob.glob(str(semente / "*pesos_modelo.csv"))[0])
    info = pd.read_csv(glob.glob(str(semente / "*features_modelo.csv"))[0])
    gold = pd.read_csv(glob.glob(str(semente / f"*semente_gold_{ano}.csv"))[0], low_memory=False)
    bronze = pd.read_csv(glob.glob(str(semente / f"*bronze_ideb_{ano}.csv"))[0])
    meta = (bronze[bronze["anos_escolares"].str.startswith("finais")][["id_escola", "projecao"]]
            .drop_duplicates("id_escola").rename(columns={"projecao": "meta"}))
    gold = gold.merge(meta, on="id_escola", how="left")
    gold["pred_bq"] = np.nan
    gold["lat_ref"] = np.nan
    gold["lon_ref"] = np.nan
    gold["nome_escola"] = None
    return pesos, info, gold, "semente local"


def ler_bigquery(projeto: str, dataset: str, modelo: str, ano: int):
    from google.cloud import bigquery

    cli = bigquery.Client(project=projeto)
    ds = f"`{projeto}.{dataset}"
    cfg = bigquery.QueryJobConfig(query_parameters=[bigquery.ScalarQueryParameter("ano", "INT64", ano)])
    pesos = cli.query(f"SELECT processed_input, weight, category_weights FROM ML.WEIGHTS(MODEL {ds}.{modelo}`)").to_dataframe()
    info = cli.query(f"SELECT * FROM ML.FEATURE_INFO(MODEL {ds}.{modelo}`)").to_dataframe()
    sql = f"""
      WITH meta AS (
        SELECT CAST(id_escola AS STRING) AS id_escola, ANY_VALUE(projecao) AS meta
        FROM {ds}.bronze_ideb_escola`
        WHERE ano = @ano AND STARTS_WITH(LOWER(anos_escolares), 'finais')
        GROUP BY 1
      )
      SELECT f.*, meta.meta, p.ideb_previsto AS pred_bq,
             c.latitude AS lat_ref, c.longitude AS lon_ref, c.nome_escola
      FROM {ds}.gold_ideb_features` AS f
      LEFT JOIN meta USING (id_escola)
      LEFT JOIN {ds}.gold_predicoes_ideb` AS p ON p.id_escola = f.id_escola AND p.ano = f.ano AND p.origem = 'lote_bqml'
      LEFT JOIN {ds}.ref_catalogo_escolas` AS c ON c.id_escola = f.id_escola
      WHERE f.ano = @ano"""
    gold = cli.query(sql, job_config=cfg).to_dataframe()
    log.info("BigQuery: %d pesos, %d features, %d escolas de %d", len(pesos), len(info), len(gold), ano)
    return pesos, info, gold, f"BigQuery {projeto}.{dataset} (gold_ideb_features {ano}, {modelo})"


# ====================================================================== cálculo
def preparar(pesos: pd.DataFrame, info: pd.DataFrame, G: pd.DataFrame, fonte: str, ano: int):
    G = G.copy()
    for c in ("id_escola", "id_municipio", "rede", "tipo_localizacao"):
        G[c] = pd.to_numeric(G[c], errors="coerce").astype("Int64")
    G = G.dropna(subset=["id_escola", "id_municipio", "ideb"]).reset_index(drop=True)
    info = info.set_index("input")

    # modelo linear: intercepto, pesos numéricos e pesos por categoria
    num, cat, b0 = {}, {}, 0.0
    for _, r in pesos.iterrows():
        k, cw = r["processed_input"], _pesos_categoria(r["category_weights"])
        if k == "__INTERCEPT__":
            b0 = float(r["weight"])
        elif cw:
            cat[k] = {str(c["category"]): float(c["weight"]) for c in cw}
        else:
            num[k] = float(r["weight"])
    media = {k: float(info.loc[k, "mean"]) if k in info.index and not pd.isna(info.loc[k, "mean"]) else 0.0 for k in num}
    maximo = {k: float(info.loc[k, "max"]) if k in info.index and not pd.isna(info.loc[k, "max"]) else None for k in num}

    def chave_cat(k, v):
        s = str(v)
        for c in (s, s[:-2] if s.endswith(".0") else s, s + ".0"):
            if c in cat[k]:
                return c
        return None

    termos = {k: w * pd.to_numeric(G[k], errors="coerce").fillna(media[k]).values for k, w in num.items()}
    for k in cat:
        termos[k] = np.array([cat[k].get(chave_cat(k, v), 0.0) for v in G[k]])
    G["pred"] = b0 + sum(termos.values())

    # a predição em lote do BigQuery ML tem que bater com a conta feita com os pesos exportados
    tem_bq = G["pred_bq"].notna()
    divergencia = float((G.loc[tem_bq, "pred"] - G.loc[tem_bq, "pred_bq"]).abs().max()) if tem_bq.any() else None
    if divergencia is not None:
        log.info("diferença máxima entre pesos e ML.PREDICT: %.2e em %d escolas", divergencia, int(tem_bq.sum()))
        if divergencia > 1e-3:
            raise SystemExit(f"predição calculada diverge do ML.PREDICT em {divergencia:.4f}: modelo trocado?")

    err = G["ideb"] - G["pred"]
    mae, vies = float(err.abs().mean()), float(err.mean())
    r2 = float(1 - (err ** 2).sum() / ((G["ideb"] - G["ideb"].mean()) ** 2).sum())
    log.info("escolas %d  MAE %.3f  R2 %.3f  viés %+.3f", len(G), mae, r2, vies)

    # contribuições por família de características (centradas na escola média do conjunto)
    familias = {
        "Nível socioeconômico (INSE)": ["inse"],
        "Localização (UF, município, zona)": ["sigla_uf", "id_municipio", "tipo_localizacao", "tipo_localizacao_diferenciada"],
        "Rede de ensino": ["rede"],
        "Gestão (complexidade)": ["icg_nivel_complexidade_gestao_escola"],
        "Corpo docente": [k for k in num if k.startswith("qtd_docente") or k in (
            "idade_media_docente", "afd_ef_anos_finais_grupo_1", "ird_media_regularidade_docente") or k.startswith("ied_")],
        "Jornada, turmas e turnos": ["atu_ef_anos_finais", "had_ef_anos_finais", "qtd_turma_anos_finais", "diurno",
                                     "noturno"] + [k for k in num if k.startswith("etapa_")],
        "Matrículas (tamanho e composição)": [k for k in num if k.startswith("qtd_matricula")],
    }
    usadas = set(sum(familias.values(), [])) | {"ano"}
    familias["Infraestrutura e equipamentos"] = [k for k in num if k not in usadas]
    contrib = np.zeros((len(G), len(familias)))
    for j, ks in enumerate(familias.values()):
        t = sum(termos[k] for k in ks if k in termos)
        contrib[:, j] = t - np.mean(t)

    # região, faixas de INSE e de infraestrutura, grupos de escolas parecidas
    G["regiao"] = G["sigla_uf"].map(UF2REG)
    G["inse_q"] = tercil(G["inse"])
    G["infra_idx"] = G[ITENS_INFRA].apply(pd.to_numeric, errors="coerce").mean(axis=1)
    G["faixa"] = tercil(G["infra_idx"])
    niveis = [["regiao", "rede", "tipo_localizacao", "inse_q"], ["regiao", "rede", "inse_q"], ["rede", "inse_q"], ["inse_q"]]
    par_de = {}
    for nv in niveis:
        for chave, idx in G.groupby(nv).groups.items():
            if len(idx) < MIN_PARES:
                continue
            for i in idx:
                par_de.setdefault(i, (tuple(nv), chave if isinstance(chave, tuple) else (chave,)))
    grupos = {}
    for i, pk in par_de.items():
        grupos.setdefault(pk, []).append(i)

    def descrever(pk):
        partes = []
        for c, v in zip(*pk):
            if c == "regiao": partes.append(REGN[v])
            elif c == "rede": partes.append("rede " + REDE.get(int(v), str(v)))
            elif c == "tipo_localizacao": partes.append("zona " + LOC.get(int(v), str(v)))
            elif c == "inse_q": partes.append(INSEQ[int(v)])
        return ", ".join(partes)

    col = lambda k: pd.to_numeric(G[k], errors="coerce")
    vals = {k: col(k) for k in set(list(BINARIAS.values()) + list(CONTINUAS_P75.values()) + [
        "internet", "banda_larga", "laboratorio_informatica", "quantidade_computador_aluno", "banheiro_pne",
        "dependencia_pne", "ied_ef_anos_finais_nivel_6", "ied_ef_anos_finais_nivel_4"])}
    est = {}
    for pk, idx in grupos.items():
        s = {a: float(np.nanpercentile(vals[k].iloc[idx], 75)) for a, k in CONTINUAS_P75.items()}
        s["qca"] = float(np.nanpercentile(vals["quantidade_computador_aluno"].iloc[idx], 75))
        s["ied6"] = float(np.nanpercentile(vals["ied_ef_anos_finais_nivel_6"].iloc[idx], 25))
        for a, k in BINARIAS.items():
            s["prev_" + a] = float(np.nanmean(vals[k].iloc[idx]))
        s["prev_internet"] = float(np.nanmean(vals["internet"].iloc[idx]))
        s["prev_bandalarga"] = float(np.nanmean(vals["banda_larga"].iloc[idx]))
        s["prev_labinfo"] = float(np.nanmean(vals["laboratorio_informatica"].iloc[idx]))
        s["prev_acessib"] = float(np.nanmean(((vals["banheiro_pne"] == 1) & (vals["dependencia_pne"] == 1)).iloc[idx]))
        s["ideb_med"] = float(np.nanmean(G["ideb"].iloc[idx]))
        s["pred_med"] = float(np.nanmean(G["pred"].iloc[idx]))
        s["n"] = len(idx)
        est[pk] = s

    # ações candidatas por escola: ganho = peso do modelo x mudança até a meta das escolas parecidas
    candidatas = []
    for i in range(len(G)):
        s, c = est[par_de[i]], []

        def add(a, ganho, atual, meta, prev, extra=None):
            if ganho >= GANHO_MINIMO:
                linha = [AIDX[a], round(float(ganho), 4), atual, meta, None if prev is None else round(prev, 2)]
                if extra is not None:
                    linha.append(extra)
                c.append(linha)

        for a, k in BINARIAS.items():
            x = vals[k].iloc[i]
            if not pd.isna(x) and x == 0 and k in num:
                add(a, num[k], 0, 1, s["prev_" + a])
        xi, xb = vals["internet"].iloc[i], vals["banda_larga"].iloc[i]
        if xi == 0:
            add("internet", num["internet"] + (num["banda_larga"] if xb == 0 else 0), 0, 1, s["prev_internet"])
        elif xi == 1 and xb == 0:
            add("bandalarga", num["banda_larga"], 0, 1, s["prev_bandalarga"])
        if vals["laboratorio_informatica"].iloc[i] == 0:
            q = vals["quantidade_computador_aluno"].iloc[i]
            q = 0 if pd.isna(q) else q
            dq = max(0.0, s["qca"] - q)
            add("labinfo", num["laboratorio_informatica"] + num["quantidade_computador_aluno"] * dq, 0, 1,
                s["prev_labinfo"], [round(float(q), 1), round(float(q + dq), 1)])
        bp, dp = vals["banheiro_pne"].iloc[i], vals["dependencia_pne"].iloc[i]
        if bp == 0 or dp == 0:
            add("acessib", (num["banheiro_pne"] if bp == 0 else 0) + (num["dependencia_pne"] if dp == 0 else 0), 0, 1,
                s["prev_acessib"])
        for a, k in CONTINUAS_P75.items():
            x = vals[k].iloc[i]
            if pd.isna(x):
                continue
            t = math.floor(s[a] + 1e-9) if a in ("mestrado", "especializ") else s[a]
            if maximo[k] is not None:
                t = min(t, maximo[k])
            if t > x:
                add(a, num[k] * (t - x), round(float(x), 2), round(float(t), 2), None)
        x6 = vals["ied_ef_anos_finais_nivel_6"].iloc[i]
        if not pd.isna(x6) and s["ied6"] < x6:
            d = x6 - s["ied6"]
            x4 = vals["ied_ef_anos_finais_nivel_4"].iloc[i]
            x4 = media["ied_ef_anos_finais_nivel_4"] if pd.isna(x4) else x4
            add("ied6", (-num["ied_ef_anos_finais_nivel_6"] + num["ied_ef_anos_finais_nivel_4"]) * d,
                round(float(x6), 1), round(float(s["ied6"]), 1), None, [round(float(x4), 1), round(float(x4 + d), 1)])
        c.sort(key=lambda r: -r[1])
        candidatas.append(c)

    # posição: coordenada do catálogo do INEP quando existe; senão sede do município com deslocamento fixo
    mun = pd.read_csv(REF / "municipios.csv").set_index("codigo_ibge")
    por_mun = G["id_municipio"].value_counts()

    def h(s, sal):
        return int(hashlib.md5(f"{s}-{sal}".encode()).hexdigest()[:8], 16) / 0xFFFFFFFF

    lons, lats, aprox = [], [], []
    for _, r in G.iterrows():
        if not pd.isna(r.get("lat_ref")) and not pd.isna(r.get("lon_ref")):
            lons.append(round(float(r["lon_ref"]), 4)); lats.append(round(float(r["lat_ref"]), 4)); aprox.append(0)
            continue
        m = mun.loc[int(r["id_municipio"])]
        rmax = min(0.02 + 0.012 * math.sqrt(por_mun[r["id_municipio"]]), 0.16)
        ang, rad = 2 * math.pi * h(r["id_escola"], "a"), rmax * math.sqrt(h(r["id_escola"], "r"))
        lons.append(round(m["longitude"] + rad * math.cos(ang) / max(0.3, math.cos(math.radians(m["latitude"]))), 4))
        lats.append(round(m["latitude"] + rad * math.sin(ang), 4))
        aprox.append(1)

    # empacotamento
    geo = json.loads((REF / "uf_simplificado.json").read_text(encoding="utf-8"))
    ufs = sorted(G["sigla_uf"].unique())
    ufi = {u: i for i, u in enumerate(ufs)}
    chaves_pares = list(grupos.keys())
    pki = {pk: i for i, pk in enumerate(chaves_pares)}
    r2_ = lambda x, nd=2: None if pd.isna(x) else round(float(x), nd)
    escolas, detalhes = [], {}
    for i, r in G.iterrows():
        escolas.append([int(r["id_escola"]), ufi[r["sigla_uf"]], int(r["id_municipio"]), lons[i], lats[i],
                        int(r["rede"]), int(r["tipo_localizacao"]), r2_(r["inse"]), r2_(r["ideb"], 1), r2_(r["meta"], 1),
                        round(float(r["pred"]), 3), int(r["faixa"]), round(float(r["infra_idx"]), 2), pki[par_de[i]],
                        aprox[i]])
        detalhes[str(int(r["id_escola"]))] = [[round(float(v), 3) for v in contrib[i]], candidatas[i]]

    agora = datetime.now(timezone.utc).isoformat(timespec="seconds")
    atlas = {
        "meta": {"mae": round(mae, 3), "r2": round(r2, 3), "bias": round(vies, 3), "n": len(G), "ano": ano,
                 "fonte": fonte, "gerado_em": agora, "divergencia_ml_predict": divergencia,
                 "posicao_aproximada": int(sum(aprox))},
        "ufs": ufs, "regiao": {u: UF2REG[u] for u in ufs},
        "mun": {int(k): mun.loc[int(k), "nome"] for k in G["id_municipio"].unique()},
        "fam": list(familias.keys()),
        "actions": [{"id": a[0], "label": a[1], "cost": a[2], "group": a[3], "municipal": a[4]} for a in ACOES],
        "peers": [{"label": descrever(pk), "n": est[pk]["n"], "ideb": round(est[pk]["ideb_med"], 2),
                   "pred": round(est[pk]["pred_med"], 2)} for pk in chaves_pares],
        "cols": ["id", "uf", "mun", "lon", "lat", "rede", "loc", "inse", "obs", "meta", "pred", "faixa", "infra", "peer", "aprox"],
        "schools": escolas,
        "geo": {"type": "FeatureCollection", "features": geo["features"]},
    }
    return atlas, {"gerado_em": agora, "fam": atlas["fam"], "escolas": detalhes}


# ====================================================================== gravação
def gravar(destino: str, nome: str, obj) -> int:
    dados = json.dumps(obj, ensure_ascii=False, separators=(",", ":")).encode("utf-8")
    if destino.startswith("gs://"):
        from google.cloud import storage

        bucket, _, prefixo = destino[5:].partition("/")
        blob = storage.Client().bucket(bucket).blob(f"{prefixo.rstrip('/')}/{nome}".lstrip("/"))
        blob.content_encoding = "gzip"
        blob.cache_control = "no-cache"
        blob.upload_from_string(gzip.compress(dados), content_type="application/json")
    else:
        Path(destino).mkdir(parents=True, exist_ok=True)
        (Path(destino) / nome).write_bytes(dados)
    return len(dados)


def main(argv=None):
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--fonte", choices=["bigquery", "local"], default=os.getenv("FONTE", "bigquery"))
    ap.add_argument("--projeto", default=os.getenv("PROJETO"))
    ap.add_argument("--dataset", default=os.getenv("DATASET", "trabalho_pdm"))
    ap.add_argument("--modelo", default=os.getenv("MODELO", "modelo_ideb"))
    ap.add_argument("--ano", type=int, default=int(os.getenv("ANO", "2019")))
    ap.add_argument("--semente", default=os.getenv("SEMENTE", str(Path(__file__).resolve().parents[2] / "semente")))
    ap.add_argument("--saida", default=os.getenv("ATLAS_DESTINO"), required=os.getenv("ATLAS_DESTINO") is None)
    a = ap.parse_args(argv)
    if a.fonte == "bigquery":
        if not a.projeto:
            ap.error("--projeto (ou PROJETO) é obrigatório com --fonte bigquery")
        entradas = ler_bigquery(a.projeto, a.dataset, a.modelo, a.ano)
    else:
        entradas = ler_local(Path(a.semente), a.ano)
    atlas, detalhes = preparar(*entradas, ano=a.ano)
    n1 = gravar(a.saida, "atlas_detalhes.json", detalhes)   # detalhes primeiro: o mapa nunca aponta para escola sem detalhe
    n2 = gravar(a.saida, "atlas.json", atlas)
    log.info("gravado em %s: atlas.json %d KB, atlas_detalhes.json %d KB, %d escolas", a.saida, n2 // 1024, n1 // 1024,
             atlas["meta"]["n"])


if __name__ == "__main__":
    sys.exit(main())
