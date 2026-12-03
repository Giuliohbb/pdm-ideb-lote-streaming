"""Atlas do IDEB previsto: serviço web (Cloud Run Service atlas-ideb).

Rotas:
  GET /                      página do Atlas (web/index.html) e imagens de satélite
  GET /api/atlas             dados do mapa (atlas.json, gerado pelo job atlas-preparar), com ETag e gzip
  GET /api/escolas/{id}      contribuições e ações candidatas de uma escola (atlas_detalhes.json)
  GET /api/ao-vivo           escolas que o Dataflow enriqueceu com a API nos últimos minutos (BigQuery)
  GET /api/estado            saúde de cada peça na última verificação do n8n e volume do fluxo (página /arquitetura)
  GET /arquitetura/          mapa interativo da arquitetura (cópia de docs/arquitetura feita no build)
  GET /saude                 situação do serviço, usada pelo workflow 03 do n8n

Configuração por variáveis de ambiente:
  ATLAS_ORIGEM     gs://BUCKET/atlas  ou uma pasta local com atlas.json e atlas_detalhes.json
  PROJETO, DATASET BigQuery do painel ao vivo
  MODO_AO_VIVO     bigquery (padrão) | simulado (sorteia escolas do próprio atlas, para ensaio sem GCP) | desligado
  RECARGA_S        de quanto em quanto tempo o serviço confere se o job gerou um atlas novo (padrão 300)
  CACHE_AO_VIVO_S  quanto tempo a resposta do painel ao vivo é reaproveitada entre visitantes (padrão 5)
  CACHE_ESTADO_S   idem para /api/estado (padrão 15)
"""
from __future__ import annotations

import gzip
import hashlib
import json
import logging
import os
import random
import threading
import time
from contextlib import asynccontextmanager
from datetime import datetime, timedelta, timezone
from pathlib import Path

from fastapi import FastAPI, HTTPException, Query, Request
from fastapi.responses import JSONResponse, Response
from fastapi.staticfiles import StaticFiles

log = logging.getLogger("atlas")
logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s %(message)s")

WEB = Path(__file__).resolve().parent.parent / "web"
ORIGEM = os.getenv("ATLAS_ORIGEM", "")
PROJETO = os.getenv("PROJETO", "")
DATASET = os.getenv("DATASET", "trabalho_pdm")
MODO_AO_VIVO = os.getenv("MODO_AO_VIVO", "bigquery")
RECARGA_S = int(os.getenv("RECARGA_S", "300"))
CACHE_AO_VIVO_S = float(os.getenv("CACHE_AO_VIVO_S", "5"))
CACHE_ESTADO_S = float(os.getenv("CACHE_ESTADO_S", "15"))


# ====================================================================== dados do atlas
class Repositorio:
    """Guarda o atlas em memória (já comprimido) e troca de versão quando o job grava um novo."""

    def __init__(self, origem: str):
        self.origem = origem
        self.trava = threading.Lock()
        self.versao = None          # geração do objeto no GCS ou mtime local
        self.atlas_gz = b""
        self.etag = ""
        self.detalhes: dict = {}
        self.meta: dict = {}
        self.carregado_em = None
        self.erro = None

    def _ler(self, nome: str) -> tuple[bytes, str]:
        if self.origem.startswith("gs://"):
            from google.cloud import storage

            bucket, _, prefixo = self.origem[5:].partition("/")
            blob = storage.Client().bucket(bucket).get_blob(f"{prefixo.rstrip('/')}/{nome}".lstrip("/"))
            if blob is None:
                raise FileNotFoundError(f"{self.origem}/{nome}")
            # download_as_bytes já descomprime objetos gravados com Content-Encoding: gzip
            return blob.download_as_bytes(), str(blob.generation)
        caminho = Path(self.origem) / nome
        return caminho.read_bytes(), str(caminho.stat().st_mtime_ns)

    def _versao_atual(self) -> str:
        if self.origem.startswith("gs://"):
            from google.cloud import storage

            bucket, _, prefixo = self.origem[5:].partition("/")
            blob = storage.Client().bucket(bucket).get_blob(f"{prefixo.rstrip('/')}/atlas.json")
            return str(blob.generation) if blob else ""
        p = Path(self.origem) / "atlas.json"
        return str(p.stat().st_mtime_ns) if p.exists() else ""

    def carregar(self, forcar: bool = False) -> bool:
        if not self.origem:
            self.erro = "ATLAS_ORIGEM não configurada"
            return False
        try:
            versao = self._versao_atual()
            if not forcar and versao and versao == self.versao:
                return False
            detalhes_bytes, _ = self._ler("atlas_detalhes.json")
            atlas_bytes, versao = self._ler("atlas.json")
            detalhes = json.loads(detalhes_bytes)
            meta = json.loads(atlas_bytes).get("meta", {})
            with self.trava:
                self.atlas_gz = gzip.compress(atlas_bytes, compresslevel=6)
                self.etag = '"' + hashlib.sha1(atlas_bytes).hexdigest()[:16] + '"'
                self.detalhes = detalhes
                self.meta = meta
                self.versao = versao
                self.carregado_em = datetime.now(timezone.utc)
                self.erro = None
            log.info("atlas carregado: %s escolas, gerado em %s, %d KB comprimido", meta.get("n"), meta.get("gerado_em"),
                     len(self.atlas_gz) // 1024)
            return True
        except Exception as exc:  # serviço continua com a versão anterior, se houver
            self.erro = f"{type(exc).__name__}: {exc}"
            log.exception("falha ao carregar o atlas de %s", self.origem)
            return False

    def vigiar(self):
        while True:
            time.sleep(RECARGA_S)
            self.carregar()


repo = Repositorio(ORIGEM)


# ====================================================================== painel ao vivo
class AoVivo:
    SQL = """
      SELECT evento_id, id_escola, sigla_uf, municipio, rede, ideb_real, ideb_previsto, modelo_versao,
             latencia_chamada_ms, tamanho_lote, segundos_desde_gold, processado_em, latitude, longitude,
             -- totais da janela inteira: as funções analíticas são calculadas antes do LIMIT,
             -- então a contagem não fica presa ao número de itens devolvidos para o mapa
             COUNT(*) OVER () AS _total,
             COUNTIF(processado_em >= TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL 1 MINUTE)) OVER () AS _ultimo_minuto,
             PERCENTILE_CONT(latencia_chamada_ms, 0.5) OVER () AS _p50
      FROM `{projeto}.{dataset}.vw_predicoes_ao_vivo`
      WHERE processado_em >= TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL @minutos MINUTE)
      ORDER BY processado_em DESC
      LIMIT @limite"""

    def __init__(self):
        self.cache: dict[tuple, tuple[float, dict]] = {}
        self.trava = threading.Lock()
        self._cli = None

    def _cliente(self):
        if self._cli is None:
            from google.cloud import bigquery

            self._cli = bigquery.Client(project=PROJETO or None)
        return self._cli

    def _bigquery(self, minutos: int, limite: int) -> tuple[list[dict], dict]:
        from google.cloud import bigquery

        cfg = bigquery.QueryJobConfig(query_parameters=[
            bigquery.ScalarQueryParameter("minutos", "INT64", minutos),
            bigquery.ScalarQueryParameter("limite", "INT64", limite)])
        linhas = self._cliente().query(self.SQL.format(projeto=PROJETO, dataset=DATASET), job_config=cfg).result(timeout=20)
        itens, resumo = [], {}
        for r in linhas:
            d = dict(r.items())
            resumo = {"total": d.pop("_total"), "ultimo_minuto": d.pop("_ultimo_minuto"), "p50": d.pop("_p50")}
            d["processado_em"] = d["processado_em"].isoformat()
            itens.append(d)
        return itens, resumo

    def _simulado(self, minutos: int, limite: int) -> list[dict]:
        """Ensaio sem GCP: algumas escolas do próprio atlas 'chegando' a cada poucos segundos."""
        try:
            atlas = json.loads(gzip.decompress(repo.atlas_gz))
        except Exception:
            return []
        C = {c: i for i, c in enumerate(atlas["cols"])}
        agora = time.time()
        rnd = random.Random(int(agora // 3))       # muda a cada 3 s, igual para todos os visitantes
        escolhidas = rnd.sample(atlas["schools"], k=min(len(atlas["schools"]), max(1, min(limite, 40))))
        itens = []
        for k, r in enumerate(escolhidas):
            quando = datetime.fromtimestamp(agora - k * 4.5, timezone.utc)
            itens.append({"evento_id": f"{r[C['id']]}-2023-v1", "id_escola": str(r[C["id"]]),
                          "sigla_uf": atlas["ufs"][r[C["uf"]]], "municipio": atlas["mun"].get(str(r[C["mun"]])),
                          "rede": str(r[C["rede"]]), "ideb_real": r[C["obs"]], "ideb_previsto": round(r[C["pred"]], 4),
                          "modelo_versao": "simulado", "latencia_chamada_ms": round(rnd.uniform(40, 140), 1),
                          "tamanho_lote": rnd.choice([1, 8, 23, 50]), "segundos_desde_gold": round(rnd.uniform(2, 9), 1),
                          "processado_em": quando.isoformat(), "latitude": r[C["lat"]], "longitude": r[C["lon"]]})
        return itens

    def consultar(self, minutos: int, limite: int) -> dict:
        chave = (minutos, limite)
        with self.trava:
            hit = self.cache.get(chave)
            if hit and time.time() - hit[0] < CACHE_AO_VIVO_S:
                return hit[1]
        resumo: dict = {}
        if MODO_AO_VIVO == "desligado":
            itens, fonte = [], "desligado"
        elif MODO_AO_VIVO == "simulado":
            itens, fonte = self._simulado(minutos, limite), "simulado"
        else:
            (itens, resumo), fonte = self._bigquery(minutos, limite), "bigquery"
        um_min = (datetime.now(timezone.utc) - timedelta(minutes=1)).isoformat()
        lat = sorted(i["latencia_chamada_ms"] for i in itens if i.get("latencia_chamada_ms") is not None)
        p50 = resumo.get("p50")
        # total, último minuto e mediana vêm da janela inteira (BigQuery); os itens são só os mais recentes, até `limite`
        resp = {"fonte": fonte, "consultado_em": datetime.now(timezone.utc).isoformat(timespec="seconds"),
                "janela_minutos": minutos, "total": resumo.get("total", len(itens)),
                "ultimo_minuto": resumo.get("ultimo_minuto", sum(1 for i in itens if i["processado_em"] >= um_min)),
                "latencia_api_p50_ms": round(p50, 1) if p50 is not None else (lat[len(lat) // 2] if lat else None),
                "itens_exibidos": len(itens), "itens": itens}
        with self.trava:
            self.cache[chave] = (time.time(), resp)
        return resp


ao_vivo = AoVivo()


# ====================================================================== estado do sistema (página de arquitetura)
class EstadoSistema:
    """Junta duas leituras baratas do BigQuery: a última verificação de cada componente feita pelo workflow 03
    (ops_saude_servicos) e o volume do fluxo enriquecido na última hora. A resposta é reaproveitada por 15 s."""

    SQL_SAUDE = """
      SELECT componente, status, detalhe, verificado_em
      FROM `{p}.{d}.ops_saude_servicos`
      WHERE verificado_em > TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL 30 MINUTE)
      QUALIFY ROW_NUMBER() OVER (PARTITION BY componente ORDER BY verificado_em DESC) = 1"""
    SQL_FLUXO = """
      WITH p AS (
        SELECT processado_em, latencia_chamada_ms, tamanho_lote
        FROM `{p}.{d}.vw_predicoes_dedup`
        WHERE processado_em >= TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL 60 MINUTE)
      )
      SELECT
        (SELECT COUNT(*) FROM p) AS predicoes_1h,
        (SELECT COUNTIF(processado_em > TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL 1 MINUTE)) FROM p) AS predicoes_1min,
        (SELECT MAX(processado_em) FROM p) AS ultima_predicao,
        (SELECT APPROX_QUANTILES(latencia_chamada_ms, 100)[OFFSET(50)] FROM p) AS ms_api_p50,
        (SELECT ROUND(AVG(tamanho_lote), 1) FROM p) AS escolas_por_requisicao,
        (SELECT COUNT(*) FROM `{p}.{d}.dlq_predicoes_stream`
          WHERE registrado_em > TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL 60 MINUTE)) AS dlq_1h"""

    def __init__(self):
        self.trava = threading.Lock()
        self.cache: tuple[float, dict] | None = None

    @staticmethod
    def _iso(v):
        return v.isoformat() if hasattr(v, "isoformat") else v

    def _bigquery(self) -> dict:
        cli = ao_vivo._cliente()
        saude = [{k: self._iso(v) for k, v in r.items()}
                 for r in cli.query(self.SQL_SAUDE.format(p=PROJETO, d=DATASET)).result(timeout=20)]
        linha = next(iter(cli.query(self.SQL_FLUXO.format(p=PROJETO, d=DATASET)).result(timeout=20)))
        return {"fonte": "bigquery", "saude": saude, "fluxo": {k: self._iso(v) for k, v in linha.items()}}

    @staticmethod
    def _simulado() -> dict:
        agora = datetime.now(timezone.utc)
        rnd = random.Random(int(time.time() // 10))
        comps = ["api-ideb /saude", "cloud run api-ideb", "cloud run limpeza-ideb", "cloud run atlas-ideb", "job gold-ideb",
                 "job produtor-ideb", "job atlas-preparar", "dataflow ideb-predicao", "bigquery versoes_gold_sem_predicao",
                 "bigquery taxa_dead_letter_1h", "bigquery divergencia_api_bqml_24h", "bigquery dlq_reprocessavel_pendente",
                 "bigquery gold_predicoes_sem_valor"]
        verificado = (agora - timedelta(minutes=2)).isoformat()
        saude = [{"componente": c, "status": "ok", "detalhe": "simulado", "verificado_em": verificado} for c in comps]
        saude[9].update(status="alerta", detalhe="0.07 (limite 0.05), simulado")
        return {"fonte": "simulado", "saude": saude, "fluxo": {
            "predicoes_1h": 1825 + rnd.randint(0, 90), "predicoes_1min": rnd.randint(20, 60),
            "ultima_predicao": (agora - timedelta(seconds=rnd.randint(1, 9))).isoformat(),
            "ms_api_p50": rnd.randint(70, 140), "escolas_por_requisicao": round(rnd.uniform(38, 50), 1), "dlq_1h": rnd.randint(0, 4)}}

    def consultar(self) -> dict:
        with self.trava:
            if self.cache and time.time() - self.cache[0] < CACHE_ESTADO_S:
                return self.cache[1]
        d = self._simulado() if MODO_AO_VIVO == "simulado" else self._bigquery()
        d["saude_verificada_em"] = max((s["verificado_em"] for s in d["saude"]), default=None)
        d["consultado_em"] = datetime.now(timezone.utc).isoformat(timespec="seconds")
        with self.trava:
            self.cache = (time.time(), d)
        return d


estado_sistema = EstadoSistema()

# ====================================================================== app
@asynccontextmanager
async def ciclo_de_vida(_app):
    repo.carregar(forcar=True)
    threading.Thread(target=repo.vigiar, daemon=True, name="recarga-atlas").start()
    yield


app = FastAPI(title="Atlas do IDEB previsto", version="3.0.0", lifespan=ciclo_de_vida,
              description="Mapa das escolas com o IDEB previsto pelo modelo do projeto e o fluxo de predições em tempo real.")


@app.get("/saude")
def saude():
    ok = bool(repo.atlas_gz)
    corpo = {"status": "ok" if ok else "sem_dados", "escolas": repo.meta.get("n"), "ano": repo.meta.get("ano"),
             "atlas_gerado_em": repo.meta.get("gerado_em"), "fonte": repo.meta.get("fonte"),
             "carregado_em": repo.carregado_em.isoformat(timespec="seconds") if repo.carregado_em else None,
             "modo_ao_vivo": MODO_AO_VIVO, "erro": repo.erro}
    return JSONResponse(corpo, status_code=200 if ok else 503)


@app.get("/api/atlas")
def atlas(request: Request):
    if not repo.atlas_gz:
        raise HTTPException(503, f"atlas ainda não carregado ({repo.erro or 'aguarde o job atlas-preparar'})")
    cab = {"ETag": repo.etag, "Cache-Control": "no-cache", "Vary": "Accept-Encoding"}
    if request.headers.get("if-none-match") == repo.etag:
        return Response(status_code=304, headers=cab)
    if "gzip" in request.headers.get("accept-encoding", ""):
        return Response(repo.atlas_gz, media_type="application/json", headers={**cab, "Content-Encoding": "gzip"})
    return Response(gzip.decompress(repo.atlas_gz), media_type="application/json", headers=cab)


@app.get("/api/escolas/{id_escola}")
def escola(id_escola: str):
    if not id_escola.isdigit() or len(id_escola) != 8:
        raise HTTPException(422, "id_escola deve ter 8 dígitos")
    d = repo.detalhes.get("escolas", {}).get(id_escola)
    if d is None:
        raise HTTPException(404, f"escola {id_escola} não está no atlas")
    return JSONResponse({"id_escola": id_escola, "contrib": d[0], "cands": d[1]}, headers={"Cache-Control": "max-age=300"})


@app.get("/api/ao-vivo")
def painel_ao_vivo(minutos: int = Query(60, ge=1, le=180), limite: int = Query(300, ge=1, le=1000)):
    try:
        return ao_vivo.consultar(minutos, limite)
    except Exception as exc:
        log.exception("painel ao vivo falhou")
        raise HTTPException(502, f"não foi possível consultar o BigQuery: {type(exc).__name__}") from exc


@app.get("/api/estado")
def estado():
    if MODO_AO_VIVO == "desligado":
        raise HTTPException(404, "estado ao vivo desligado (MODO_AO_VIVO=desligado)")
    try:
        return estado_sistema.consultar()
    except Exception as exc:
        log.exception("estado do sistema falhou")
        raise HTTPException(502, f"não foi possível consultar o BigQuery: {type(exc).__name__}") from exc


# página e imagens (montado por último para não esconder as rotas da API)
app.mount("/", StaticFiles(directory=WEB, html=True), name="web")
