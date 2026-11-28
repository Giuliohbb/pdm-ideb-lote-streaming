"""Transformações do pipeline: decodificar e validar, chamar a API em lote, agregar por janela."""
from __future__ import annotations

import json
import logging
import time
from datetime import datetime, timezone
from typing import Any, Iterable

import apache_beam as beam
from apache_beam.metrics import Metrics

from .cliente_api import ClienteApi, ErroApi
from .contrato import EventoInvalido, validar_evento

TAG_DLQ = "dlq"
NS = "ideb"
log = logging.getLogger(__name__)


def agora_iso() -> str:
    return datetime.now(timezone.utc).isoformat()


def linha_dlq(motivo: str, detalhe: str, payload: Any, evento_id: str | None = None,
              id_escola: str | None = None, tentativas: int = 0) -> dict:
    if not isinstance(payload, str):
        payload = json.dumps(payload, ensure_ascii=False, default=str)
    return {"evento_id": evento_id, "id_escola": id_escola, "motivo": motivo, "detalhe": detalhe[:2000],
            "payload": payload[:200_000], "tentativas": tentativas, "registrado_em": agora_iso()}


class DecodificarEvento(beam.DoFn):
    """Bytes do Pub/Sub (ou linha de arquivo) -> evento validado; o resto vai para a dead letter."""

    def __init__(self):
        self.lidos = Metrics.counter(NS, "eventos_lidos")
        self.invalidos = Metrics.counter(NS, "eventos_invalidos")

    def process(self, msg):
        self.lidos.inc()
        if hasattr(msg, "data"):  # PubsubMessage (with_attributes=True)
            bruto = msg.data
            publicado_em = msg.publish_time.isoformat() if getattr(msg, "publish_time", None) else None
        else:  # linha de arquivo no modo local
            bruto, publicado_em = msg, None
        texto = bruto.decode("utf-8", "replace") if isinstance(bruto, (bytes, bytearray)) else str(bruto)
        try:
            evento = json.loads(texto)
        except json.JSONDecodeError as exc:
            self.invalidos.inc()
            yield beam.pvalue.TaggedOutput(TAG_DLQ, linha_dlq("json_invalido", str(exc), texto))
            return
        evento_id = str(evento.get("evento_id") or "") if isinstance(evento, dict) else None
        try:
            instancia = validar_evento(evento)
        except EventoInvalido as exc:
            self.invalidos.inc()
            id_escola = (evento.get("id_escola") if isinstance(evento, dict) else None)
            yield beam.pvalue.TaggedOutput(TAG_DLQ, linha_dlq("contrato", str(exc), texto, evento_id,
                                                              str(id_escola) if id_escola else None))
            return
        escola = evento["escola"]
        yield {
            "evento_id": evento_id or f"{instancia['id_escola']}-{instancia['ano']}-v{evento.get('versao_gold')}",
            "instancia": instancia,
            "meta": {
                "versao_gold": evento.get("versao_gold"),
                "gold_atualizado_em": evento.get("gold_atualizado_em"),
                "publicado_em": publicado_em or evento.get("publicado_em"),
                "origem": evento.get("origem", "desconhecida"),
                "sigla_uf": instancia.get("sigla_uf"),
                "id_municipio": instancia.get("id_municipio"),
                "rede": instancia.get("rede"),
                "tipo_localizacao": instancia.get("tipo_localizacao"),
                "inse": escola.get("inse"),
            },
            "payload": texto,
        }


class ChamarApiEmLote(beam.DoFn):
    """Recebe (chave, [eventos]) do GroupIntoBatches, chama POST /predicao uma vez por lote e anexa
    a predição a cada evento. Se a API recusar o lote por contrato (4xx), divide o lote ao meio até
    isolar a escola culpada; se a API estiver fora do ar mesmo depois das novas tentativas, manda o
    lote para a dead letter com motivo 'api_indisponivel' (o n8n reprocessa depois)."""

    def __init__(self, url_api: str, autenticacao: str, timeout_s: float, tentativas: int, rotulo: str):
        self.url_api, self.autenticacao = url_api, autenticacao
        self.timeout_s, self.tentativas, self.rotulo = timeout_s, tentativas, rotulo
        self.cliente: ClienteApi | None = None
        self.chamadas = Metrics.counter(NS, "chamadas_api")
        self.falhas = Metrics.counter(NS, "chamadas_api_falha")
        self.repeticoes = Metrics.counter(NS, "novas_tentativas_http")
        self.ok = Metrics.counter(NS, "predicoes_ok")
        self.dlq = Metrics.counter(NS, "eventos_dead_letter")
        self.lat = Metrics.distribution(NS, "latencia_chamada_ms")
        self.tam = Metrics.distribution(NS, "tamanho_lote")

    def setup(self):
        self.cliente = ClienteApi(self.url_api, self.timeout_s, self.tentativas, self.autenticacao)

    def teardown(self):
        if self.cliente:
            self.cliente.fechar()

    def _enriquecer(self, ev: dict, pred: dict, resp, n: int) -> dict:
        inst, meta = ev["instancia"], ev["meta"]
        return {
            "evento_id": ev["evento_id"],
            "id_escola": inst["id_escola"],
            "ano": inst["ano"],
            "versao_gold": meta["versao_gold"],
            "sigla_uf": meta["sigla_uf"],
            "id_municipio": meta["id_municipio"],
            "rede": meta["rede"],
            "tipo_localizacao": meta["tipo_localizacao"],
            "inse": meta["inse"],
            "ideb_real": inst.get("ideb"),
            "ideb_previsto": pred["ideb_previsto"],
            "erro_absoluto": pred.get("erro_absoluto"),
            "avisos": list(pred.get("avisos") or []),
            "modelo_nome": resp.modelo.get("nome"),
            "modelo_versao": resp.modelo.get("versao"),
            "modelo_backend": resp.modelo.get("backend"),
            "latencia_api_ms": resp.latencia_api_ms,
            "latencia_chamada_ms": round(resp.latencia_chamada_ms, 2),
            "tamanho_lote": n,
            "origem_evento": meta["origem"],
            "gold_atualizado_em": meta["gold_atualizado_em"],
            "publicado_em": meta["publicado_em"],
            "processado_em": agora_iso(),
            "rotulo_execucao": self.rotulo,
        }

    def _chamar(self, eventos: list[dict]):
        resp = self.cliente.prever([e["instancia"] for e in eventos])
        self.chamadas.inc()
        self.lat.update(int(resp.latencia_chamada_ms))
        self.tam.update(len(eventos))
        if resp.tentativas_extras:
            self.repeticoes.inc(resp.tentativas_extras)
        por_indice = {p["indice"]: p for p in resp.predicoes}
        for i, ev in enumerate(eventos):
            yield self._enriquecer(ev, por_indice[i], resp, len(eventos))

    def _dead_letter(self, eventos: list[dict], exc: ErroApi):
        motivo = "api_indisponivel" if exc.transitorio else "contrato_api"
        agora = time.time()
        for ev in eventos:
            self.dlq.inc()
            yield beam.pvalue.TaggedOutput(TAG_DLQ, beam.window.TimestampedValue(linha_dlq(
                motivo, f"{exc} {exc.corpo}", ev["payload"], ev["evento_id"],
                ev["instancia"]["id_escola"], self.tentativas), agora))

    def _processar(self, eventos: list[dict]):
        try:
            linhas = list(self._chamar(eventos))
        except ErroApi as exc:
            self.falhas.inc()
            if exc.transitorio or len(eventos) == 1:
                # API fora do ar mesmo depois das novas tentativas, ou a escola culpada já isolada
                log.warning("%d evento(s) para a dead letter: %s", len(eventos), exc)
                yield from self._dead_letter(eventos, exc)
                return
            # 4xx num lote com várias escolas: divide ao meio até isolar a(s) culpada(s).
            # Custa cerca de 2 x log2(n) chamadas por escola problemática, em vez de n chamadas.
            meio = len(eventos) // 2
            yield from self._processar(eventos[:meio])
            yield from self._processar(eventos[meio:])
            return
        agora = time.time()
        for linha in linhas:
            self.ok.inc()
            # Depois do GroupIntoBatches o carimbo de tempo do elemento é o do lote (no streaming, o fim
            # da janela global). A predição passa a carregar o instante em que ficou pronta, o que
            # deixa a janela fixa das métricas e qualquer sink com janela funcionarem.
            yield beam.window.TimestampedValue(linha, agora)

    def process(self, elemento) -> Iterable:
        _, lote = elemento
        yield from self._processar(list(lote))


class MediasDaJanela(beam.CombineFn):
    """Agrega as predições de uma UF numa janela fixa: contagem, médias e latência."""

    def create_accumulator(self):
        return [0, 0.0, 0.0, 0, 0.0, 0, 0.0]  # n, soma_prev, soma_real, n_real, soma_erro, n_erro, soma_lat

    def add_input(self, a, r):
        a[0] += 1
        a[1] += r["ideb_previsto"]
        if r.get("ideb_real") is not None:
            a[2] += r["ideb_real"]
            a[3] += 1
        if r.get("erro_absoluto") is not None:
            a[4] += r["erro_absoluto"]
            a[5] += 1
        a[6] += r.get("latencia_chamada_ms") or 0.0
        return a

    def merge_accumulators(self, accs):
        out = self.create_accumulator()
        for a in accs:
            for i, v in enumerate(a):
                out[i] += v
        return out

    def extract_output(self, a):
        n = a[0] or 1
        return {"escolas": a[0], "ideb_previsto_medio": round(a[1] / n, 4),
                "ideb_real_medio": round(a[2] / a[3], 4) if a[3] else None,
                "erro_medio": round(a[4] / a[5], 4) if a[5] else None,
                "latencia_media_ms": round(a[6] / n, 2)}


class FormatarJanela(beam.DoFn):
    def process(self, elemento, janela=beam.DoFn.WindowParam):
        uf, m = elemento
        yield {"janela_inicio": janela.start.to_utc_datetime().replace(tzinfo=timezone.utc).isoformat(),
               "janela_fim": janela.end.to_utc_datetime().replace(tzinfo=timezone.utc).isoformat(),
               "sigla_uf": uf, **m, "gravado_em": agora_iso()}
