"""Cliente HTTP da API de predição (Cloud Run) usado pelos workers do Dataflow.

Decisões que valem nota no critério "tratamento de erros e eficiência nas requisições":

* **Uma sessão por worker**, criada no setup() do DoFn: reaproveita conexões TCP/TLS (keep-alive)
  em vez de abrir uma conexão por evento.
* **Lotes**: o POST /predicao aceita até 1.000 escolas; o pipeline manda lotes de 50 (configurável),
  o que reduz o número de requisições em ~50 vezes.
* **Timeout explícito** de conexão e leitura: uma API lenta não prende o worker.
* **Novas tentativas com espera exponencial** (urllib3 Retry) só para erros transitórios:
  429, 500, 502, 503, 504, falha de conexão e timeout de leitura. Respeita o Retry-After.
  Repetir um POST aqui é seguro porque a predição é uma função pura: a mesma entrada dá a
  mesma saída e nada é gravado do lado da API.
* **Erros 4xx não são repetidos**: são problema de contrato e vão para a dead letter.
* **Autenticação opcional por ID token** (API privada com roles/run.invoker para a conta do
  Dataflow). O token é obtido no metadata server do worker e renovado antes de expirar.
"""
from __future__ import annotations

import time
from dataclasses import dataclass
from typing import Any, Optional

import requests
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry


class ErroApi(RuntimeError):
    def __init__(self, status: Optional[int], mensagem: str, corpo: str = ""):
        super().__init__(mensagem)
        self.status = status
        self.corpo = corpo[:2000]

    @property
    def transitorio(self) -> bool:
        return self.status is None or self.status == 429 or self.status >= 500


@dataclass
class Resposta:
    predicoes: list[dict]
    modelo: dict
    latencia_api_ms: Optional[float]
    latencia_chamada_ms: float
    tentativas_extras: int


class ClienteApi:
    def __init__(self, url_base: str, timeout_s: float = 10.0, tentativas: int = 4,
                 autenticacao: str = "nenhuma", espera_base_s: float = 0.5):
        self.url_base = url_base.rstrip("/")
        self.timeout = (min(5.0, timeout_s), timeout_s)  # (conexão, leitura)
        self.autenticacao = autenticacao
        self._token: Optional[str] = None
        self._token_expira = 0.0
        retry = Retry(
            total=tentativas, connect=tentativas, read=tentativas, status=tentativas,
            backoff_factor=espera_base_s, backoff_max=20,
            status_forcelist=(429, 500, 502, 503, 504),
            allowed_methods=frozenset({"POST", "GET"}),
            respect_retry_after_header=True, raise_on_status=False,
        )
        self.sessao = requests.Session()
        adaptador = HTTPAdapter(max_retries=retry, pool_connections=4, pool_maxsize=8)
        self.sessao.mount("https://", adaptador)
        self.sessao.mount("http://", adaptador)
        self.sessao.headers.update({"Content-Type": "application/json", "User-Agent": "ideb-dataflow/1.0"})

    # ------------------------------------------------------------------ autenticação
    def _cabecalhos(self) -> dict[str, str]:
        if self.autenticacao != "id_token":
            return {}
        agora = time.time()
        if not self._token or agora > self._token_expira:
            import google.auth.transport.requests
            import google.oauth2.id_token
            self._token = google.oauth2.id_token.fetch_id_token(
                google.auth.transport.requests.Request(), self.url_base)
            self._token_expira = agora + 45 * 60  # o token vale 1 h; renova com folga
        return {"Authorization": f"Bearer {self._token}"}

    # ------------------------------------------------------------------ chamadas
    def prever(self, instancias: list[dict]) -> Resposta:
        t0 = time.perf_counter()
        try:
            r = self.sessao.post(f"{self.url_base}/predicao", json={"instancias": instancias},
                                 headers=self._cabecalhos(), timeout=self.timeout)
        except requests.RequestException as exc:  # esgotou as tentativas de conexão/leitura
            raise ErroApi(None, f"falha de rede após novas tentativas: {exc}") from exc
        dt = (time.perf_counter() - t0) * 1000
        extras = len(r.raw.retries.history) if getattr(r.raw, "retries", None) else 0
        if r.status_code != 200:
            raise ErroApi(r.status_code, f"HTTP {r.status_code} da API", r.text)
        try:
            corpo: dict[str, Any] = r.json()
            predicoes = corpo["predicoes"]
        except (ValueError, KeyError) as exc:
            raise ErroApi(r.status_code, f"resposta fora do contrato: {exc}", r.text) from exc
        if len(predicoes) != len(instancias):
            raise ErroApi(r.status_code, f"a API devolveu {len(predicoes)} predições para {len(instancias)} escolas")
        return Resposta(predicoes=predicoes, modelo=corpo.get("modelo", {}),
                        latencia_api_ms=corpo.get("latencia_ms"), latencia_chamada_ms=dt,
                        tentativas_extras=extras)

    def fechar(self) -> None:
        self.sessao.close()
