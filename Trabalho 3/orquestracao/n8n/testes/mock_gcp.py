"""Servidor falso das APIs do GCP para executar os workflows do n8n localmente.

Atende HTTPS na 443 (bigquery, run, dataflow, pubsub .googleapis.com), HTTP na 80 (metadata server)
e HTTP na 8099 (API /saude e WhatsApp). O comportamento vem de cenario.json; cada requisição é
anotada em requisicoes.jsonl para as verificações.
"""
import json
import ssl
import sys
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.parse import urlparse, parse_qs

DIR = Path(sys.argv[1])
LOG = DIR / "requisicoes.jsonl"
CEN = DIR / "cenario.json"
estado = {"polls": 0}
trava = threading.Lock()


def cenario():
    return json.loads(CEN.read_text()) if CEN.exists() else {}


def bq_resp(campos, linhas):
    return {"kind": "bigquery#queryResponse", "jobComplete": True, "totalRows": str(len(linhas)),
            "jobReference": {"projectId": "p", "jobId": "j1", "location": "US"},
            "schema": {"fields": [{"name": c, "type": "STRING"} for c in campos]},
            "rows": [{"f": [{"v": None if v is None else str(v)} for v in l]} for l in linhas]}


class H(BaseHTTPRequestHandler):
    def log_message(self, *a):
        pass

    def _corpo(self):
        n = int(self.headers.get("Content-Length") or 0)
        bruto = self.rfile.read(n) if n else b""
        try:
            return json.loads(bruto) if bruto else None
        except Exception:
            return bruto.decode(errors="replace")

    def _responder(self, status, obj):
        dados = json.dumps(obj).encode()
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(dados)))
        self.end_headers()
        self.wfile.write(dados)

    def _tratar(self, metodo):
        corpo = self._corpo() if metodo in ("POST", "PUT") else None
        host = (self.headers.get("Host") or "").split(":")[0]
        u = urlparse(self.path)
        with trava:
            with LOG.open("a") as f:
                f.write(json.dumps({"metodo": metodo, "host": host, "caminho": u.path, "query": u.query,
                                    "apikey": self.headers.get("apikey"), "auth": self.headers.get("Authorization"), "flavor": self.headers.get("Metadata-Flavor"),
                                    "corpo": corpo}, ensure_ascii=False) + "\n")
        c = cenario()
        p = u.path
        # metadata server
        if host == "metadata.google.internal":
            if self.headers.get("Metadata-Flavor") != "Google":
                return self._responder(403, {"erro": "sem Metadata-Flavor"})
            return self._responder(200, {"access_token": "tok-teste", "expires_in": 3599, "token_type": "Bearer"})
        # API e WhatsApp
        if p == "/saude":
            return self._responder(c.get("api_status", 200), {"status": "ok", "modelo": "modelo_ideb v2"})
        if p == "/message/sendText/teste":
            return self._responder(204, {})
        if self.headers.get("Authorization") != "Bearer tok-teste":
            return self._responder(401, {"error": {"code": 401, "message": "token ausente"}})
        # BigQuery
        if host == "bigquery.googleapis.com":
            if p.endswith("/insertAll"):
                return self._responder(200, {"kind": "bigquery#tableDataInsertAllResponse"})
            if p.endswith("/queries"):
                q = corpo["query"]
                if "sp_checagens_qualidade" in q:
                    return self._responder(200, bq_resp(["checagem", "valor", "limite", "status", "explicacao"],
                                                        c.get("checagens", [["taxa_dead_letter_1h", 0.01, 0.05, "ok", "x"]])))
                if "sp_dlq_para_reprocessar" in q:
                    return self._responder(200, bq_resp(["evento_id", "data_b64", "id_escola"], c.get("dlq", [])))
                if "sp_registrar_dlq_reprocessados" in q:
                    n = len(corpo["queryParameters"][0]["parameterValue"]["arrayValues"])
                    return self._responder(200, bq_resp(["etapa", "registrados"], [["sp_registrar_dlq_reprocessados", n]]))
                if "bronze_stream_eventos" in q:
                    return self._responder(200, bq_resp(["proxima"], [[c.get("proxima", 1234)]]))
                if "vw_predicoes_ao_vivo" in q:
                    return self._responder(200, bq_resp(["predicoes", "ideb_previsto_medio", "ms_api_p50", "ultima"],
                                                        [[48, 4.87, 61, "1.7e9"]]))
                if "sp_" in q:
                    return self._responder(c.get("sp_status", 200), bq_resp(["etapa", "linhas_afetadas"], [["sp", 123]]))
                return self._responder(400, {"error": {"message": "consulta inesperada"}})
            if p.endswith("/jobs") and metodo == "POST":
                estado["polls"] = 0
                return self._responder(200, {"jobReference": {"jobId": "job_lote_1", "location": "US"}, "status": {"state": "RUNNING"}})
            if "/jobs/job_lote_1" in p:
                estado["polls"] += 1
                st = "DONE" if estado["polls"] >= 2 else "RUNNING"
                return self._responder(200, {"jobReference": {"jobId": "job_lote_1"}, "status": {"state": st},
                                             "statistics": {"totalBytesProcessed": "987654321"}})
        # Cloud Run
        if host == "run.googleapis.com":
            if p.endswith(":run"):
                return self._responder(200, {"name": "projects/p/locations/r/operations/op1", "done": False})
            if p.endswith("/jobs/gold-ideb/executions"):
                if c.get("gold", "EXECUTION_RUNNING") == "EXECUTION_RUNNING":
                    ex = [{"name": "e2", "createTime": "2026-11-23T10:00:00Z", "startTime": "2026-11-23T10:00:05Z", "runningCount": 1}]
                else:
                    ex = [{"name": "e1", "startTime": "2026-11-23T09:00:00Z", "completionTime": "2026-11-23T09:55:00Z",
                           "succeededCount": 0 if c["gold"] == "EXECUTION_FAILED" else 1,
                           "failedCount": 1 if c["gold"] == "EXECUTION_FAILED" else 0}]
                return self._responder(200, {"executions": ex})
            if p.endswith("/services"):
                return self._responder(200, {"services": c.get("servicos", [])})
            if p.endswith("/jobs"):
                return self._responder(200, {"jobs": c.get("jobs", [])})
        # Dataflow
        if host == "dataflow.googleapis.com":
            if p.endswith("/jobs") and metodo == "GET":
                return self._responder(200, {"jobs": c.get("dataflow", [])})
            if p.endswith("flexTemplates:launch"):
                return self._responder(200, {"job": {"id": "2026-11-23_df1", "name": corpo["launchParameter"]["jobName"]}})
            if metodo == "PUT":
                return self._responder(200, {"id": p.rsplit("/", 1)[1], "requestedState": corpo.get("requestedState")})
        # Pub/Sub
        if host == "pubsub.googleapis.com" and p.endswith(":publish"):
            return self._responder(200, {"messageIds": [str(i) for i in range(len(corpo["messages"]))]})
        return self._responder(404, {"error": {"message": f"rota inesperada {metodo} {host}{p}"}})

    def do_GET(self):
        self._tratar("GET")

    def do_POST(self):
        self._tratar("POST")

    def do_PUT(self):
        self._tratar("PUT")


def servir(porta, tls=False):
    s = ThreadingHTTPServer(("0.0.0.0", porta), H)
    if tls:
        ctx = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
        ctx.load_cert_chain(DIR / "cert.pem", DIR / "key.pem")
        s.socket = ctx.wrap_socket(s.socket, server_side=True)
    threading.Thread(target=s.serve_forever, daemon=True).start()


servir(443, tls=True)
servir(80)
servir(8099)
print("mock no ar", flush=True)
threading.Event().wait()
