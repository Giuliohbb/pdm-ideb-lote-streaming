"""Executa cada workflow do n8n contra o mock_gcp.py e confere as chamadas feitas.

Use pelo rodar_testes.sh, que prepara o certificado, o /etc/hosts e o servidor falso.
  python testar_workflows.py <pasta_workflows>
"""
import base64
import json
import os
import shutil
import subprocess
import sys
import time
from pathlib import Path

BASE = Path(__file__).resolve().parent
WFDIR = Path(sys.argv[1])
MOCK = BASE / "mock_dados"
TMP = BASE / "wf_teste"
TMP.mkdir(exist_ok=True)
N8N = os.environ.get("N8N_BIN") or shutil.which("n8n") or "n8n"

env = {k: v for k, v in os.environ.items() if "proxy" not in k.lower()}
env.update({
    "N8N_USER_FOLDER": str(BASE / "n8n_teste_home"), "N8N_DIAGNOSTICS_ENABLED": "false",
    "N8N_BLOCK_ENV_ACCESS_IN_NODE": "false", "NODE_EXTRA_CA_CERTS": str(MOCK / "cert.pem"),
    "GCP_PROJETO": "proj-teste", "GCP_REGIAO": "us-central1", "BQ_DATASET": "trabalho_pdm", "BQ_LOCALIZACAO": "US",
    "URL_API": "http://127.0.0.1:8099", "URL_ATLAS": "http://127.0.0.1:8099", "BUCKET_DATAFLOW": "proj-teste-pdm-t3",
    "IMAGEM_DATAFLOW": "us-central1-docker.pkg.dev/proj-teste/pdm-trabalho3/ideb-dataflow:3.0.0",
    "PRODUTOR_DADOS_GCS": "gs://proj-teste-pdm-trabalho2/dados", "WHATSAPP_URL": "http://127.0.0.1:8099/message/sendText/teste", "WHATSAPP_DESTINATARIO": "5500000000000",
    "JANELA_DEMO": "sim", "AUTO_REMEDIAR": "sim",
})
SERV_OK = [{"name": f"projects/p/locations/r/services/{n}", "terminalCondition": {"state": "CONDITION_SUCCEEDED"},
            "latestReadyRevision": f"{n}-00007"} for n in ("api-ideb", "limpeza-ideb", "atlas-ideb")]
JOBS = [{"name": "projects/p/locations/r/jobs/gold-ideb", "latestCreatedExecution": {"completionStatus": "EXECUTION_CANCELLED"}},
        {"name": "projects/p/locations/r/jobs/produtor-ideb", "latestCreatedExecution": {"completionStatus": "EXECUTION_SUCCEEDED"}},
        {"name": "projects/p/locations/r/jobs/atlas-preparar", "latestCreatedExecution": {"completionStatus": "EXECUTION_FAILED"}}]
DF_ATIVO = [{"id": "2026-11-23_x", "name": "ideb-predicao-202611231000", "currentState": "JOB_STATE_RUNNING", "startTime": "2026-11-23T10:00:00Z"}]

falhas = []


def checar(cond, msg):
    print(("  ok   " if cond else "  FALHA ") + msg)
    if not cond:
        falhas.append(msg)


def rodar(arquivo, cenario, ajustes=None):
    wf = json.loads((WFDIR / arquivo).read_text())
    for n in wf["nodes"]:
        if n["type"] == "n8n-nodes-base.wait":
            n["parameters"]["amount"] = 2          # esperas curtas no teste
        if n["name"] == "Envio da mensagem para o zap":
            # Credencial de teste somente; nunca usa a credencial ou endpoint reais.
            n.pop("credentials", None)
            n["parameters"]["authentication"] = "none"
            n["parameters"].pop("genericAuthType", None)
            n["parameters"]["url"] = "http://127.0.0.1:8099/message/sendText/teste"
            n["parameters"]["sendHeaders"] = True
            n["parameters"]["headerParameters"] = {"parameters": [{"name": "apikey", "value": "chave-falsa-teste"}]}
        if ajustes and n["name"] in ajustes:
            ajustes[n["name"]](n)
    teste = TMP / arquivo
    teste.write_text(json.dumps(wf, ensure_ascii=False))
    (MOCK / "cenario.json").write_text(json.dumps(cenario))
    (MOCK / "requisicoes.jsonl").write_text("")
    subprocess.run([N8N, "import:workflow", f"--input={teste}"], env=env, capture_output=True, check=True)
    t = time.time()
    r = subprocess.run([N8N, "execute", f"--id={wf['id']}", "--rawOutput"], env=env, capture_output=True, text=True, timeout=300)
    saida = r.stdout + r.stderr
    reqs = [json.loads(l) for l in (MOCK / "requisicoes.jsonl").read_text().splitlines() if l.strip()]
    print(f"\n== {arquivo}  (exit {r.returncode}, {time.time() - t:.1f}s, {len(reqs)} requisições)")
    if r.returncode != 0 or "Execution was NOT successful" in saida or "ERROR" in saida.upper()[:0]:
        print(saida[-3000:])
    return r.returncode, saida, reqs


def achar(reqs, pred):
    return [q for q in reqs if pred(q)]


def linhas_insert(reqs, tabela):
    out = []
    for q in achar(reqs, lambda q: q["caminho"].endswith(f"/tables/{tabela}/insertAll")):
        out += [r["json"] for r in q["corpo"]["rows"]]
    return out


# ---------------------------------------------------------------- 01
rc, out, reqs = rodar("01_gerar_eventos.json", {"gold": "EXECUTION_SUCCEEDED", "dataflow": DF_ATIVO})
checar(rc == 0, "01 terminou sem erro")
checar(achar(reqs, lambda q: q["host"] == "metadata.google.internal" and q["flavor"] == "Google"), "01 pegou token no metadata server")
checar(all(q["auth"] == "Bearer tok-teste" for q in reqs if q["host"].endswith("googleapis.com")), "01 mandou o token em todas as chamadas ao GCP")
checar(achar(reqs, lambda q: q["caminho"].endswith("/jobs/gold-ideb:run")), "01 iniciou a gold que estava parada")
prod = achar(reqs, lambda q: q["caminho"].endswith("/jobs/produtor-ideb:run"))
args = prod[0]["corpo"]["overrides"]["containerOverrides"][0]["args"] if prod else []
checar(args[:1] == ["produtor.py"] and "--escolas" in args and args[args.index("--escolas") + 1] == "50"
       and args[args.index("--pular-escolas") + 1] == "1234"
       and "gs://proj-teste-pdm-trabalho2/dados" in args, f"01 produtor com argumentos {args}")
ex = linhas_insert(reqs, "ops_execucoes")
checar(len(ex) == 4 and {e["etapa"] for e in ex} >= {"produtor", "dataflow"}, f"01 registrou {len(ex)} etapas em ops_execucoes")
checar(any("48 predicoes" in e["detalhe"] for e in ex), "01 resumo traz as predições conferidas")

rc, out, reqs = rodar("01_gerar_eventos.json", {"gold": "EXECUTION_RUNNING", "dataflow": []})
checar(not achar(reqs, lambda q: q["caminho"].endswith("/jobs/gold-ideb:run")), "01 não reinicia a gold que já roda")
ex = linhas_insert(reqs, "ops_execucoes")
checar(any(e["etapa"] == "dataflow" and e["status"] == "alerta" for e in ex), "01 sinaliza Dataflow parado")

rc, out, reqs = rodar("01_gerar_eventos.json", {"gold": "EXECUTION_RUNNING", "dataflow": DF_ATIVO, "proxima": 1980})
prod = achar(reqs, lambda q: q["caminho"].endswith("/jobs/produtor-ideb:run"))
args = prod[0]["corpo"]["overrides"]["containerOverrides"][0]["args"] if prod else []
checar(args and args[args.index("--pular-escolas") + 1] == "1980" and args[args.index("--escolas") + 1] == "20",
       "01 no fim do fluxo manda só as escolas que restam")
rc, out, reqs = rodar("01_gerar_eventos.json", {"gold": "EXECUTION_RUNNING", "dataflow": DF_ATIVO, "proxima": 2000})
checar(rc != 0 and not achar(reqs, lambda q: q["caminho"].endswith("/jobs/produtor-ideb:run"))
       and "já foram publicadas" in out, "01 com o fluxo esgotado para com mensagem clara e não publica")

# ---------------------------------------------------------------- 02
rc, out, reqs = rodar("02_lote_diario.json", {"checagens": [["taxa_dead_letter_1h", 0.01, 0.05, "ok", "x"],
                                                           ["versoes_gold_sem_predicao", 12, 0, "alerta", "x"]]})
checar(rc == 0, "02 terminou sem erro")
qs = [q["corpo"]["query"] for q in achar(reqs, lambda q: q["caminho"].endswith("/queries"))]
checar(["sp_predicoes_lote" in qs[0], "sp_merge_gold_predicoes" in qs[1], "sp_checagens_qualidade" in qs[2]] == [True] * 3,
       "02 chamou lote, merge e checagens nessa ordem")
checar(all(q["corpo"]["location"] == "US" and q["corpo"]["useLegacySql"] is False for q in achar(reqs, lambda q: q["caminho"].endswith("/queries"))),
       "02 consultas com location US e SQL padrão")
checar("`proj-teste.trabalho_pdm.sp_predicoes_lote`(2019)" in qs[0], "02 nome totalmente qualificado do procedimento")
checar(achar(reqs, lambda q: q["caminho"].endswith("/jobs/atlas-preparar:run")), "02 disparou o job do Atlas")
hook = achar(reqs, lambda q: q["caminho"] == "/message/sendText/teste")
checar(len(hook) == 1 and "versoes_gold_sem_predicao" in hook[0]["corpo"]["text"], "02 alertou a checagem com problema")
checar(hook and hook[0]["corpo"]["number"] == "5500000000000" and hook[0]["apikey"] == "chave-falsa-teste", "02 contrato WhatsApp com destinatário e autenticação de teste")
checar(len(linhas_insert(reqs, "ops_execucoes")) == 5, "02 registrou 3 etapas + 2 checagens")

rc, out, reqs = rodar("02_lote_diario.json", {})
checar(not achar(reqs, lambda q: q["caminho"] == "/message/sendText/teste"), "02 sem problema, sem alerta")

# ---------------------------------------------------------------- 03
rc, out, reqs = rodar("03_saude_e_alertas.json", {"servicos": SERV_OK, "jobs": JOBS, "dataflow": DF_ATIVO, "gold": "EXECUTION_SUCCEEDED"})
checar(rc == 0, "03 terminou sem erro")
saude = linhas_insert(reqs, "ops_saude_servicos")
comp = {s["componente"]: s["status"] for s in saude}
print("   ", comp)
checar(comp.get("api-ideb /saude") == "ok" and comp.get("cloud run api-ideb") == "ok", "03 API e serviço ok")
checar(comp.get("job atlas-preparar") == "falha", "03 detecta execução de job com falha")
checar(comp.get("job gold-ideb") == "alerta", "03 gold parada na janela de demonstração vira alerta")
checar(comp.get("dataflow ideb-predicao") == "ok", "03 Dataflow ativo ok")
checar(len(achar(reqs, lambda q: q["caminho"] == "/message/sendText/teste")) == 1, "03 alertou a falha")
checar(len(achar(reqs, lambda q: q["caminho"].endswith("/jobs/gold-ideb:run"))) == 1, "03 autorremediou a gold")
checar(len({s["verificado_em"] for s in saude}) == 1 and all(s["execucao_n8n"] for s in saude), "03 linhas com mesmo carimbo e id da execução")

servs = [dict(s) for s in SERV_OK]
servs[0] = dict(servs[0], terminalCondition={"state": "CONDITION_FAILED"})
rc, out, reqs = rodar("03_saude_e_alertas.json", {"servicos": servs, "jobs": JOBS[:2], "dataflow": [], "api_status": 503,
                                                  "gold": "EXECUTION_FAILED"})
comp = {s["componente"]: s["status"] for s in linhas_insert(reqs, "ops_saude_servicos")}
checar(comp.get("job gold-ideb") == "falha", "03 gold que terminou com erro vira falha")
checar(comp.get("api-ideb /saude") == "falha" and comp.get("cloud run api-ideb") == "falha", "03 API fora do ar vira falha")
checar(comp.get("dataflow ideb-predicao") == "falha", "03 sem Dataflow na janela de demonstração vira falha")

env["JANELA_DEMO"] = "nao"
jobs_ok = [JOBS[0], JOBS[1], dict(JOBS[2], latestCreatedExecution={"completionStatus": "EXECUTION_SUCCEEDED"})]
rc, out, reqs = rodar("03_saude_e_alertas.json", {"servicos": SERV_OK, "jobs": jobs_ok, "dataflow": [], "gold": "EXECUTION_SUCCEEDED",
                                                  "checagens": [["versoes_gold_sem_predicao", 5, 0, "alerta", "x"]]})
comp = {s["componente"]: s["status"] for s in linhas_insert(reqs, "ops_saude_servicos")}
checar(comp.get("dataflow ideb-predicao") == "alerta" and comp.get("bigquery versoes_gold_sem_predicao") == "ok",
       "03 fora da demonstração, Dataflow desligado é só alerta")
checar(not achar(reqs, lambda q: q["caminho"] == "/message/sendText/teste") and not achar(reqs, lambda q: q["caminho"].endswith(":run")),
       "03 fora da demonstração, sem alerta nem remediação")
env["JANELA_DEMO"] = "sim"

# ---------------------------------------------------------------- 04
rc, out, reqs = rodar("04_ciclo_dataflow.json", {"dataflow": []})
checar(rc == 0, "04 terminou sem erro")
l = achar(reqs, lambda q: q["caminho"].endswith("flexTemplates:launch"))
lp = l[0]["corpo"]["launchParameter"] if l else {}
checar(lp.get("containerSpecGcsPath") == "gs://proj-teste-pdm-t3/templates/ideb-predicao.json", "04 lançou o Flex Template")
checar(lp.get("parameters", {}).get("assinatura") == "projects/proj-teste/subscriptions/sub-escolas-prontas-dataflow"
       and lp["parameters"]["tabela_predicoes"] == "proj-teste:trabalho_pdm.silver_predicoes_stream"
       and lp["parameters"]["sdk_container_image"].endswith("/ideb-dataflow:3.0.0"), "04 parâmetros do pipeline e imagem dos workers")
checar(lp.get("environment", {}).get("serviceAccountEmail") == "sa-dataflow-ideb@proj-teste.iam.gserviceaccount.com"
       and lp["environment"]["maxWorkers"] == 1, "04 conta de serviço e 1 worker")
checar(len(linhas_insert(reqs, "ops_execucoes")) == 1, "04 registrou a execução")

rc, out, reqs = rodar("04_ciclo_dataflow.json", {"dataflow": DF_ATIVO})
checar(not achar(reqs, lambda q: q["caminho"].endswith("flexTemplates:launch")), "04 não lança um segundo job")

dois = DF_ATIVO + [dict(DF_ATIVO[0], id="2026-11-23_y", name="ideb-predicao-202611231100")]
rc, out, reqs = rodar("04_ciclo_dataflow.json", {"dataflow": dois},
                      {"Ação": lambda n: n["parameters"]["assignments"]["assignments"][0].update(value="drenar")})
puts = achar(reqs, lambda q: q["metodo"] == "PUT")
checar(len(puts) == 2 and all(p["corpo"]["requestedState"] == "JOB_STATE_DRAINING" for p in puts), "04 drenou os 2 jobs ativos")

# ---------------------------------------------------------------- 05
rc, out, reqs = rodar("05_lote_sob_demanda.json", {})
checar(rc == 0, "05 terminou sem erro")
ins = achar(reqs, lambda q: q["caminho"].endswith("/projects/proj-teste/jobs") and q["metodo"] == "POST")
checar(ins and "sp_lote_silver_gold" in ins[0]["corpo"]["configuration"]["query"]["query"], "05 jobs.insert do lote")
polls = achar(reqs, lambda q: "/jobs/job_lote_1" in q["caminho"])
checar(len(polls) == 2 and "location=US" in polls[0]["query"], f"05 acompanhou o job até DONE ({len(polls)} consultas)")
checar(achar(reqs, lambda q: q["caminho"].endswith("/queries") and "sp_predicoes_lote" in q["corpo"]["query"]), "05 refez as predições")
ex = linhas_insert(reqs, "ops_execucoes")
checar(len(ex) == 2 and "987654321" in ex[0]["detalhe"], "05 registrou bytes processados")

# ---------------------------------------------------------------- 06
ev = json.dumps({"tipo": "escola_pronta", "evento_id": "52000001-2023-v3"})
dlq = [["52000001-2023-v3", base64.b64encode(ev.encode()).decode(), "52000001"],
       ["52000002-2023-v1", base64.b64encode(b"{}").decode(), "52000002"]]
rc, out, reqs = rodar("06_reprocessar_dead_letter.json", {"dlq": dlq})
checar(rc == 0, "06 terminou sem erro")
pub = achar(reqs, lambda q: q["caminho"].endswith("/topics/ideb-escolas-prontas:publish"))
msgs = pub[0]["corpo"]["messages"] if pub else []
checar(len(msgs) == 2 and json.loads(base64.b64decode(msgs[0]["data"]))["evento_id"] == "52000001-2023-v3"
       and msgs[0]["attributes"]["reprocessado"] == "sim", "06 republicou o payload original")
reg = achar(reqs, lambda q: q["caminho"].endswith("/queries") and "sp_registrar_dlq_reprocessados" in q["corpo"]["query"])
qp = reg[0]["corpo"]["queryParameters"] if reg else []
checar(reg and reg[0]["corpo"]["parameterMode"] == "NAMED" and [v["value"] for v in qp[0]["parameterValue"]["arrayValues"]]
       == ["52000001-2023-v3", "52000002-2023-v1"], "06 registrou os ids com parâmetro nomeado")
checar(len(linhas_insert(reqs, "ops_execucoes")) == 1, "06 registrou a execução")

rc, out, reqs = rodar("06_reprocessar_dead_letter.json", {"dlq": []})
checar(rc == 0 and not achar(reqs, lambda q: ":publish" in q["caminho"]), "06 sem pendências, não publica nada")

print("\nRESULTADO:", "tudo certo" if not falhas else f"{len(falhas)} falha(s)")
sys.exit(1 if falhas else 0)
