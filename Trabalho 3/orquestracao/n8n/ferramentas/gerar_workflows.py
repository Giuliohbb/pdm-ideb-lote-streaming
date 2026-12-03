"""Gera os workflows do n8n (JSON de exportação) do Trabalho 3.

Uso: python gerar_workflows.py <pasta_saida>
"""
import json
import sys
import uuid
from pathlib import Path

OUT = Path(sys.argv[1])
OUT.mkdir(parents=True, exist_ok=True)

CFG = "$('Configuração').first().json"
TOKEN = "Bearer {{ $('Token GCP').first().json.access_token }}"
NS = uuid.UUID("6b1f3c7e-7a51-4a0e-9a49-2f0d3b1c9e11")


# Layout preservado das exportações da interface em 01/12/2026.
LAYOUT_INTERFACE = {'ideb02LoteDiario': {'Nota 1': [-416, -400],
                      'Todo dia às 3 h': [-400, -80],
                      'Executar manualmente': [-400, 80],
                      'Configuração': [-176, 0],
                      'Token GCP': [32, 0],
                      'Predições do lote (BigQuery ML)': [224, 0],
                      'Consolidar gold de predições': [448, 0],
                      'Checagens de qualidade': [672, 0],
                      'Atlas: preparar dados': [880, 0],
                      'Resumo': [1104, 0],
                      'Registrar execução': [1328, -96],
                      'Alertar?': [1328, 112],
                      'Envio da mensagem para o zap': [1552, 96]},
 'ideb03SaudeAlert': {'Nota 1': [-416, -448],
                      'A cada 5 minutos': [-528, -80],
                      'Executar manualmente': [-528, 80],
                      'Configuração': [-304, 0],
                      'Token GCP': [-96, 0],
                      'API /saude': [96, 0],
                      'Cloud Run: serviços': [304, 0],
                      'Cloud Run: jobs': [496, 0],
                      'Gold: execuções': [672, 0],
                      'Dataflow: jobs ativos': [832, 0],
                      'BigQuery: checagens': [1024, 0],
                      'Avaliar saúde': [1232, 0],
                      'Registrar no BigQuery': [1472, -160],
                      'Há falha?': [1472, 0],
                      'Remediar a gold?': [1472, 160],
                      'Reiniciar job da gold': [1680, 144],
                      'Envio da mensagem para o zap': [1680, -16]}}
WHATSAPP_IDS = {'ideb02LoteDiario': 'c1256a71-4e03-4d22-b9d9-8759ee8bcfad', 'ideb03SaudeAlert': 'c56ba242-58e7-46d4-9c2e-b33d923ef0f6'}


class WF:
    def __init__(self, nome, wid, tags):
        self.nome, self.wid, self.tags = nome, wid, tags
        self.nodes, self.conn = [], {}

    def add(self, name, typ, ver, params, pos, **extra):
        n = {"parameters": params, "id": str(uuid.uuid5(NS, f"{self.wid}:{name}")), "name": name,
             "type": typ, "typeVersion": ver, "position": pos}
        n.update(extra)
        self.nodes.append(n)
        return name

    def link(self, a, b, out=0):
        self.conn.setdefault(a, {"main": []})
        while len(self.conn[a]["main"]) <= out:
            self.conn[a]["main"].append([])
        self.conn[a]["main"][out].append({"node": b, "type": "main", "index": 0})

    def chain(self, *names):
        for a, b in zip(names, names[1:]):
            self.link(a, b)

    def nota(self, texto, pos, w=420, h=260, cor=7):
        self.add(f"Nota {len([n for n in self.nodes if n['type'].endswith('stickyNote')]) + 1}",
                 "n8n-nodes-base.stickyNote", 1, {"content": texto, "width": w, "height": h, "color": cor}, pos)

    def salvar(self, arquivo):
        for node in self.nodes:
            if node["name"] in LAYOUT_INTERFACE.get(self.wid, {}):
                node["position"] = LAYOUT_INTERFACE[self.wid][node["name"]]
        wf = {"name": self.nome, "nodes": self.nodes, "connections": self.conn, "active": False,
              "settings": {"executionOrder": "v1", "timezone": "America/Sao_Paulo", "saveManualExecutions": True,
                           "callerPolicy": "workflowsFromSameOwner"},
              "pinData": {}, "meta": {"templateCredsSetupCompleted": True}, "id": self.wid,
              "tags": [{"name": t, "id": uuid.uuid5(NS, "tag:" + t).hex[:16]} for t in self.tags]}
        if self.wid in LAYOUT_INTERFACE:
            wf["settings"]["binaryMode"] = "separate"
        (OUT / arquivo).write_text(json.dumps(wf, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")


# ------------------------------------------------------------------ blocos comuns
def manual(wf, pos):
    return wf.add("Executar manualmente", "n8n-nodes-base.manualTrigger", 1, {}, pos)


def agenda(wf, nome, regra, pos):
    return wf.add(nome, "n8n-nodes-base.scheduleTrigger", 1.2, {"rule": {"interval": [regra]}}, pos)


def configuracao(wf, pos, extras=()):
    campos = [("projeto", "GCP_PROJETO", "string"), ("regiao", "GCP_REGIAO", "string"),
              ("dataset", "BQ_DATASET", "string"), ("local_bq", "BQ_LOCALIZACAO", "string")] + list(extras)
    return wf.add("Configuração", "n8n-nodes-base.set", 3.4, {
        "assignments": {"assignments": [
            {"id": str(uuid.uuid5(NS, f"{wf.wid}:cfg:{n}")), "name": n, "value": f"={{{{ $env.{v} }}}}", "type": t}
            for n, v, t in campos]},
        "options": {}}, pos)


def token(wf, pos):
    return wf.add("Token GCP", "n8n-nodes-base.httpRequest", 4.2, {
        "url": "http://metadata.google.internal/computeMetadata/v1/instance/service-accounts/default/token",
        "sendHeaders": True,
        "headerParameters": {"parameters": [{"name": "Metadata-Flavor", "value": "Google"}]},
        "options": {"timeout": 10000}}, pos,
        notes="Token OAuth da conta de serviço da VM, direto do metadata server. Nenhuma chave JSON guardada no n8n.")


def http(wf, nome, metodo, url, pos, corpo=None, timeout=30000, nota=None, auth=True, full=True):
    p = {"method": metodo, "url": url, "options": {"timeout": timeout}}
    if full:
        p["options"]["response"] = {"response": {"fullResponse": True, "neverError": True}}
    if auth:
        p["sendHeaders"] = True
        p["headerParameters"] = {"parameters": [{"name": "Authorization", "value": f"={TOKEN}"}]}
    if corpo is not None:
        p["sendBody"] = True
        p["specifyBody"] = "json"
        p["jsonBody"] = corpo
    extra = {"notes": nota, "notesInFlow": True} if nota else {}
    return wf.add(nome, "n8n-nodes-base.httpRequest", 4.2, p, pos, **extra)


def bq_call(wf, nome, sql_expr, pos, timeout_ms=120000, nota=None, params_expr=None):
    corpo = ("={{ JSON.stringify({ query: " + sql_expr + ", useLegacySql: false, location: " + CFG +
             ".local_bq, timeoutMs: " + str(timeout_ms) + (", parameterMode: 'NAMED', queryParameters: " + params_expr if params_expr else "") + " }) }}")
    return http(wf, nome, "POST", "=https://bigquery.googleapis.com/bigquery/v2/projects/{{ " + CFG + ".projeto }}/queries",
                pos, corpo, timeout=timeout_ms + 30000, nota=nota)


def code(wf, nome, js, pos, nota=None):
    extra = {"notes": nota, "notesInFlow": True} if nota else {}
    return wf.add(nome, "n8n-nodes-base.code", 2, {"jsCode": js}, pos, **extra)


def se(wf, nome, expr, pos):
    return wf.add(nome, "n8n-nodes-base.if", 2.2, {
        "conditions": {
            "options": {"caseSensitive": True, "leftValue": "", "typeValidation": "loose", "version": 2},
            "conditions": [{"id": str(uuid.uuid5(NS, f"{wf.wid}:if:{nome}")), "leftValue": f"={{{{ {expr} }}}}",
                            "rightValue": "", "operator": {"type": "boolean", "operation": "true", "singleValue": True}}],
            "combinator": "and"},
        "options": {}}, pos)


def registrar_execucao(wf, nome, origem_expr, pos):
    """insertAll em ops_execucoes; origem_expr devolve uma lista [{etapa, status, detalhe}]."""
    corpo = ("={{ JSON.stringify({ skipInvalidRows: false, rows: (" + origem_expr + ").map((r, i) => ({ insertId: "
             "$execution.id + '-' + i, json: { registrado_em: new Date().toISOString(), workflow: $workflow.name, "
             "execucao_n8n: String($execution.id), etapa: r.etapa, status: r.status, detalhe: String(r.detalhe).slice(0, 2000) } })) }) }}")
    return http(wf, nome, "POST", "=https://bigquery.googleapis.com/bigquery/v2/projects/{{ " + CFG + ".projeto }}/datasets/{{ "
                + CFG + ".dataset }}/tables/ops_execucoes/insertAll", pos, corpo,
                nota="Trilha da execução no BigQuery (ops_execucoes)")


def alerta(wf, pos):
    """Mesmo contrato do nó validado na VM; destino e endpoint ficam no ambiente."""
    return wf.add("Envio da mensagem para o zap", "n8n-nodes-base.httpRequest", 4.4, {
        "method": "POST", "url": "={{ $env.WHATSAPP_URL }}",
        "authentication": "genericCredentialType", "genericAuthType": "httpHeaderAuth",
        "sendBody": True, "specifyBody": "json",
        "jsonBody": "={{ ({ number: $env.WHATSAPP_DESTINATARIO, text: $json.texto, linkPreview: true }) }}",
        "options": {}}, pos, id=WHATSAPP_IDS[wf.wid],
        credentials={"httpHeaderAuth": {"name": "Evolution API"}})


JS_BQ_LINHAS = r"""
// Converte a resposta do jobs.query do BigQuery em objetos {coluna: valor}
function linhasBQ(resp) {
  const corpo = resp.body || resp;
  if (!corpo || !corpo.schema || !corpo.rows) return [];
  const cols = corpo.schema.fields.map(f => f.name);
  return corpo.rows.map(r => Object.fromEntries(r.f.map((c, i) => [cols[i], c.v])));
}
"""

# ================================================================== 01 gerar eventos
wf = WF("01 · Gerar eventos e acompanhar o fluxo (demonstração)", "ideb01GerarEvent", ["trabalho3", "streaming"])
wf.nota("## 01 · Gerar eventos\nDispara o **produtor** (Cloud Run Job) que publica as bronzes do fluxo no Pub/Sub.\n\n"
        "Antes, garante que o **job da gold** está rodando (ele monta as escolas e publica as prontas) e "
        "avisa se o **Dataflow** não estiver ativo. Depois de 90 s, mostra quantas escolas o Dataflow já "
        "enriqueceu com a API.\n\nEm **Parâmetros**: quantas escolas enviar e a taxa. Com `pular_escolas = -1` o "
        "workflow continua de onde o último envio parou (consulta a bronze), para cada execução mandar escolas novas.",
        [-420, -400], w=540, h=320, cor=5)
manual(wf, [-400, 0])
wf.add("Parâmetros", "n8n-nodes-base.set", 3.4, {"assignments": {"assignments": [
    {"id": str(uuid.uuid5(NS, "p1")), "name": "escolas", "value": 50, "type": "number"},
    {"id": str(uuid.uuid5(NS, "p2")), "name": "pular_escolas", "value": -1, "type": "number"},
    {"id": str(uuid.uuid5(NS, "p4")), "name": "total_escolas_fluxo", "value": 2000, "type": "number"},
    {"id": str(uuid.uuid5(NS, "p3")), "name": "taxa", "value": 40, "type": "number"}]}, "options": {}}, [-200, 0])
configuracao(wf, [0, 0], [("dados_gcs", "PRODUTOR_DADOS_GCS", "string")])
token(wf, [200, 0])
http(wf, "Execuções da gold", "GET", "=https://run.googleapis.com/v2/projects/{{ " + CFG + ".projeto }}/locations/{{ " + CFG
     + ".regiao }}/jobs/gold-ideb/executions?pageSize=10", [400, 0],
     nota="Execução sem completionTime = gold rodando (vale mesmo com uma republicação em paralelo)")
http(wf, "Dataflow ativo", "GET", "=https://dataflow.googleapis.com/v1b3/projects/{{ " + CFG + ".projeto }}/locations/{{ "
     + CFG + ".regiao }}/jobs?filter=ACTIVE", [600, 0])
bq_call(wf, "Próxima escola do fluxo", "\"SELECT IFNULL(MAX(SAFE_CAST(JSON_VALUE(attributes, '$.escola_seq') AS INT64)) + 1, 0) AS proxima "
        "FROM `\" + " + CFG + ".projeto + \".\" + " + CFG + ".dataset + \".bronze_stream_eventos`\"", [700, 160], timeout_ms=60000,
        nota="Maior escola_seq já publicada + 1 (a bronze guarda os atributos de cada mensagem)")
code(wf, "Decidir", JS_BQ_LINHAS + r"""
const P = $('Parâmetros').first().json;
const proxima = Number((linhasBQ($('Próxima escola do fluxo').first().json)[0] || {}).proxima || 0);
const pular = Number(P.pular_escolas) >= 0 ? Number(P.pular_escolas) : proxima;
if (pular >= Number(P.total_escolas_fluxo)) {
  throw new Error(`As ${P.total_escolas_fluxo} escolas do fluxo já foram publicadas. Antes do próximo ensaio rode ` +
                  'infra/limpar_ambiente.sh zerar e infra/t3/90_desligar.sh zerar (ou informe pular_escolas).');
}
const execs = ($('Execuções da gold').first().json.body || {}).executions || [];
const df = ($('Dataflow ativo').first().json.body || {}).jobs || [];
const rodando = execs.filter(e => !e.completionTime);
const goldRodando = rodando.length > 0;
const dataflow = df.filter(j => (j.name || '').startsWith('ideb-predicao') && j.currentState === 'JOB_STATE_RUNNING');
return [{ json: {
  iniciar_gold: !goldRodando,
  gold_status: goldRodando ? 'rodando desde ' + (rodando[0].startTime || rodando[0].createTime)
             : (execs[0] ? 'parada; a última terminou em ' + execs[0].completionTime : 'nunca executada'),
  dataflow_ativo: dataflow.length > 0,
  dataflow_job: dataflow.map(j => j.name).join(', ') || 'nenhum',
  pular, escolas: Math.min(Number(P.escolas), Number(P.total_escolas_fluxo) - pular),
}}];
""", [800, 0])
se(wf, "Gold parada?", "$json.iniciar_gold", [1000, 0])
http(wf, "Iniciar job da gold", "POST", "=https://run.googleapis.com/v2/projects/{{ " + CFG + ".projeto }}/locations/{{ "
     + CFG + ".regiao }}/jobs/gold-ideb:run", [1200, -120], "={}")
http(wf, "Publicar eventos (produtor)", "POST", "=https://run.googleapis.com/v2/projects/{{ " + CFG + ".projeto }}/locations/{{ "
     + CFG + ".regiao }}/jobs/produtor-ideb:run", [1420, 0],
     "={{ JSON.stringify({ overrides: { containerOverrides: [{ args: ['produtor.py', '--projeto', " + CFG + ".projeto, "
     "'--topico', 'ideb-bronze-eventos', '--dados', " + CFG + ".dados_gcs, '--escolas', String($('Decidir').first().json.escolas), "
     "'--pular-escolas', String($('Decidir').first().json.pular), '--taxa', String($('Parâmetros').first().json.taxa)] }] } }) }}",
     nota="Cloud Run Job produtor-ideb com os argumentos de Parâmetros")
wf.add("Aguardar 90 s", "n8n-nodes-base.wait", 1.1, {"amount": 90, "unit": "seconds"}, [1640, 0])
bq_call(wf, "Conferir predições", "\"SELECT COUNT(*) AS predicoes, ROUND(AVG(ideb_previsto), 3) AS ideb_previsto_medio, "
        "APPROX_QUANTILES(latencia_chamada_ms, 100)[OFFSET(50)] AS ms_api_p50, MAX(processado_em) AS ultima "
        "FROM `\" + " + CFG + ".projeto + \".\" + " + CFG + ".dataset + \".vw_predicoes_ao_vivo` "
        "WHERE processado_em > TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL 5 MINUTE)\"", [1860, 0])
code(wf, "Resumo", JS_BQ_LINHAS + r"""
const d = $('Decidir').first().json;
const prod = $('Publicar eventos (produtor)').first().json;
const r = linhasBQ($('Conferir predições').first().json)[0] || {};
const etapas = [
  { etapa: 'job da gold', status: d.iniciar_gold ? 'iniciado' : 'ja_rodando', detalhe: d.gold_status },
  { etapa: 'dataflow', status: d.dataflow_ativo ? 'ok' : 'alerta', detalhe: d.dataflow_job },
  { etapa: 'produtor', status: prod.statusCode === 200 ? 'ok' : 'falha',
    detalhe: `HTTP ${prod.statusCode}: escolas ${d.pular} a ${d.pular + d.escolas - 1} do fluxo` },
  { etapa: 'predicoes em 5 min', status: Number(r.predicoes) > 0 ? 'ok' : 'alerta',
    detalhe: `${r.predicoes || 0} predicoes, media ${r.ideb_previsto_medio}, API p50 ${r.ms_api_p50} ms` },
];
return [{ json: { etapas, predicoes: Number(r.predicoes || 0) } }];
""", [2080, 0])
registrar_execucao(wf, "Registrar execução", "$json.etapas", [2300, 0])
wf.chain("Executar manualmente", "Parâmetros", "Configuração", "Token GCP", "Execuções da gold", "Dataflow ativo",
         "Próxima escola do fluxo", "Decidir", "Gold parada?")
wf.link("Gold parada?", "Iniciar job da gold", 0)
wf.link("Iniciar job da gold", "Publicar eventos (produtor)")
wf.link("Gold parada?", "Publicar eventos (produtor)", 1)
wf.chain("Publicar eventos (produtor)", "Aguardar 90 s", "Conferir predições", "Resumo", "Registrar execução")
wf.salvar("01_gerar_eventos.json")

# ================================================================== 02 lote diário
wf = WF("02 · Lote diário: predições, gold e Atlas", "ideb02LoteDiario", ["trabalho3", "lote"])
wf.nota("## 02 · Lote diário\nTodo dia às 3 h (e quando executado à mão):\n1. **Inferência em lote** no BigQuery ML para a gold histórica de 2019;\n"
        "2. **MERGE** das predições do streaming na `gold_predicoes_ideb`;\n3. **Checagens de qualidade**;\n"
        "4. **Atlas**: dispara o Cloud Run Job que recalcula os dados do mapa.\nAlerta pelo WhatsApp se algo falhar.",
        [-420, -400], w=520, h=300, cor=4)
agenda(wf, "Todo dia às 3 h", {"field": "cronExpression", "expression": "0 3 * * *"}, [-400, -80])
manual(wf, [-400, 80])
configuracao(wf, [-180, 0])
token(wf, [20, 0])
bq_call(wf, "Predições do lote (BigQuery ML)", "\"CALL `\" + " + CFG + ".projeto + \".\" + " + CFG + ".dataset + \".sp_predicoes_lote`(2019)\"",
        [220, 0], nota="ML.PREDICT na gold histórica")
bq_call(wf, "Consolidar gold de predições", "\"CALL `\" + " + CFG + ".projeto + \".\" + " + CFG + ".dataset + \".sp_merge_gold_predicoes`()\"",
        [440, 0], nota="MERGE do streaming (API) na gold")
bq_call(wf, "Checagens de qualidade", "\"CALL `\" + " + CFG + ".projeto + \".\" + " + CFG + ".dataset + \".sp_checagens_qualidade`()\"", [660, 0])
http(wf, "Atlas: preparar dados", "POST", "=https://run.googleapis.com/v2/projects/{{ " + CFG + ".projeto }}/locations/{{ "
     + CFG + ".regiao }}/jobs/atlas-preparar:run", [880, 0], "={}", nota="Cloud Run Job que gera o atlas.json no Cloud Storage")
code(wf, "Resumo", JS_BQ_LINHAS + r"""
const etapa = (nome, no) => {
  const r = $(no).first().json;
  const ok = r.statusCode === 200 && (!r.body || r.body.jobComplete !== false);
  const linhas = linhasBQ(r);
  const det = r.statusCode !== 200 ? JSON.stringify(r.body).slice(0, 300) : (linhas.length ? JSON.stringify(linhas[0]) : 'ok');
  return { etapa: nome, status: ok ? 'ok' : 'falha', detalhe: det };
};
const etapas = [
  etapa('predicoes do lote (BigQuery ML)', 'Predições do lote (BigQuery ML)'),
  etapa('merge da gold de predicoes', 'Consolidar gold de predições'),
  etapa('atlas-preparar', 'Atlas: preparar dados'),
];
const checagens = linhasBQ($('Checagens de qualidade').first().json);
for (const c of checagens) etapas.push({ etapa: 'checagem ' + c.checagem, status: c.status, detalhe: `${c.valor} (limite ${c.limite})` });
const problemas = etapas.filter(e => e.status !== 'ok');
return [{ json: { etapas, alertar: problemas.length > 0,
  texto: `[IDEB · lote diário] ${problemas.length} problema(s): ` + problemas.map(p => `${p.etapa}: ${p.detalhe}`).join(' | ') } }];
""", [1100, 0])
registrar_execucao(wf, "Registrar execução", "$json.etapas", [1320, -100])
se(wf, "Alertar?", "$json.alertar", [1320, 100])
alerta(wf, [1540, 60])
wf.link("Todo dia às 3 h", "Configuração")
wf.chain("Executar manualmente", "Configuração", "Token GCP", "Predições do lote (BigQuery ML)", "Consolidar gold de predições",
         "Checagens de qualidade", "Atlas: preparar dados", "Resumo", "Registrar execução")
wf.link("Resumo", "Alertar?")
wf.link("Alertar?", "Envio da mensagem para o zap", 0)
wf.salvar("02_lote_diario.json")

# ================================================================== 03 saúde
wf = WF("03 · Saúde dos serviços e alertas (a cada 5 min)", "ideb03SaudeAlert", ["trabalho3", "monitoramento"])
wf.nota("## 03 · Saúde e alertas\nA cada 5 minutos verifica:\n- **API** `/saude` no Cloud Run;\n- **Cloud Run**: serviços (api, limpeza, atlas) prontos;\n"
        "- **Cloud Run Jobs**: última execução da gold, do produtor e do Atlas;\n- **Dataflow**: job `ideb-predicao` rodando;\n"
        "- **BigQuery**: checagens de integração e qualidade.\n\nGrava tudo em `ops_saude_servicos` e manda alerta se houver falha. "
        "Com `AUTO_REMEDIAR=sim`, reinicia o job da gold sozinho.", [-420, -440], w=540, h=340, cor=6)
agenda(wf, "A cada 5 minutos", {"field": "minutes", "minutesInterval": 5}, [-400, -80])
manual(wf, [-400, 80])
configuracao(wf, [-180, 0], [("url_api", "URL_API", "string")])
token(wf, [20, 0])
http(wf, "API /saude", "GET", "={{ " + CFG + ".url_api }}/saude", [220, 0], auth=False, timeout=20000)
http(wf, "Cloud Run: serviços", "GET", "=https://run.googleapis.com/v2/projects/{{ " + CFG + ".projeto }}/locations/{{ " + CFG + ".regiao }}/services", [420, 0])
http(wf, "Cloud Run: jobs", "GET", "=https://run.googleapis.com/v2/projects/{{ " + CFG + ".projeto }}/locations/{{ " + CFG + ".regiao }}/jobs", [620, 0])
http(wf, "Gold: execuções", "GET", "=https://run.googleapis.com/v2/projects/{{ " + CFG + ".projeto }}/locations/{{ " + CFG
     + ".regiao }}/jobs/gold-ideb/executions?pageSize=10", [720, 0])
http(wf, "Dataflow: jobs ativos", "GET", "=https://dataflow.googleapis.com/v1b3/projects/{{ " + CFG + ".projeto }}/locations/{{ "
     + CFG + ".regiao }}/jobs?filter=ACTIVE", [820, 0])
bq_call(wf, "BigQuery: checagens", "\"CALL `\" + " + CFG + ".projeto + \".\" + " + CFG + ".dataset + \".sp_checagens_qualidade`()\"", [1020, 0], timeout_ms=60000)
code(wf, "Avaliar saúde", JS_BQ_LINHAS + r"""
const janelaDemo = String($env.JANELA_DEMO || 'nao') === 'sim';
const linhas = [];
const add = (componente, status, detalhe) => linhas.push({ componente, status, detalhe: String(detalhe).slice(0, 1000) });

// 1. API de predição
const api = $('API /saude').first().json;
add('api-ideb /saude', api.statusCode === 200 ? 'ok' : 'falha', `HTTP ${api.statusCode} ${JSON.stringify(api.body || '').slice(0, 200)}`);

// 2. Serviços do Cloud Run
const servicos = (($('Cloud Run: serviços').first().json.body || {}).services) || [];
for (const [nome, obrigatorio] of [['api-ideb', true], ['limpeza-ideb', true], ['atlas-ideb', false]]) {
  const s = servicos.find(x => (x.name || '').endsWith('/services/' + nome));
  if (!s) { add('cloud run ' + nome, obrigatorio ? 'falha' : 'alerta', 'serviço não encontrado'); continue; }
  const estado = (s.terminalCondition || {}).state;
  add('cloud run ' + nome, estado === 'CONDITION_SUCCEEDED' ? 'ok' : 'falha', `${estado} rev ${s.latestReadyRevision || ''}`.trim());
}

// 3. Jobs do Cloud Run: falha se a última execução falhou; a gold também precisa estar rodando na demonstração
const jobs = (($('Cloud Run: jobs').first().json.body || {}).jobs) || [];
const execsGold = (($('Gold: execuções').first().json.body || {}).executions) || [];
const goldRodando = execsGold.filter(e => !e.completionTime);
const goldParada = goldRodando.length === 0;
for (const nome of ['gold-ideb', 'produtor-ideb', 'atlas-preparar']) {
  const j = jobs.find(x => (x.name || '').endsWith('/jobs/' + nome));
  if (!j) { add('job ' + nome, 'alerta', 'job não encontrado'); continue; }
  const e = j.latestCreatedExecution || {};
  const st = e.completionStatus || 'sem execução';
  if (nome === 'gold-ideb') {
    const ultimaFalhou = goldParada && execsGold[0] && (execsGold[0].failedCount || 0) > 0;
    const status = ultimaFalhou ? 'falha' : (goldParada && janelaDemo ? 'alerta' : 'ok');
    add('job gold-ideb', status, goldParada ? `parada; última execução ${execsGold[0] ? execsGold[0].completionTime : 'nenhuma'}`
                                            : `rodando desde ${goldRodando[0].startTime || goldRodando[0].createTime}`);
    continue;
  }
  add('job ' + nome, st === 'EXECUTION_FAILED' ? 'falha' : 'ok', `${st} ${e.completionTime || e.createTime || ''}`.trim());
}

// 4. Dataflow
const df = (($('Dataflow: jobs ativos').first().json.body || {}).jobs) || [];
const ativo = df.find(j => (j.name || '').startsWith('ideb-predicao') && j.currentState === 'JOB_STATE_RUNNING');
add('dataflow ideb-predicao', ativo ? 'ok' : (janelaDemo ? 'falha' : 'alerta'),
    ativo ? `${ativo.name} desde ${ativo.startTime}` : 'nenhum job ideb-predicao rodando');

// 5. Checagens no BigQuery
const bq = $('BigQuery: checagens').first().json;
if (bq.statusCode !== 200) add('bigquery checagens', 'falha', JSON.stringify(bq.body).slice(0, 300));
for (const c of linhasBQ(bq)) {
  // sem Dataflow ligado, escolas sem predição são esperadas fora da janela de demonstração
  const st = (c.checagem === 'versoes_gold_sem_predicao' && !ativo && !janelaDemo) ? 'ok' : c.status;
  add('bigquery ' + c.checagem, st, `${c.valor} (limite ${c.limite})`);
}

const falhas = linhas.filter(l => l.status === 'falha');
const alertas = linhas.filter(l => l.status === 'alerta');
const quando = new Date().toISOString();
return [{ json: {
  linhas, falhas: falhas.length, alertas: alertas.length, verificado_em: quando,
  alertar: falhas.length > 0,
  remediar_gold: String($env.AUTO_REMEDIAR || 'nao') === 'sim' && janelaDemo && goldParada,
  texto: `[IDEB · saúde] ${falhas.length} falha(s), ${alertas.length} alerta(s) em ${quando}: ` +
         falhas.concat(alertas).map(l => `${l.componente}: ${l.detalhe}`).join(' | '),
}}];
""", [1220, 0], nota="Consolida as verificações em linhas de status")
http(wf, "Registrar no BigQuery", "POST", "=https://bigquery.googleapis.com/bigquery/v2/projects/{{ " + CFG + ".projeto }}/datasets/{{ "
     + CFG + ".dataset }}/tables/ops_saude_servicos/insertAll", [1460, -160],
     "={{ JSON.stringify({ rows: $json.linhas.map((l, i) => ({ insertId: $execution.id + '-' + i, json: { verificado_em: $json.verificado_em, "
     "execucao_n8n: String($execution.id), componente: l.componente, status: l.status, detalhe: l.detalhe } })) }) }}",
     nota="Histórico em ops_saude_servicos")
se(wf, "Há falha?", "$json.alertar", [1460, 0])
alerta(wf, [1680, -40])
se(wf, "Remediar a gold?", "$json.remediar_gold", [1460, 160])
http(wf, "Reiniciar job da gold", "POST", "=https://run.googleapis.com/v2/projects/{{ " + CFG + ".projeto }}/locations/{{ "
     + CFG + ".regiao }}/jobs/gold-ideb:run", [1680, 140], "={}", nota="Autorremediação (AUTO_REMEDIAR=sim e JANELA_DEMO=sim)")
wf.link("A cada 5 minutos", "Configuração")
wf.chain("Executar manualmente", "Configuração", "Token GCP", "API /saude", "Cloud Run: serviços", "Cloud Run: jobs",
         "Gold: execuções", "Dataflow: jobs ativos", "BigQuery: checagens", "Avaliar saúde")
wf.link("Avaliar saúde", "Registrar no BigQuery")
wf.link("Avaliar saúde", "Há falha?")
wf.link("Há falha?", "Envio da mensagem para o zap", 0)
wf.link("Avaliar saúde", "Remediar a gold?")
wf.link("Remediar a gold?", "Reiniciar job da gold", 0)
wf.salvar("03_saude_e_alertas.json")

# ================================================================== 04 ciclo do Dataflow
wf = WF("04 · Ligar ou drenar o Dataflow", "ideb04CicloDataf", ["trabalho3", "dataflow"])
wf.nota("## 04 · Ciclo do Dataflow\nO job de streaming cobra enquanto está ligado. Este workflow:\n- **iniciar**: lança o Flex Template "
        "`ideb-predicao` se nenhum estiver rodando;\n- **drenar**: pede *drain* (termina o que está em voo e para) em todos os jobs `ideb-predicao`.\n\n"
        "Escolha a ação em **Ação**.", [-420, -380], w=520, h=280, cor=3)
manual(wf, [-400, 0])
wf.add("Ação", "n8n-nodes-base.set", 3.4, {"assignments": {"assignments": [
    {"id": str(uuid.uuid5(NS, "a1")), "name": "acao", "value": "iniciar", "type": "string"}]}, "options": {}}, [-200, 0],
    notes="iniciar | drenar", notesInFlow=True)
configuracao(wf, [0, 0], [("url_api", "URL_API", "string"), ("bucket", "BUCKET_DATAFLOW", "string"),
                          ("imagem", "IMAGEM_DATAFLOW", "string")])
token(wf, [200, 0])
http(wf, "Dataflow: jobs ativos", "GET", "=https://dataflow.googleapis.com/v1b3/projects/{{ " + CFG + ".projeto }}/locations/{{ "
     + CFG + ".regiao }}/jobs?filter=ACTIVE", [400, 0])
code(wf, "Planejar", r"""
const acao = $('Ação').first().json.acao;
const ativos = (($('Dataflow: jobs ativos').first().json.body || {}).jobs || [])
  .filter(j => (j.name || '').startsWith('ideb-predicao') && ['JOB_STATE_RUNNING', 'JOB_STATE_PENDING', 'JOB_STATE_QUEUED'].includes(j.currentState));
if (acao === 'drenar') return ativos.map(j => ({ json: { acao, job_id: j.id, nome: j.name } }));
if (acao === 'iniciar' && ativos.length === 0) return [{ json: { acao, nome: 'ideb-predicao-' + new Date().toISOString().slice(0, 16).replace(/[-:T]/g, '') } }];
return [{ json: { acao: 'nada', motivo: ativos.length ? 'já existe um job rodando: ' + ativos[0].name : 'nenhum job para drenar' } }];
""", [600, 0])
se(wf, "Iniciar?", "$json.acao === 'iniciar'", [800, -100])
http(wf, "Lançar Flex Template", "POST", "=https://dataflow.googleapis.com/v1b3/projects/{{ " + CFG + ".projeto }}/locations/{{ "
     + CFG + ".regiao }}/flexTemplates:launch", [1020, -160],
     "={{ JSON.stringify({ launchParameter: { jobName: $json.nome, containerSpecGcsPath: 'gs://' + " + CFG + ".bucket + '/templates/ideb-predicao.json', "
     "parameters: { assinatura: 'projects/' + " + CFG + ".projeto + '/subscriptions/sub-escolas-prontas-dataflow', url_api: " + CFG + ".url_api, "
     "tabela_predicoes: " + CFG + ".projeto + ':' + " + CFG + ".dataset + '.silver_predicoes_stream', "
     "tabela_dlq: " + CFG + ".projeto + ':' + " + CFG + ".dataset + '.dlq_predicoes_stream', "
     "tabela_janelas: " + CFG + ".projeto + ':' + " + CFG + ".dataset + '.gold_metricas_janela_stream', rotulo_execucao: $json.nome, "
     "sdk_container_image: " + CFG + ".imagem }, "
     "environment: { serviceAccountEmail: 'sa-dataflow-ideb@' + " + CFG + ".projeto + '.iam.gserviceaccount.com', maxWorkers: 1, numWorkers: 1, "
     "machineType: 'n1-standard-2', enableStreamingEngine: true, tempLocation: 'gs://' + " + CFG + ".bucket + '/tmp', "
     "stagingLocation: 'gs://' + " + CFG + ".bucket + '/staging', "
     "additionalUserLabels: { projeto: 'pdm-ideb', trabalho: 't3' } } } }) }}", nota="Flex Template gs://BUCKET/templates/ideb-predicao.json")
se(wf, "Drenar?", "$json.acao === 'drenar'", [800, 100])
http(wf, "Drenar job", "PUT", "=https://dataflow.googleapis.com/v1b3/projects/{{ " + CFG + ".projeto }}/locations/{{ "
     + CFG + ".regiao }}/jobs/{{ $json.job_id }}", [1020, 120], "={{ JSON.stringify({ requestedState: 'JOB_STATE_DRAINING' }) }}",
     nota="Drain: processa o que já entrou e encerra")
code(wf, "Resumo", r"""
const itens = $input.all();
return [{ json: { etapas: itens.map(i => ({ etapa: 'dataflow ' + ($('Planejar').first().json.acao),
  status: i.json.statusCode === 200 ? 'ok' : 'falha', detalhe: JSON.stringify(i.json.body || i.json).slice(0, 500) })) } }];
""", [1240, 0])
registrar_execucao(wf, "Registrar execução", "$json.etapas", [1460, 0])
wf.chain("Executar manualmente", "Ação", "Configuração", "Token GCP", "Dataflow: jobs ativos", "Planejar")
wf.link("Planejar", "Iniciar?")
wf.link("Planejar", "Drenar?")
wf.link("Iniciar?", "Lançar Flex Template", 0)
wf.link("Drenar?", "Drenar job", 0)
wf.link("Lançar Flex Template", "Resumo")
wf.link("Drenar job", "Resumo")
wf.link("Resumo", "Registrar execução")
wf.salvar("04_ciclo_dataflow.json")

# ================================================================== 05 lote completo sob demanda
wf = WF("05 · Pipeline em lote do Trabalho 1 (sob demanda)", "ideb05LoteComple", ["trabalho3", "lote"])
wf.nota("## 05 · Reprocessamento em lote\nRefaz silver e gold do lote (Trabalho 1) com `CALL sp_lote_silver_gold()` "
        "como **job assíncrono** do BigQuery e acompanha até terminar (laço de espera). Em seguida refaz as predições do lote.\n\n"
        "**Sob demanda:** lê tabelas grandes (a bronze de docentes tem ~134 milhões de linhas). Não faz parte da demonstração.",
        [-420, -380], w=520, h=280, cor=2)
manual(wf, [-400, 0])
configuracao(wf, [-200, 0])
token(wf, [0, 0])
http(wf, "Iniciar job no BigQuery", "POST", "=https://bigquery.googleapis.com/bigquery/v2/projects/{{ " + CFG + ".projeto }}/jobs", [200, 0],
     "={{ JSON.stringify({ configuration: { query: { query: 'CALL `' + " + CFG + ".projeto + '.' + " + CFG + ".dataset + '.sp_lote_silver_gold`()', "
     "useLegacySql: false } }, jobReference: { location: " + CFG + ".local_bq } }) }}", nota="jobs.insert: não espera terminar")
wf.add("Aguardar 30 s", "n8n-nodes-base.wait", 1.1, {"amount": 30, "unit": "seconds"}, [420, 0])
http(wf, "Consultar job", "GET", "=https://bigquery.googleapis.com/bigquery/v2/projects/{{ " + CFG + ".projeto }}/jobs/{{ "
     "$('Iniciar job no BigQuery').first().json.body.jobReference.jobId }}?location={{ " + CFG + ".local_bq }}", [640, 0])
se(wf, "Terminou?", "$json.body.status && $json.body.status.state === 'DONE'", [860, 0])
bq_call(wf, "Predições do lote", "\"CALL `\" + " + CFG + ".projeto + \".\" + " + CFG + ".dataset + \".sp_predicoes_lote`(2019)\"", [1080, -100])
code(wf, "Resumo", r"""
const job = $('Consultar job').first().json.body;
const erro = job.status && job.status.errorResult;
const pred = $('Predições do lote').first().json;
return [{ json: { etapas: [
  { etapa: 'sp_lote_silver_gold', status: erro ? 'falha' : 'ok',
    detalhe: erro ? JSON.stringify(erro) : `${(job.statistics || {}).totalBytesProcessed || '?'} bytes processados` },
  { etapa: 'sp_predicoes_lote', status: pred.statusCode === 200 ? 'ok' : 'falha', detalhe: `HTTP ${pred.statusCode}` },
] } }];
""", [1300, -100])
registrar_execucao(wf, "Registrar execução", "$json.etapas", [1520, -100])
wf.chain("Executar manualmente", "Configuração", "Token GCP", "Iniciar job no BigQuery", "Aguardar 30 s", "Consultar job", "Terminou?")
wf.link("Terminou?", "Predições do lote", 0)
wf.link("Terminou?", "Aguardar 30 s", 1)
wf.chain("Predições do lote", "Resumo", "Registrar execução")
wf.salvar("05_lote_sob_demanda.json")

# ================================================================== 06 reprocessar dead letter
wf = WF("06 · Reprocessar a dead letter do Dataflow", "ideb06Reprocessa", ["trabalho3", "streaming"])
wf.nota("## 06 · Reprocessar dead letter\nA cada 30 minutos pega os eventos que falharam porque a **API estava fora do ar** "
        "(`motivo = api_indisponivel`), republica no tópico `ideb-escolas-prontas` e registra em `ops_dlq_reprocessados`.\n\n"
        "Eventos com problema de contrato **não** são reenviados: precisam de correção no produtor.", [-420, -380], w=520, h=260, cor=5)
agenda(wf, "A cada 30 minutos", {"field": "minutes", "minutesInterval": 30}, [-400, -80])
manual(wf, [-400, 80])
configuracao(wf, [-180, 0])
token(wf, [20, 0])
bq_call(wf, "Buscar eventos", "\"CALL `\" + " + CFG + ".projeto + \".\" + " + CFG + ".dataset + \".sp_dlq_para_reprocessar`(500)\"", [220, 0])
code(wf, "Montar mensagens", JS_BQ_LINHAS + r"""
const linhas = linhasBQ($input.first().json);
if (!linhas.length) return [];   // nada para reprocessar: o workflow termina aqui
return [{ json: {
  ids: linhas.map(l => l.evento_id),
  mensagens: linhas.map(l => ({ data: l.data_b64, attributes: { tipo: 'escola_pronta', id_escola: String(l.id_escola || ''), reprocessado: 'sim' } })),
} }];
""", [440, 0])
http(wf, "Publicar no Pub/Sub", "POST", "=https://pubsub.googleapis.com/v1/projects/{{ " + CFG + ".projeto }}/topics/ideb-escolas-prontas:publish",
     [660, 0], "={{ JSON.stringify({ messages: $json.mensagens }) }}")
bq_call(wf, "Registrar reprocessados", "\"CALL `\" + " + CFG + ".projeto + \".\" + " + CFG + ".dataset + \".sp_registrar_dlq_reprocessados`(@ids, @execucao)\"",
        [880, 0], timeout_ms=60000,
        params_expr="[{ name: 'ids', parameterType: { type: 'ARRAY', arrayType: { type: 'STRING' } }, parameterValue: { arrayValues: "
                    "$('Montar mensagens').first().json.ids.map(v => ({ value: v })) } }, { name: 'execucao', parameterType: { type: 'STRING' }, "
                    "parameterValue: { value: String($execution.id) } }]")
code(wf, "Resumo", r"""
const pub = $('Publicar no Pub/Sub').first().json;
const n = $('Montar mensagens').first().json.ids.length;
return [{ json: { etapas: [{ etapa: 'republicar dead letter', status: pub.statusCode === 200 ? 'ok' : 'falha',
  detalhe: pub.statusCode === 200 ? `${n} eventos republicados` : JSON.stringify(pub.body).slice(0, 300) }] } }];
""", [1100, 0])
registrar_execucao(wf, "Registrar execução", "$json.etapas", [1320, 0])
wf.link("A cada 30 minutos", "Configuração")
wf.chain("Executar manualmente", "Configuração", "Token GCP", "Buscar eventos", "Montar mensagens", "Publicar no Pub/Sub",
         "Registrar reprocessados", "Resumo", "Registrar execução")
wf.salvar("06_reprocessar_dead_letter.json")
print("workflows gerados em", OUT)
