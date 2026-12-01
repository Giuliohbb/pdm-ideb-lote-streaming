# Guia da equipe: executar, testar e apresentar o Trabalho 3

**Para Christian, Igor, Giulio e Wallisson.** Este guia opera a implantação existente no GCP. Qualquer integrante com os acessos abaixo pode segui-lo. Foi conferido com o código e os registros disponíveis em **01/12/2026**; sua elaboração não executou novamente os jobs da nuvem. Anote os resultados de cada novo ensaio, sem reutilizar contagens antigas como se fossem atuais.

**Enunciado informado pelo professor:** entrega do PDF com link do GitHub em **02/12/2026, até 23:59**; apresentação em **04/12/2026**; até quatro integrantes e apenas um precisa apresentar. Limite de **10 minutos**: ultrapassar zera o critério Apresentação. Nossa meta é terminar em **9 minutos**. As 20h mencionadas no plano são uma meta interna de entrega, não o prazo oficial.

## 1. O que precisamos provar

| Pedido / avaliação | Ação e evidência da equipe |
|---|---|
| Fluxo em tempo real enriquecido — 35% | Disparar o 01, ver eventos no Pub/Sub, Dataflow chamando `POST /predicao` e linhas novas com `ideb_previsto` no BigQuery/Atlas |
| Orquestração e automação — 25% | Executar workflows reais; mostrar o 02 processando lote/consolidando gold, o 03 verificando saúde e suas agendas publicadas |
| Integração Batch + Streaming + ML | Rodar o 05 no ensaio completo, o 02 após o streaming e conferir as origens `lote_bqml` e `streaming_api` na gold |
| Código e repositório — 30% | Mostrar pipelines, API/contêiner, JSON, SQL, README e arquitetura; explicar lotes HTTP, tentativas e dead letter |
| Apresentação — 10% | Explicar as decisões, mostrar o fluxo em produção e encerrar antes de 10 minutos |

O enunciado pede a solução funcionando ao vivo; não exige instalar a infraestrutura nem executar os seis fluxos dentro dos dez minutos. A estratégia é testar tudo antes e mostrar ao vivo o caminho **01 → Pub/Sub → Dataflow → API → BigQuery/Atlas**, além de **02 e 03**. O 04 prepara/encerra o ambiente; 05 e 06 podem ter suas execuções do ensaio mostradas com a data correta. Vídeo e prints são contingência, não garantia de substituição da demonstração ao vivo exigida.

### Caminhos que vamos percorrer

```mermaid
flowchart LR
  W05[n8n 05] --> B[Bronzes históricas do T1]
  B --> SG[Silvers e gold histórica]
  SG --> ML[BigQuery ML]
  W01[n8n 01] --> P[produtor-ideb]
  P --> PB[Pub/Sub: ideb-bronze-eventos]
  PB --> L[Cloud Run: limpeza-ideb]
  L --> S[Silvers de streaming]
  S --> G[Job contínuo: gold-ideb]
  G --> PE[Pub/Sub: ideb-escolas-prontas]
  PE --> DF[Dataflow: ideb-predicao]
  DF --> API[Cloud Run: POST /predicao]
  API --> SP[Silver de predições]
  SP --> LIVE[Atlas: Ao vivo]
  ML --> GP[Gold de predições]
  SP -->|n8n 02: MERGE| GP
  GP --> AT[Atlas histórico]
  W03[n8n 03] --> OP[Saúde, histórico e WhatsApp]
```

O 05 reconstrói as silvers e a gold do T1 **a partir das bronzes já carregadas**, sem retreinar o modelo. O mapa histórico do Atlas usa dados em lote; o painel **Ao vivo** lê o streaming. Abrir apenas o mapa histórico não demonstra inferência em tempo real.

## 2. Acessos e preparação de cada integrante

| Recurso | Como acessar / conferir |
|---|---|
| Repositório | [GitHub da equipe](https://github.com/Giuliohbb/pdm-ideb-lote-streaming), pasta `Trabalho 3` |
| GCP | [Console do projeto](https://console.cloud.google.com/home/dashboard?project=platinum-avenue-505512-t5), com sua própria conta autorizada |
| BigQuery | Projeto `platinum-avenue-505512-t5`, dataset `trabalho_pdm`, localização **US** |
| Cloud Run / Dataflow | Região **us-central1** |
| n8n | VM `n8n-ideb`, zona **us-central1-a**, acesso por túnel IAP e login próprio no n8n |
| Atlas público | [Mapa](https://atlas-ideb-upzhdqc3wq-uc.a.run.app/) e [arquitetura](https://atlas-ideb-upzhdqc3wq-uc.a.run.app/arquitetura/) |
| API pública | [Contrato REST](https://api-ideb-upzhdqc3wq-uc.a.run.app/docs) e [saúde](https://api-ideb-upzhdqc3wq-uc.a.run.app/saude) |

Antes do primeiro ensaio, o responsável pelo projeto deve conferir que cada operador consegue **consultar BigQuery, ver serviços/jobs/logs, abrir SSH por IAP e administrar as execuções que vai iniciar/encerrar**. Login no GCP e login no n8n são acessos diferentes. Não compartilhem senha nem chave da API em documentos. Se houver 403/Permission denied, guardem o nome da operação recusada e resolvam o acesso antes do dia; este guia não concede permissões.

**Um operador por vez no ambiente compartilhado.** Combinem a janela do ensaio para não disparar produtores, reconstruir lote ou drenar o job de outro colega. Os fluxos agendados continuam operando; anotem o ID de cada execução manual para distingui-la das agendas.

### Cloud Shell e código

No Console, clique no ícone **Ativar Cloud Shell**. Na primeira utilização, clone:

```bash
gcloud config set project platinum-avenue-505512-t5
git clone https://github.com/Giuliohbb/pdm-ideb-lote-streaming.git
cd 'pdm-ideb-lote-streaming/Trabalho 3'
```

Se o clone já existe, entre nele e use `git status --short`; com a cópia limpa, faça `git pull --ff-only` e entre em `Trabalho 3`. Não apague alterações locais para atualizar. Confiram `git log -1 --oneline` e usem a mesma revisão da equipe. **Este guia e as mudanças mais recentes só estarão no clone dos colegas depois do próximo push.**

### Abrir n8n sem reinstalar

No terminal A, dentro de `Trabalho 3`:

```bash
PORTA_LOCAL=8080 bash infra/t3/50_vm_n8n.sh tunel
```

Mantenha esse terminal aberto. Clique em **Visualização na web → Alterar porta → 8080** e entre no n8n. Cada colega abre seu próprio túnel: o endereço `cloudshell.dev` da sessão de outra pessoa não é o endereço público do n8n.

Se a VM estiver parada, confirme no Compute Engine e execute `bash infra/t3/50_vm_n8n.sh ligar` antes do túnel. Abra um **terminal B** para os demais comandos. Não use `50_vm_n8n.sh` sem argumento: isso reprovisiona/importa fluxos e pode substituir a configuração editada na interface. Não importem os JSON apenas para ensaiar; os seis fluxos já estão na VM. Para outra instalação, sigam a [configuração de credenciais e ambiente](../orquestracao/README.md#editar-um-workflow).

## 3. Ensaio completo: ordem e critérios de conclusão

Reservem inicialmente **45–60 minutos**, como margem de planejamento, não como duração já medida. Primeiro ensaiem sem cronômetro; depois façam duas passagens do roteiro ao vivo em até nove minutos.

**Sequência:** acessos → 05 → 04 iniciar → 01 → conferir streaming → 06 → 02 → 03 → evidências → encerrar. O 05 refaz tabelas históricas; aguardem seu término antes do 02. Não executem scripts de treinamento, implantação ou limpeza para repetir o ensaio.

### A. Conferir a base e refazer o batch — fluxo 05

1. Abra o Atlas e a saúde da API. Esperado: páginas disponíveis; Atlas `/saude` com `status=ok` e `modo_ao_vivo=bigquery`.
2. No BigQuery, expanda `trabalho_pdm`: as bronzes históricas, o modelo `modelo_ideb` e os procedimentos `sp_lote_silver_gold`/`sp_predicoes_lote` devem existir. Se faltarem, pare e consulte o responsável pela implantação; este não é o roteiro de criação de um projeto vazio.
3. No n8n, abra **05 · Pipeline em lote do Trabalho 1 (sob demanda)** e clique **Execute workflow / Executar workflow**, no fluxo inteiro.
4. Aguarde `Consultar job` chegar a `DONE`; confira ausência de `status.errorResult`, o nó `Predições do lote` e as etapas em `Resumo`. `DONE` sozinho não significa sucesso se houver `errorResult`.
5. No BigQuery, confira `gold_ideb_features` e a origem `lote_bqml` em `gold_predicoes_ideb`. Use a consulta 8 de [sql/11](../sql/11_consultas_finais.sql). Anote o ID da execução do 05.

**Passou quando:** o job BigQuery terminou sem erro, as etapas do resumo não têm falha e há predições históricas. As **29.638 escolas de 2019** são referência da validação anterior, não uma contagem a presumir sem consultar. O modelo existente é reutilizado; não execute treinamento ao vivo.

### B. Iniciar Dataflow — fluxo 04

1. Abra **04 · Ligar ou drenar o Dataflow**.
2. Abra o nó que contém `acao`: no JSON seu nome é **Ação**; na interface pode ter sido renomeado para **Parâmetros**. Defina `acao = iniciar`.
3. Volte ao canvas e execute o fluxo inteiro. Anote o nome `ideb-predicao-...` e o ID do job retornado.
4. No Console → **Dataflow → Jobs**, selecione a região `us-central1` e abra esse job. Aguarde **Running**, worker disponível e grafo carregado. O lançamento pode levar vários minutos.
5. Se o fluxo disser que já existe job ativo, use esse job após confirmar com o colega que o iniciou. Se houver um job drenando, aguarde terminar antes de lançar outro.

**Passou quando:** Dataflow está Running; `Lançar Flex Template` verde apenas comprova que a solicitação foi aceita. Para consultar pelo terminal B:

```bash
bash infra/t3/30_dataflow.sh status
```

### C. Disparar eventos reais — fluxo 01

1. No BigQuery, execute `SELECT CURRENT_TIMESTAMP() AS inicio_utc;` **antes de clicar em executar**. Copie o timestamp e o nome do Dataflow para as [consultas do ensaio](../evidencias/t3/consultas_ensaio_equipe.sql). Não atualize esse início a cada consulta.
2. Abra **01 · Gerar eventos e acompanhar o fluxo**, nó **Parâmetros**:

   | Campo | Valor para o replay já validado |
   |---|---:|
   | `escolas` | `50` |
   | `pular_escolas` | `0` |
   | `total_escolas_fluxo` | `2000` |
   | `taxa` | `40` |

3. Execute o fluxo inteiro. Ele verifica/inicia `gold-ideb`, confere Dataflow, dispara `produtor-ideb` e espera 90 s antes da consulta de predições.
4. No Console → **Cloud Run → Jobs → produtor-ideb → Execuções**, abra a execução iniciada agora. Confirme que terminou com sucesso. Registre seu nome. Confira também `gold-ideb`: deve haver uma execução contínua ativa enquanto os dados são consolidados.
5. Aguarde os ciclos da gold e o consumo do Dataflow. Não clique várias vezes porque o painel ainda não atualizou.

**Atenção ao replay:** as 2.000 escolas do conjunto já foram enviadas. `pular_escolas=-1` tenta avançar automaticamente e pode indicar conjunto esgotado; use o replay explícito, sem zerar tabelas. Cinquenta escolas geram várias mensagens e podem produzir versões intermediárias: não esperem exatamente 50 predições. Reenviar dados idênticos pode não alterar a versão final da gold; por isso a comprovação precisa de timestamps recentes e do caminho abaixo. Se não houver eventos novos em `ideb-escolas-prontas`, investiguem em vez de apresentar dados do aquecimento como novos.

**O verde do 01 não fecha o teste:** seu resumo conta os últimos cinco minutos e pode incluir aquecimento. Ele também não espera a conclusão definitiva do produtor. O critério de aprovação é o passo D.

### D. Provar Pub/Sub → Dataflow → HTTP → resultado

Abra [consultas_ensaio_equipe.sql](../evidencias/t3/consultas_ensaio_equipe.sql), preencha `inicio` com o timestamp UTC e `rotulo_dataflow` com o nome anotado, e execute no BigQuery como script. Na primeira declaração, substitua `NULL` por `TIMESTAMP('valor UTC copiado')`; na segunda, coloque o nome entre as aspas vazias. Os campos vazios bloqueiam a execução para evitar uma medição sem recorte. Cada SELECT produz uma aba de resultados.

| Conferência | Resultado esperado |
|---|---|
| SQL A: movimento por etapa | Novos registros nas etapas da ingestão e predições deste Dataflow; quantidades não precisam ser iguais |
| SQL B: vínculo evento → predição | Linhas com o mesmo `evento_id` na bronze de escolas prontas e na silver, timestamps do ensaio e `ideb_previsto` preenchido |
| Dataflow → grafo | Etapa **ChamarApiCloudRun** presente no job em execução |
| Dataflow → métricas | Aumento de `chamadas_api` e `predicoes_ok` durante a rodada; conferir também `eventos_lidos`, `eventos_dead_letter`, latência e tamanho do lote |
| Cloud Run → `api-ideb` → Logs | Requisições **POST /predicao** no intervalo anotado; não confundir com GET `/saude` do monitoramento |
| SQL C: cobertura atual | `sem_predicao = 0` após estabilização; se houver faltantes, identificar as versões antes de concluir |
| SQL D: métricas | Pelo menos uma predição recente; latência HTTP distinta do tempo desde a gold |
| Atlas → **Ao vivo** | Fonte **BIGQUERY**, pontos/horários recentes; passe o mouse sobre uma escola para mostrar a predição |

A correlação de nome do job, janela de tempo, IDs dos eventos, contadores e logs sustenta que a inferência ocorreu no processamento. `/saude` verde e uma tabela com dados antigos, isoladamente, não provam isso.

A janela do Atlas é de uma hora e pode conter dados do aquecimento. Para provar a rodada atual, use principalmente o SQL B com o início anotado. O parâmetro `rotulo_execucao` identifica o job Dataflow, não cada clique no n8n. Evitem rodadas concorrentes, pois timestamps não substituem um identificador de execução propagado por todo o pipeline.

Se quiserem comparar os motores de inferência, executem também a comparação direta com `ML.PREDICT` em [consultas_validacao_gcp.sql](../evidencias/t3/consultas_validacao_gcp.sql). Confiram primeiro a cobertura no SQL C: zero divergências em um JOIN vazio não comprova equivalência. Essa diferença mede concordância API × BQML, não acurácia frente ao IDEB real.

### E. Conferir reprocessamento — fluxo 06

1. Rode o SQL G: veja se existem pendências `api_indisponivel`.
2. Abra **06 · Reprocessar a dead letter** e execute o fluxo inteiro.
3. Com fila vazia, terminar sem itens em `Montar mensagens` é esperado; pode não haver linha em `ops_execucoes`. Registre **fila vazia**, não “recuperou uma falha”.
4. Com pendências, anote os `evento_id`, confira `Publicar no Pub/Sub`, `ops_dlq_reprocessados` e a chegada de predições para esses IDs na silver. O registro de reprocessamento comprova republicação; a predição posterior comprova recuperação.

Não derrubem a API para demonstrar isso. O [teste anterior](../evidencias/t3/validacao_fluxos_dataflow_2026-11-30.md) usou uma entrada identificada como simulação de indisponibilidade. O apêndice permite repetir esse cenário separadamente, caso a equipe queira testar o ramo com itens.

### F. Consolidar lote + streaming e atualizar o Atlas — fluxo 02

1. Espere o produtor terminar e o streaming estabilizar (passo D). Abra **02 · Lote diário: predições, gold e Atlas** e execute o fluxo inteiro.
2. Confira `Predições do lote (BigQuery ML)`, `Consolidar gold de predições`, `Checagens de qualidade` e `Resumo`. Leia o corpo das respostas; HTTP 200 não basta se o job ainda não terminou ou houver erro.
3. No Console → **Cloud Run → Jobs → atlas-preparar → Execuções**, abra a execução iniciada agora e aguarde sucesso. O fluxo 02 apenas dispara esse job; o n8n verde não comprova que o Atlas terminou de preparar os dados.
4. Rode o SQL E: devem aparecer `lote_bqml` e `streaming_api`; `ausentes_na_gold` e `divergentes_na_gold` devem ser zero depois da consolidação.
5. Abra [saúde do Atlas](https://atlas-ideb-upzhdqc3wq-uc.a.run.app/saude). Confira `atlas_gerado_em` atualizado, `status=ok` e `modo_ao_vivo=bigquery`. A recarga depende de `RECARGA_S` (padrão do código: 300 s); atualizar só a página do navegador não força a recarga do servidor.
6. No mapa histórico, abra a escola `41131215`, abas **Por que** e **Plano de melhoria**, e confira o painel Ao vivo separadamente.

**Passou quando:** lote e MERGE sem falha, gold consistente, job `atlas-preparar` concluído e novo arquivo carregado pelo Atlas. Chamadas/checagens do 02 podem acionar WhatsApp se detectarem problema. Este ensaio testa o pipeline; não é necessário forçar outra mensagem de teste do 02 — esse envio real não foi retestado por decisão do usuário.

### G. Provar monitoramento e agenda — fluxo 03

1. Abra **03 · Saúde dos serviços e alertas (a cada 5 min)** e execute o fluxo inteiro.
2. Confira `Avaliar saúde`: API, serviços, jobs, Dataflow e BigQuery. Leia `linhas`, `falhas` e `alertas`.
3. Rode o SQL F e encontre os registros novos em `ops_saude_servicos`, com o ID da execução do 03.
4. Na interface, confira que 02/03/06 estão publicados. Mostre os gatilhos: 02 diário às 3h, 03 a cada 5 min e 06 a cada 30 min; confira o fuso configurado no n8n antes de interpretar o horário diário. Durante o ensaio, observe uma execução agendada do 03 com outro ID, sem clicar novamente.

**Passou quando:** verificações recentes gravadas e agenda funcional. O fluxo 03 envia WhatsApp quando há status `falha`; alertas isolados não necessariamente enviam mensagem. O 02 alerta se qualquer etapa/checagem não for `ok`. `JANELA_DEMO=nao` e `AUTO_REMEDIAR=nao` permanecem como no estado documentado; não é preciso ativar autorremediação para cumprir a proposta. Fora da demonstração, Dataflow parado é um alerta esperado e gold parada pode ser `ok`; uma execução que realmente falhou precisa ser investigada.

O envio controlado de WhatsApp do 03 foi recebido e confirmado em 01/12. Não apresentem esse teste como indisponibilidade real nem como validação de autorremediação. Não exibam a credencial ou o destinatário no projetor.

## 4. O que fazer ao vivo em até dez minutos

**Antes de começar o relógio:** deixem o Dataflow Running, façam aquecimento do caminho completo, confirmem produtor concluído e escolham/ensaiem o replay que será usado. O 05 e uma rodada completa do 02 já devem ter sido validados. Deixem o terminal do túnel aberto e as abas organizadas. Anotem um **novo início UTC** imediatamente antes do disparo ao vivo.

| Tempo-alvo | Ação |
|---|---|
| 0:00–0:45 | PDF: problema, dados e objetivo |
| 0:45–1:30 | Arquitetura: dois caminhos e onde o Dataflow chama a API |
| 1:30–2:00 | n8n 01: mostrar parâmetros e disparar eventos agora |
| 2:00–3:15 | Dataflow: grafo, etapa HTTP e contadores; logs de POST na API |
| 3:15–4:15 | Atlas Ao vivo + SQL B: evento e predição com timestamps da rodada |
| 4:15–5:00 | Confirmar produtor e resumo do 01; SQL D com métricas atuais |
| 5:00–6:00 | n8n 02: executar lote/consolidação; mostrar `ML.PREDICT`, MERGE e início de `atlas-preparar` |
| 6:00–7:00 | n8n 03: executar saúde, mostrar registros recentes e agenda publicada |
| 7:00–8:00 | Gold com duas origens e estado do 02/job Atlas; mostrar execução anterior do 05 com data explícita |
| 8:00–9:00 | PDF: erros/retries/DLQ, limites, GitHub e fechamento |

Esta é uma **proposta a cronometrar**, não um tempo já validado. Se o 02 ou `atlas-preparar` ainda estiver executando, digam isso, mostrem a última execução concluída do ensaio como histórica e registrem a conclusão após a fala. Não chamem um disparo aceito de job concluído. Se o streaming novo não chegar a tempo, mostrem o diagnóstico e a contingência identificada; não atribuam os pontos do aquecimento ao clique atual.

Cortem primeiro explicação detalhada de escola/plano e comparação BQML; preservem o disparo ao vivo, Dataflow/HTTP, resultado recente e workflow funcional. Não construam imagens nem iniciem workers a frio durante a fala. Usem o [roteiro de apoio](ROTEIRO_APRESENTACAO.md).

## 5. Encerrar sem deixar processamento contínuo

Fechar o navegador ou o túnel não encerra Dataflow nem jobs. O `90_desligar.sh pausar` **não cancela o job contínuo da gold** e também desliga a VM do n8n; não o usem como único encerramento do ensaio.

1. Não disparem novos produtores; confirmem `produtor-ideb` concluído. Esperem a fila ser consumida, as predições chegarem e a cobertura do SQL C estabilizar; confiram backlog na assinatura `sub-escolas-prontas-dataflow` e os logs da gold. Se ainda houver dados pendentes, investiguem antes de encerrar.
2. No **Cloud Run → Jobs → gold-ideb → Execuções**, selecionem a execução **ativa deste ensaio**, anotem seu nome e cancelem. Confirmem estado **Cancelada** e **zero tarefas em execução**. Não reutilizem o nome antigo `gold-ideb-9xqjj`.
3. No 04, definam `acao = drenar` e executem. No Dataflow, aguardem **Drained** e **zero workers**. Sucesso do 04 é apenas solicitação aceita; **Draining** ainda não é encerramento.
4. Confiram `atlas-preparar` concluído. Executem o 03 se precisarem registrar o estado final; alertas de Dataflow parado são esperados com a configuração fora da demonstração.
5. Restaurem no 01 `escolas=50`, `pular_escolas=-1`, `total_escolas_fluxo=2000`, `taxa=40`, e no 04 `acao=iniciar`, para ninguém executar um drain por engano. Na próxima demonstração, voltem explicitamente ao replay. Salvem conforme a interface e reabram os nós para conferir os valores persistidos.
6. Mantenham a VM n8n ligada até o período combinado pela equipe. Não executem `zerar`, `remover`, `limpar_ambiente.sh` ou exclusões de tabelas para ensaiar. Encerrar completamente a infraestrutura após a entrega/apresentação é outra operação.

Se a interface do n8n cair, o terminal B pode solicitar drain com `bash infra/t3/30_dataflow.sh drenar`; depois, consultem `status` e confirmem zero workers no Console. O cancelamento da gold continua sendo uma etapa separada.

## 6. Diagnóstico rápido

| Sintoma | Próximo passo |
|---|---|
| Preview diz “Couldn't connect … port 8080” | Conferir VM ligada e terminal A com túnel ativo; reabrir `tunel` e selecionar porta 8080. Não reinstalar n8n |
| n8n acessível só para um colega | Conferir acesso GCP/IAP, túnel próprio e conta n8n do colega |
| 01 diz “2.000 escolas já foram publicadas” | Usar `pular_escolas=0`; não seguir a alternativa de zerar tabelas exibida na mensagem antiga |
| 01 verde, sem dados novos | Conferir conclusão do produtor, silvers/limpeza, logs e ciclos da gold; depois `ideb-escolas-prontas` e Dataflow. Reconsultar com início fixo |
| Bronze crua cresce, escolas prontas não | Conferir `limpeza-ideb`, auditoria, completude das fontes e job gold; replay idêntico pode não mudar versão |
| Escolas prontas crescem, predições não | Conferir job correto, assinatura/backlog, etapa HTTP, logs da API e DLQ |
| Atlas vazio, SQL B tem predições | Conferir modo BIGQUERY, horário/janela e endpoint Ao vivo; mostrar BigQuery como saída analítica válida |
| 02 verde, mapa ainda antigo | Aguardar execução `atlas-preparar` e recarga; verificar `atlas_gerado_em` |
| 03 verde, componentes com falha | Verde significa execução do monitor; ler os status de negócio e investigar a falha |
| 06 termina sem itens | Conferir `vw_dlq_pendente`; fila vazia é caminho esperado |
| WhatsApp falha após importar | Conferir URL completa, destinatário e credencial Header Auth; ver [orquestração](../orquestracao/README.md), sem expor segredo |
| 403 / Permission denied | Conferir conta/projeto e operação recusada com o responsável pelos acessos |
| Dataflow ainda Draining | Acompanhar progresso e workers; não afirmar que parou nem iniciar outro job sobre a mesma assinatura |

## 7. Registro para cada colega preencher

Copiem esta ficha para um arquivo datado em `evidencias/t3/`, por exemplo `ensaio_2026-12-03_nome.md`. Não sobrescrevam os resultados de novembro/dezembro já registrados.

| Campo | Preencher com o resultado observado |
|---|---|
| Operador, data e revisão Git | |
| Início UTC e fim | |
| Dataflow: nome e ID | |
| n8n: IDs de 05, 04 iniciar, 01, 06, 02, 03, 04 drenar | |
| Execuções do produtor, gold e Atlas | |
| Produtor concluído / gold ativa durante processamento | |
| SQL B: evento de exemplo e predição da rodada | |
| Chamadas HTTP / métricas e horário | |
| SQL C: versões atuais / sem predição | |
| SQL E: origens / ausentes / divergentes | |
| Atlas: modo / arquivo gerado em / pontos atuais | |
| 06: fila vazia ou IDs efetivamente recuperados | |
| 03: ID manual, ID agendado, falhas/alertas explicados | |
| Tempo de apresentação e cortes necessários | |
| Encerramento: gold cancelada, zero tarefas; Dataflow Drained, zero workers | |
| Problemas, evidências e pendências | |

**Pronto para apresentar quando:** cada operador conseguiu abrir os acessos; uma rodada completa passou com evidência recente; batch e streaming estão integrados; duas passagens da fala terminaram em até nove minutos; PDF/GitHub abrem no computador da apresentação; encerramento foi conferido. Os [15 prints](../evidencias/t3/LEIAME.md) e os resultados de 30/11/01/12 são referências históricas, não substituem a ficha do ensaio novo.

## Apêndice: testar o 06 com uma pendência controlada

Opcional, fora dos dez minutos e combinado com os colegas. Exige Dataflow Running e API saudável. **Escreve uma linha de teste identificada na DLQ**, sem derrubar a API; o 06 publicará uma mensagem real e poderá consolidar essa predição posteriormente. A agenda do 06 pode consumir a entrada antes do disparo manual: confira o ID da execução que a processou.

No BigQuery, execute o bloco uma única vez e copie o `evento_teste` retornado:

```sql
DECLARE evento_teste STRING DEFAULT CONCAT('ensaio-t3-retry-', GENERATE_UUID());
DECLARE payload_base JSON DEFAULT (
  SELECT SAFE.PARSE_JSON(data)
  FROM `platinum-avenue-505512-t5.trabalho_pdm.bronze_eventos_escolas_prontas`
  WHERE JSON_VALUE(data, '$.tipo') = 'escola_pronta'
    AND JSON_QUERY(data, '$.escola') IS NOT NULL
    AND JSON_VALUE(data, '$.evento_id') IN (
      SELECT evento_id FROM `platinum-avenue-505512-t5.trabalho_pdm.vw_predicoes_dedup`
    )
  ORDER BY publish_time DESC LIMIT 1
);
ASSERT payload_base IS NOT NULL AS 'Não há evento base já previsto; conclua primeiro o streaming';
INSERT INTO `platinum-avenue-505512-t5.trabalho_pdm.dlq_predicoes_stream`
  (evento_id, id_escola, motivo, detalhe, payload, tentativas, registrado_em)
VALUES (
  evento_teste, JSON_VALUE(payload_base, '$.id_escola'), 'api_indisponivel',
  'ENSAIO CONTROLADO: entrada sintética; API não foi derrubada',
  TO_JSON_STRING(JSON_SET(payload_base, '$.evento_id', evento_teste,
                        '$.origem', 'ensaio-controlado-equipe')),
  0, CURRENT_TIMESTAMP()
);
SELECT evento_teste;
```

Execute o 06. Substitua `ID_COPIADO` abaixo pelo valor devolvido:

```sql
SELECT * FROM `platinum-avenue-505512-t5.trabalho_pdm.ops_dlq_reprocessados`
WHERE evento_id = 'ID_COPIADO';
SELECT evento_id, ideb_previsto, processado_em, rotulo_execucao, origem_evento
FROM `platinum-avenue-505512-t5.trabalho_pdm.silver_predicoes_stream`
WHERE evento_id = 'ID_COPIADO';
SELECT * FROM `platinum-avenue-505512-t5.trabalho_pdm.vw_dlq_pendente`
WHERE evento_id = 'ID_COPIADO';
```

Passou quando há registro de republicação, predição posterior e nenhuma pendência para esse ID. A linha original da DLQ permanece como histórico. Se houve republicação mas não predição, investiguem o Dataflow: não reinserir automaticamente nem apagar a auditoria para “tentar de novo”. Rotulem a evidência como **recuperação de entrada controlada**, nunca como falha real de disponibilidade. As consultas foram revisadas contra os esquemas e o código do repositório, mas não executadas no BigQuery durante a redação. O cenário do apêndice precisa de execução e registro no próximo ensaio.

Referência de sintaxe do apêndice: [funções JSON do GoogleSQL](https://docs.cloud.google.com/bigquery/docs/reference/standard-sql/json_functions).
