# Notas da implantação e validação

## Trabalho 3 — implantação e validação de 30/11/2026

O T3 reutiliza a API v2 e o modelo do Trabalho 2, sem retreinamento ou sobrescrita do artefato. Projeto `platinum-avenue-505512-t5`, região `us-central1`, dataset `trabalho_pdm` em `US`.

- **n8n:** VM `n8n-ideb` (`e2-small`, Debian 12, zona `us-central1-a`), Docker n8n 2.46.4, volume persistente `vm_n8n_dados`, autenticação via metadata server. Conta de dono criada; seis workflows executados; 02/03/06 publicados. Painel por SSH sobre IAP, sem exposição pública, embora a VM tenha IP externo.
- **Dataflow:** Flex Template construído e executado; job `2026-11-30_13_30_25-15992760489537240360`, estado final `JOB_STATE_DRAINED` às 18:44:13 de Brasília. Resultado: 1.963 predições de eventos distintos, 88 janelas, maior lote 50, p50 HTTP 79,29 ms.
- **Consistência:** 1.825 versões atuais da gold comparadas diretamente com `ML.PREDICT`; diferença máxima 5,63847864398781e-7 e nenhuma acima de 0,001. A gold de predições tem 1.825 linhas `streaming_api` e 29.638 `lote_bqml`.
- **Lote:** workflow 05 reexecutou silvers/gold e inferência; contagens de 2013/2015/2019 preservadas. Não executou treino do modelo.
- **Atlas:** [serviço publicado](https://atlas-ideb-upzhdqc3wq-uc.a.run.app) com 29.638 escolas; preparação final `atlas-preparar-l9tfm` concluída. As duas cópias de `arquitetura_interativa.html` foram sincronizadas e seus links corrigidos; essa atualização foi posteriormente publicada em 01/12, conforme o [registro da publicação](../evidencias/t3/publicacao_atlas_2026-12-01.md).

### Correções verificadas no ambiente real

| Problema | Correção e comprovação |
|---|---|
| `LIMIT` com variável local no procedimento de DLQ | SQL dinâmico com `EXECUTE IMMEDIATE`, `LIMIT @limite` e `USING`; fluxo 06 executado com sucesso |
| Cloud Build antigo não extraía as camadas da imagem Beam | canal de worker `2026.09` no script 30; build concluído |
| Launcher Python 3.12 sem `setuptools` após instalação isolada | instalar `build`, `setuptools`, `wheel` e construir o pacote durante o build; lançamento real aprovado |
| Lançamento Flex tentava usar bucket padrão sem permissões | `stagingLocation` explícito no workflow 04; início e drenagem validados |
| `SQLITE_BUSY` na importação do n8n | parar serviço, importar/publicar com `compose run --rm -T --no-deps`, depois subir; seis workflows importados |
| `UNIQUE constraint failed: tag_entity.name` | IDs determinísticos compartilhados das etiquetas no gerador e nos JSON |
| stdin/TTY na execução remota | SSH com `-n` e CLI com `-T` |
| Preview do Cloud Shell sem backend | encaminhamento SSH persistente sobre IAP com keepalive; painel e endpoints de prontidão voltaram a responder |
| Restauração de `/etc/hosts` em teste Docker | escrever no arquivo existente com `cat`, preservando o bind mount; teste isolado aprovado |

Build do Dataflow: `b3e88896-2284-47e4-8eae-675ef139ed66`, imagem `ideb-dataflow:3.0.0`, digest `sha256:7c78588311ae93e18fd896240e8373be8509bc6c0a1b678ab0661d9e19b0c451`.

### Limites e estado ao encerrar

A API real não foi derrubada. A DLQ teve dois erros publicados via Pub/Sub (JSON e contrato) e uma entrada controlada de indisponibilidade, posteriormente republicada e prevista. O total de 1.963 eventos inclui versões intermediárias; não representa escolas únicas. Naquela data, o canal externo de alertas ainda não estava configurado; `JANELA_DEMO=nao` e `AUTO_REMEDIAR=nao`.

Dataflow drenado, job contínuo da gold cancelado e VM do n8n mantida ligada por decisão da equipe. Os padrões de 01/04 foram restaurados (`pular_escolas=-1`, `acao=iniciar`). Um novo ensaio com o conjunto atual requer replay explícito (`pular_escolas=0`), sem necessidade de zerar tabelas. A atualização documental não fez deploy, commit ou push.

Fontes: [relatório detalhado](../evidencias/t3/validacao_fluxos_dataflow_2026-11-30.md), [índice dos arquivos](../evidencias/t3/LEIAME.md), [consultas](../evidencias/t3/consultas_validacao_gcp.sql), [registro de implantação n8n](../evidencias/t3/n8n_implantacao_2026-11-30.txt).

---

## Atualização de 01/12/2026

Após a demonstração, o usuário configurou WhatsApp via Evolution API nos fluxos 02/03. O envio de teste do 03 foi aceito pela API e recebido no celular, conforme confirmação do usuário. O 02 não foi retestado por decisão do usuário. Os dados temporários foram removidos, sem reiniciar Dataflow/gold. [Registro do WhatsApp](../evidencias/t3/validacao_whatsapp_2026-12-01.md). Os JSON/gerador foram sincronizados e o HTML foi republicado na revisão `atlas-ideb-wa20261201201150`, com seis rotas HTTP 200. [Registro da republicação](../evidencias/t3/publicacao_atlas_whatsapp_2026-12-01.md).

Após o commit `95c75a0`, o HTML corrigido foi publicado no Atlas. Foram coletados 15 prints e realizado um novo replay de 50 escolas. O job `ideb-predicao-202612011807` foi drenado até **Drained, zero workers**; a execução contínua `gold-ideb-9xqjj` foi cancelada separadamente, com **zero tarefas em execução**. Os padrões salvos de 01/04 após essa demonstração ainda precisam ser conferidos; a restauração descrita acima pertence a 30/11.

Veja o [histórico consolidado](HISTORICO_TRABALHO3.md), a [publicação do Atlas](../evidencias/t3/publicacao_atlas_2026-12-01.md), o [registro da demonstração](../evidencias/t3/validacao_demonstracao_2026-12-01.md) e o [índice dos 15 prints](../evidencias/t3/LEIAME.md#as-15-capturas-para-a-entrega). Os registros posteriores e imagens estão reunidos nesta revisão local, aguardando push; PDF, envio e ensaio permanecem pendentes.

---

## Histórico do Trabalho 2 — modelo v2 e validações anteriores

As seções abaixo preservam o diagnóstico e as contagens da validação do T2. A bronze de 69.078 registros e os demais totais históricos não são uma nova medição após o replay do T3. O ensaio cronometrado do T3 permanece pendente.

## Ambiente
- Projeto: platinum-avenue-505512-t5
- Dataset: trabalho_pdm
- Região dos serviços: us-central1
- API: https://api-ideb-1071424267162.us-central1.run.app
- Documentação interativa: https://api-ideb-1071424267162.us-central1.run.app/docs
- Modelo servido: v2, backend TensorFlow SavedModel no Cloud Run.
- Modelo registrado no Vertex AI: 9113764471460855808, versão 2.
- O endpoint opcional de predição do Vertex AI não foi implantado.

## Correções realizadas
1. Leitura dos arquivos SQL pela entrada padrão do comando bq,
   evitando interpretar comentários iniciais como opções.
2. Uso do caminho completo do modelo em --parent-model no registro
   de novas versões no Vertex AI.
3. Reordenação de dois blocos de pesos no SavedModel exportado:
   tipo_localizacao_diferenciada antes de tipo_localizacao.

A terceira correção foi específica ao artefato v1 diagnosticado.
O modelo original foi preservado e a cópia corrigida publicada como v2.
Não houve novo treinamento nem alteração do modelo no BigQuery ML.

## Procedimento de reprodução da correção
O script modelo/corrigir_exportacao_v2.py recebe uma pasta contendo
modelo/ e metadados_modelo.json. A pasta diagnostico/ não é versionada;
baixe o artefato v1 do Cloud Storage antes:

    gcloud storage cp -r gs://platinum-avenue-505512-t5-modelos-ideb/modelo_ideb/v1 diagnostico/

 Ele verifica a versão, o formato
e os pesos esperados antes de criar uma cópia corrigida.

Exemplo, a partir da raiz do projeto, com o ambiente virtual ativo:

    python modelo/corrigir_exportacao_v2.py \
      --origem diagnostico/v1 \
      --destino diagnostico/v2_reproduzida \
      --uri-artefato gs://platinum-avenue-505512-t5-modelos-ideb/modelo_ideb/v2/modelo

O destino deve ser uma pasta nova. Esse comando não publica o modelo.
Toda cópia reproduzida deve ser validada contra o BigQuery ML antes
de ser publicada. O arquivo do script teve a sintaxe verificada;
a correção equivalente executada durante o diagnóstico foi validada
nos conjuntos descritos abaixo.

Não executar registrar_modelo.sh sobre a v2 corrigida sem revisar
o fluxo: o script original de exportação regenera os metadados e
pode sobrescrever o registro da correção.

## Validação
- Cópia corrigida: 10.000 registros de 2019 e 17 do streaming
  dentro da tolerância de 0,001.
- API v2: validação em lote aprovada na amostra de 300 registros.
- API v2: 1.825 de 1.825 escolas do streaming dentro da tolerância.
- Diferença máxima API x BigQuery ML no streaming: 5,64e-7.
- Bronze: 69.078 registros.
- Auditoria: 69.078 registros.
- Gold streaming: 1.825 registros.
- Predições streaming: 1.825 registros.

Os resultados detalhados estão na pasta evidencias/.

## Interpretação correta das métricas
Os valores abaixo correspondem a avaliações diferentes:

| Avaliação | MAE | R² |
|---|---:|---:|
| Interna do modelo, ML.EVALUATE sem fornecer dados | 0,4669 | 0,5316 |
| Dados de 2019 fornecidos explicitamente | 0,5579 | 0,3762 |
| Escolas do fluxo simulado | 0,5420 | 0,4492 |

Retificação: os valores aproximados MAE 0,467 e R² 0,532 são da
avaliação interna do modelo, não da avaliação explícita de 2019.

A concordância API x BigQuery verifica a reprodução das previsões.
Ela não significa ausência de erro em relação ao IDEB observado.

## Dados e ensaio
Os dados do streaming são simulados a partir de dados de 2019,
com alterações e ano marcado como 2023. Não são observações reais
coletadas em 2023, nem um conjunto independente de generalização.

O envio foi realizado em duas etapas: 20 escolas no teste inicial
e as 1.980 restantes depois, totalizando 69.078 mensagens.
Isso adapta o roteiro de envio do manual. O ensaio cronometrado
da apresentação ainda deve ser realizado pela equipe.
