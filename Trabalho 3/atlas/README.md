# Atlas do IDEB previsto (produto do Trabalho 3)

## Implantação validada em 30/11/2026

**Serviço:** [Atlas do IDEB previsto](https://atlas-ideb-upzhdqc3wq-uc.a.run.app) · [Arquitetura](https://atlas-ideb-upzhdqc3wq-uc.a.run.app/arquitetura/).

O Atlas foi publicado com **29.638 escolas reais de 2019**. A preparação final `atlas-preparar-l9tfm` terminou com sucesso às 21:43:22 UTC (18:43:22 de Brasília). Na validação dos dados, a diferença máxima entre o recálculo com os pesos e `ML.PREDICT` foi aproximadamente 2,25e-13. Essa conferência é distinta da comparação entre a API TensorFlow e BQML no streaming. [Evidências e relatório](../evidencias/t3/validacao_fluxos_dataflow_2026-11-30.md).

**Demonstração em 01/12:** o painel foi conferido com fonte **BIGQUERY**, indicadores de 58 na última hora e 26 no último minuto, mediana de 100 ms por chamada à API e pontos com borda amarela. A [captura](../evidencias/t3/15_atlas_ao_vivo.png) foi salva e o novo Dataflow foi drenado, terminando com zero workers. Veja o [registro e os limites da medição](../evidencias/t3/validacao_demonstracao_2026-12-01.md).

O painel **Ao vivo** mostra a última hora de eventos. Depois de drenar o Dataflow e passar essa janela, deixar de mostrar pontos recentes é esperado; o mapa histórico permanece disponível.

**HTML corrigido localmente:** a fonte agora se chama `docs/arquitetura/arquitetura_interativa.html`, com cópia externa idêntica e links para `Trabalho%203/` no GitHub. `infra/t3/40_atlas.sh` copia a fonte para `web/arquitetura/index.html` durante o build, mantendo `/arquitetura/`. As 19 verificações locais passaram após a renomeação, incluindo essa rota. **Atualização publicada em 01/12/2026:** a revisão `atlas-ideb-html95c75a0` recebeu inicialmente 100% do tráfego, e o HTML público foi comparado byte a byte com o arquivo do commit `95c75a0`. As seis rotas verificadas responderam HTTP 200. [Registro da implantação e dos links](../evidencias/t3/publicacao_atlas_2026-12-01.md).

**Republicação do WhatsApp em 01/12 às 17:16 de Brasília:** a revisão `atlas-ideb-wa20261201201150` recebe 100% do tráfego. O HTML público está idêntico às duas cópias locais e mostra WhatsApp via Evolution API; seis rotas responderam HTTP 200. [Registro da republicação](../evidencias/t3/publicacao_atlas_whatsapp_2026-12-01.md) e [validação da notificação](../evidencias/t3/validacao_whatsapp_2026-12-01.md).

A POC do mapa virou um serviço de verdade, que é o front-end do requisito "salvar no BigQuery ou disponibilizar para um front-end": o Dataflow grava no BigQuery e o Atlas mostra, a cada 5 segundos, as escolas que acabaram de ser enriquecidas pela API.

```
atlas/
├── app/main.py                 serviço web (FastAPI): página, /api/atlas, /api/escolas/{id}, /api/ao-vivo, /saude
├── preparar/preparar_atlas.py  job: lê o BigQuery e grava atlas.json + atlas_detalhes.json no Cloud Storage
├── web/                        a página (index.html), imagens de satélite (Blue Marble, domínio público) e deck.gl 9.1.14 (MIT)
├── dados_referencia/           sedes dos municípios (IBGE) e malha simplificada das UFs
├── testes/teste_atlas_local.py job + serviço sem GCP, com a semente
└── Dockerfile                  uma imagem para o serviço e para o job
```

## Como os dados chegam ao mapa

1. O workflow 02 do n8n roda `sp_predicoes_lote(2019)` (ML.PREDICT na gold histórica) e depois o job `atlas-preparar`.
2. O job lê os pesos do modelo (`ML.WEIGHTS`, `ML.FEATURE_INFO`), a gold de 2019, a predição em lote e a meta do INEP. Recalcula a predição com os pesos e **aborta se ela divergir do ML.PREDICT em mais de 0,001** (protege contra modelo trocado). Calcula a contribuição de cada família de características, os grupos de escolas parecidas e as ações candidatas do plano de melhoria.
3. Grava `atlas.json` (o que o mapa precisa para abrir) e `atlas_detalhes.json` (contribuições e ações de cada escola) em `gs://BUCKET/atlas/`.
4. O serviço `atlas-ideb` carrega os dois arquivos na partida e confere a cada 5 minutos se há versão nova, sem precisar de novo deploy. O detalhe de uma escola só é baixado quando ela é aberta, o que mantém a abertura rápida com cerca de 30 mil escolas.
5. O botão **Ao vivo** consulta `/api/ao-vivo`, que lê `vw_predicoes_ao_vivo` (última hora de `silver_predicoes_stream`). A resposta é reaproveitada por 5 segundos entre visitantes, para não gerar uma consulta por pessoa.
6. O link **Como funciona** abre `/arquitetura/`, o mapa interativo da arquitetura (`docs/arquitetura/arquitetura_interativa.html`, copiado para `web/arquitetura/` no build). Servido pelo Atlas, o mapa lê `/api/estado` a cada 10 segundos e mostra em cada peça o resultado da última verificação do workflow 03 do n8n e o volume do fluxo da última hora.

## Rodar localmente

```bash
cd atlas
pip install -r requirements-test.txt
python -m testes.teste_atlas_local                                          # 19 verificações
python -m preparar.preparar_atlas --fonte local --saida saida_local          # 3.106 escolas da semente
ATLAS_ORIGEM=saida_local MODO_AO_VIVO=simulado uvicorn app.main:app --port 8080
```

O teste foi repetido em 01/12/2026 em Python 3.12, com as dependências de `requirements-test.txt`: 19 verificações aprovadas. Esse arquivo acrescenta `httpx` para o cliente de testes; a imagem de produção continua usando `requirements.txt`.

`MODO_AO_VIVO=simulado` sorteia escolas do próprio atlas como se estivessem chegando, para ensaiar a interface sem GCP. Em produção o modo é `bigquery`.

## Limitações que devem ser ditas

- **Posição das escolas:** sem a tabela `ref_catalogo_escolas` (Catálogo de Escolas do INEP), cada escola fica perto da sede do município, com um deslocamento fixo. A interface informa quantas estão nessa situação.
- **Custos das ações:** relativos (1 a 4), até integrar SimCAQ e FNDE.
- **Escolas do fluxo:** têm código próprio (UF + 99 + sequência), então aparecem no painel ao vivo, mas não abrem o cartão de uma escola do atlas de 2019.
