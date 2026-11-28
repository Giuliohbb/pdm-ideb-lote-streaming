# Atlas do IDEB previsto (produto do Trabalho 3)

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
6. O link **Como funciona** abre `/arquitetura/`, o mapa interativo da arquitetura (`docs/arquitetura/index.html`, copiado para `web/arquitetura/` no build). Servido pelo Atlas, o mapa lê `/api/estado` a cada 10 segundos e mostra em cada peça o resultado da última verificação do workflow 03 do n8n e o volume do fluxo da última hora.

## Rodar localmente

```bash
cd atlas
pip install -r requirements.txt
python -m testes.teste_atlas_local                                          # 19 verificações
python -m preparar.preparar_atlas --fonte local --saida saida_local          # 3.106 escolas da semente
ATLAS_ORIGEM=saida_local MODO_AO_VIVO=simulado uvicorn app.main:app --port 8080
```

`MODO_AO_VIVO=simulado` sorteia escolas do próprio atlas como se estivessem chegando, para ensaiar a interface sem GCP. Em produção o modo é `bigquery`.

## Limitações que devem ser ditas

- **Posição das escolas:** sem a tabela `ref_catalogo_escolas` (Catálogo de Escolas do INEP), cada escola fica perto da sede do município, com um deslocamento fixo. A interface informa quantas estão nessa situação.
- **Custos das ações:** relativos (1 a 4), até integrar SimCAQ e FNDE.
- **Escolas do fluxo:** têm código próprio (UF + 99 + sequência), então aparecem no painel ao vivo, mas não abrem o cartão de uma escola do atlas de 2019.
