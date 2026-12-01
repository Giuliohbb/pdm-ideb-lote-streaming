# Publicação do HTML do Atlas — 01/12/2026

Este registro descreve a publicação da manhã. A revisão posterior com WhatsApp está no [registro das 17:16](publicacao_atlas_whatsapp_2026-12-01.md).

O Atlas foi atualizado a partir do commit `95c75a07aceec5ac55ae157ff96e70b3f6c66729`, já publicado na `main`. A validação do endereço principal terminou em **01/12/2026 às 09:56:59 de Brasília (12:56:59 UTC)**.

- Serviço: [Atlas](https://atlas-ideb-upzhdqc3wq-uc.a.run.app).
- Página atualizada: [arquitetura interativa](https://atlas-ideb-upzhdqc3wq-uc.a.run.app/arquitetura/).
- Build: `005e153c-ea0a-4fc1-b80a-7c0d905f484c`, concluído com `SUCCESS`.
- Imagem: `us-central1-docker.pkg.dev/platinum-avenue-505512-t5/pdm-trabalho3/atlas-ideb:html-95c75a0-20261201`.
- Digest implantado: `sha256:aa3f298294d083be59b1f78fa36386645c909befeacc216bcd2de38fd7b96cee`.
- Revisão anterior: `atlas-ideb-00001-5tg`.
- Nova revisão: `atlas-ideb-html95c75a0`, com **100% do tráfego**.

## Validação

A revisão foi criada inicialmente sem tráfego principal e testada por uma tag temporária. Depois da aprovação das rotas abaixo, o tráfego foi direcionado para ela, a tag temporária foi removida e as mesmas verificações foram repetidas no endereço público.

| Rota | Resultado na revisão e no endereço principal |
|---|---|
| `/` | HTTP 200 |
| `/saude` | HTTP 200; status `ok`, 29.638 escolas |
| `/arquitetura/` | HTTP 200; conteúdo idêntico ao HTML do commit |
| `/api/estado` | HTTP 200; estrutura de saúde presente |
| `/api/ao-vivo?limite=3` | HTTP 200; estrutura de eventos presente |
| `/api/escolas/41131215` | HTTP 200 |

SHA-256 do HTML servido: `4d87cfbc86ea1bd57f184e41ac77424db9c2a25901be39b2726ba9153426967b`.

As 42 referências únicas das listas `arq` do HTML correspondem a arquivos ou pastas existentes no código publicado. No navegador foram abertos os destinos do README, do Dockerfile da API, do workflow 04 e do produtor. No diagrama publicado, o link de `produtor/produtor.py` aponta para `blob/main/Trabalho%203/produtor/produtor.py` e abre o arquivo correto.

Uma consulta automatizada às páginas HTML do GitHub a partir do Cloud Shell recebeu HTTP 503; os destinos foram conferidos pelo navegador. Isso não foi tratado como aprovação daquele teste HTTP. O clone do repositório e a conferência dos caminhos também foram concluídos.

O mapa foi recarregado no navegador e mostrou as 29.638 escolas. A consulta de logs da nova revisão, com janela de 15 minutos, não encontrou registros de severidade ERROR ou superior nem respostas HTTP 5xx no momento da conferência. Isso é uma verificação pontual, não um teste de disponibilidade prolongado.

## Escopo e recuperação

Foram preservadas as variáveis de ambiente e a configuração de CPU/memória do contêiner. Apenas o serviço do Atlas recebeu a nova imagem; o job `atlas-preparar` e os dados existentes foram mantidos. Não houve retreinamento, nova execução do lote, ativação do Dataflow ou mudança na VM do n8n.

A revisão anterior permanece disponível para recuperação, se necessário:

```bash
gcloud run services update-traffic atlas-ideb   --project=platinum-avenue-505512-t5 --region=us-central1   --to-revisions=atlas-ideb-00001-5tg=100
```

Os registros completos ficaram no Cloud Shell em `/home/christian_ramos/pdm-atlas-20261201-eZj0y4/`: `build_final.json`, `servico_antes.json`, `servico_revisao.json`, `servico_final.json`, `validacao_revisao.json`, `validacao_publica.json`, `erros_revisao.json` e `deploy_resumo.json`. Este documento resume os resultados observados; não é uma cópia integral desses arquivos.

A implantação conclui a pendência de publicação do HTML. Mais tarde, os [15 prints](LEIAME.md#as-15-capturas-para-a-entrega) foram salvos e a [demonstração com encerramento de Dataflow/gold](validacao_demonstracao_2026-12-01.md) foi registrada. Restam o PDF e seu envio, além do ensaio e do vídeo de contingência. Este registro e a atualização do checklist foram salvos localmente após o commit `95c75a0`; ainda não foram incluídos em um novo commit.
