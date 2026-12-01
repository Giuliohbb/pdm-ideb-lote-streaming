# Republicação do Atlas com WhatsApp — 01/12/2026

A publicação terminou às **17:16:13 de Brasília (20:16:13 UTC)**. A [arquitetura pública](https://atlas-ideb-upzhdqc3wq-uc.a.run.app/arquitetura/#whatsapp) mostra WhatsApp via Evolution API e os limites do teste real do fluxo 03. Os JSON 02/03 e o gerador foram sincronizados separadamente, conforme o [registro da migração](validacao_whatsapp_2026-12-01.md).

## Versão implantada

- Projeto: `platinum-avenue-505512-t5`, região `us-central1`, serviço `atlas-ideb`.
- Build: `24c9b73d-4a19-473d-82fb-827aaa9fd73e`, status **SUCCESS**.
- Imagem: `us-central1-docker.pkg.dev/platinum-avenue-505512-t5/pdm-trabalho3/atlas-ideb:wa-20261201201150`.
- Digest: `sha256:4f64c1e98a708ab7e57560c0f7e65e447a6a5946dd0d00a58f396e1f8ffebf95`.
- Revisão: `atlas-ideb-wa20261201201150`, com **100% do tráfego**; tag temporária removida.
- Revisão anterior: `atlas-ideb-html95c75a0`, preservada para recuperação.
- SHA-256 do HTML servido: `c4e3dac1db416c7b6828b0eeaa86abfedc0ca61a01ca0ce354fae42a5f6dc4fe`, **89.532 bytes**.

A fonte do Atlas foi copiada do checkout existente do commit `95c75a0` no Cloud Shell. A alteração do HTML foi aplicada e seu hash comparado com o arquivo local antes do build. Não se trata de uma nova versão já enviada ao GitHub: as mudanças desta etapa ainda aguardam commit/push.

## Validação

As mesmas seis rotas responderam **HTTP 200** na revisão sem tráfego principal e no endereço público após a troca:

| Rota | Verificação |
|---|---|
| `/` | Página entregue |
| `/saude` | Resposta JSON |
| `/arquitetura/` | Conteúdo idêntico às duas cópias locais; WhatsApp presente e Discord ausente |
| `/api/estado` | Resposta JSON |
| `/api/ao-vivo?limite=3` | Resposta JSON |
| `/api/escolas/41131215` | Resposta JSON |

No navegador, foi habilitada a camada de orquestração e aberto o nó WhatsApp: título, descrição, ligação com n8n e link para `Trabalho%203/orquestracao/README.md` foram conferidos. A página mostrava zero escolas na última hora, compatível com o streaming encerrado; não foi feito novo replay.

Antes da publicação, passaram as **19 verificações locais do Atlas** em Python 3.12. O JavaScript do HTML foi compilado e as cópias interna/externa foram comparadas byte a byte.

## Ocorrências e escopo

O build concluiu, mas a primeira leitura de seu retorno misturava logs e JSON. A retomada consultou o build pelo ID, sem reconstruir a imagem. Em seguida, o comando de troca de tráfego retornou uma lista resumida em vez do objeto do serviço esperado pelo script. O mecanismo de recuperação restaurou a revisão anterior. A leitura foi corrigida para consultar `services describe`; a publicação foi retomada, as rotas públicas passaram e a revisão final ficou com 100% do tráfego.

Somente a imagem do serviço Atlas foi atualizada. Foram preservados os dados, as variáveis e a configuração de execução; não houve execução de `atlas-preparar`, lote, Dataflow ou gold. Os workflows publicados e as credenciais do n8n não foram modificados nesta sincronização. Não foi enviado outro WhatsApp nem retestado o envio real do fluxo 02.

Os registros completos ficaram em `/home/christian_ramos/pdm-atlas-whatsapp-20261201/` no Cloud Shell: `deploy.py`, `build_final.json`, `servico_antes.json`, `servico_revisao.json`, `servico_trafego.json`, `servico_final.json`, `validacao_revisao.json`, `validacao_publica.json`, `publicacao_resumo.json` e `publicacao.log`. Este documento resume os resultados observados.

Para recuperar a versão anterior, se necessário:

```bash
gcloud run services update-traffic atlas-ideb \
  --project=platinum-avenue-505512-t5 --region=us-central1 \
  --to-revisions=atlas-ideb-html95c75a0=100
```
