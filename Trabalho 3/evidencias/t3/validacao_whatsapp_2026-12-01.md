# WhatsApp — configuração e teste de envio em 01/12/2026

## Configuração e escopo

O usuário alterou os nós de notificação dos fluxos 02 (lote diário) e 03 (saúde) na interface do n8n da VM `n8n-ideb`, usando um endpoint existente da Evolution API e uma credencial Header Auth. A configuração operacional está descrita no [README da orquestração](../../orquestracao/README.md#whatsapp--configuração-e-validação-em-01122026). Chave da API e número pessoal não são reproduzidos neste documento.

No fluxo 03 foram conferidos: `POST /message/sendText/{instancia}`, credencial selecionada, corpo com `number`, `text: $json.texto` e `linkPreview: true`, saída verdadeira de `Há falha?` conectada ao envio e condição `alertar: falhas.length > 0`, sem depender de `ALERTA_WEBHOOK_URL`. A interface mostrava o fluxo publicado.

O usuário informou ter feito a mudança nos dois fluxos. **O envio do fluxo 02 não foi retestado, por decisão explícita do usuário.** O sucesso histórico do lote não comprova o novo envio ao WhatsApp.

## Teste controlado do fluxo 03

1. Com autorização do usuário, foi definida uma saída temporária fixada em `Avaliar saúde`, com `alertar=true`, `remediar_gold=false` e a mensagem abaixo.
2. Foi executada a etapa `Envio da mensagem para o zap`, passando pela condição `Há falha?`. A execução consultou os nós anteriores de saúde; não executou o ramo de reinício da gold nem o registro de saúde no BigQuery.
3. O n8n mostrou sucesso em **5,464 s**; o nó de envio terminou em **2,051 s**.
4. A API respondeu com a mensagem e status **`PENDING`**, identificador **`3EB04E73BA5A58AE6AD17A`**. Esse retorno comprova aceitação pela API, não entrega ao celular por si só.
5. O usuário confirmou o recebimento no WhatsApp: **“Chegou sim”**. Essa confirmação completa a validação de entrega deste teste.
6. Ao finalizar, os dados temporários foram desafixados e os dados da execução foram limpos do editor. O fluxo permaneceu publicado com sua condição normal de alerta.

Mensagem enviada:

> [IDEB · TESTE WhatsApp · fluxo 03] Teste controlado da notificação de saúde do Trabalho 3. Esta mensagem não representa uma falha real.

## Sincronização dos entregáveis

Em 01/12, os fluxos 02 e 03 foram baixados da interface e comparados com os arquivos locais. Os JSON e `gerar_workflows.py` agora preservam lógica, conexões, IDs dos nós e posições do editor. Os padrões explícitos GET e intervalo de cinco minutos foram mantidos. Foram incorporados o nó HTTP Request 4.4, Header Auth, corpo `number`/`text`/`linkPreview`, condições de alerta e `binaryMode: separate`.

A URL e o destinatário da instância foram substituídos por `WHATSAPP_URL` e `WHATSAPP_DESTINATARIO`; a credencial é referenciada apenas pelo nome `EVO - IGOR`. Nenhum segredo, número pessoal ou ID da credencial foi versionado. O exemplo de ambiente, o provisionamento da VM e o teste com APIs falsas foram ajustados. Os fluxos em produção não foram reimportados nem executados novamente.

### Verificações desta sincronização

- Regeneração em diretório temporário reproduziu os seis JSON byte a byte. Os arquivos 01/04/05/06 não mudaram.
- Compilação de 33 blocos JavaScript/expressões e validação dos destinos de todas as conexões dos seis fluxos.
- 14 verificações locais: método/autenticação, URL parametrizada, corpo da mensagem dos dois fluxos e condições com/sem falhas, incluindo autorremediação desabilitada. Sem chamadas externas.
- Sintaxe Python do gerador/testes, sintaxe shell do provisionamento e JavaScript do HTML aprovadas.
- As duas cópias de `arquitetura_interativa.html` são idênticas.
- As 19 verificações de `python -m testes.teste_atlas_local` passaram no ambiente Python 3.12 de revisão.
- A suíte completa com n8n e APIs falsas foi adaptada, mas não reexecutada: Docker local indisponível. O resultado histórico de 15 execuções/49 verificações não é apresentado como uma execução da versão WhatsApp.

## Limites e pendências

- Foi validado um envio controlado e real do fluxo 03; não foi provocada queda de serviço, não foi testada autorremediação e Dataflow/gold não foram reiniciados.
- Não foi salvo print adicional nem exportado um JSON desta execução. A evidência é a observação da interface e a confirmação do destinatário, registradas acima; os 15 prints anteriores pertencem às validações já documentadas.
- A documentação e as duas cópias locais de `arquitetura_interativa.html` foram atualizadas para WhatsApp. O mesmo HTML foi [republicado e validado no Atlas](publicacao_atlas_whatsapp_2026-12-01.md), com seis rotas HTTP 200.
- Os registros de 30/11 preservam o estado daquela data, quando não havia teste real de entrega externa. Não devem ser reinterpretados como testes de WhatsApp.
