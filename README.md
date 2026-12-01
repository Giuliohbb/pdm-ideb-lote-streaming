# Previsão do IDEB — Processamento de Dados Massivos (UFG)

**Equipe:** Christian de Sousa Ramos, Igor Garbin Manzan Mazo, Giulio Henrique Borges Basso e Wallisson Policarpo Teodoro.

O repositório reúne o pipeline em lote, o processamento de eventos, a API de predição e a evolução com Dataflow, n8n e Atlas.

| Entrega | Conteúdo | Documentação |
|---|---|---|
| Trabalho 2 | Pub/Sub, limpeza e gold no Cloud Run, modelo registrado e API de predição | [README do Trabalho 2](Trabalho%202/README.md) |
| Trabalho 3 | Dataflow chamando a API, orquestração com seis workflows n8n e Atlas do IDEB previsto | [README do Trabalho 3](Trabalho%203/README.md) |

O código do Trabalho 1, reutilizado nas duas entregas, está nas subpastas `lote/`.

## Trabalho 3

**Comece pelo [histórico da implementação até o encerramento de 01/12](Trabalho%203/docs/HISTORICO_TRABALHO3.md)**: decisões, correções, testes e resultados, com links para as evidências.

- [Guia da equipe para executar e testar o pipeline](Trabalho%203/docs/GUIA_EXECUCAO_EQUIPE.md).
- [Plano e checklist de entrega](Trabalho%203/docs/PLANO_TRABALHO3.md).
- [Validação real no GCP em 30/11/2026](Trabalho%203/evidencias/t3/validacao_fluxos_dataflow_2026-11-30.md) e [índice das evidências](Trabalho%203/evidencias/t3/LEIAME.md).
- [Seis workflows do n8n e instruções de acesso](Trabalho%203/orquestracao/README.md).
- [Roteiro da apresentação](Trabalho%203/docs/ROTEIRO_APRESENTACAO.md).
- [Atlas publicado](https://atlas-ideb-upzhdqc3wq-uc.a.run.app) e [documentação da API](https://api-ideb-upzhdqc3wq-uc.a.run.app/docs).

Na validação de 30/11, os seis workflows foram executados no GCP e o Dataflow produziu 1.963 predições de eventos distintos, incluindo versões intermediárias de escolas. A comparação das 1.825 versões atuais da gold com BigQuery ML não teve diferença acima de 0,001. O Atlas foi publicado com 29.638 escolas reais de 2019. Os relatórios distinguem testes locais, cenários controlados e resultados reais.

Em 01/12, a atualização do HTML foi publicada no Atlas e os 15 prints foram salvos. A demonstração terminou com o novo Dataflow **Drained, zero workers**, e a execução contínua da gold **Cancelada, zero tarefas em execução**. Veja o [registro de 01/12](Trabalho%203/evidencias/t3/validacao_demonstracao_2026-12-01.md). Os prints e registros posteriores ao commit `95c75a0` estão reunidos nesta revisão; a publicação no GitHub depende do push.

Em 01/12, o envio de teste do fluxo 03 ao WhatsApp teve recebimento confirmado; o envio do 02 não foi retestado por decisão do usuário. [Registro da notificação](Trabalho%203/evidencias/t3/validacao_whatsapp_2026-12-01.md). Os JSON/gerador foram sincronizados e o HTML com WhatsApp foi republicado no Atlas em 01/12, com seis rotas HTTP 200.

O Atlas tem endereço público; o painel do n8n está na VM do Google Cloud e é acessado por túnel IAP. O estado dos serviços e as pendências da entrega estão documentados com a data da verificação.

## Executar os comandos

Cada trabalho tem seus próprios scripts e dependências. Para seguir a documentação do Trabalho 3, entre primeiro na pasta correspondente:

```bash
cd "Trabalho 3"
```

Os scripts de implantação criam ou alteram recursos no GCP. Para conhecer e testar o código localmente, siga a seção de testes do README de cada componente.
