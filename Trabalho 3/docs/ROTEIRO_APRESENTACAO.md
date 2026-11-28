# Roteiro da apresentação do Trabalho 3 (alvo: 9 minutos, limite: 10)

Uma pessoa apresenta. Uma segunda fica ao lado, em silêncio, com o plano B pronto (vídeo do ensaio e PDF). Passar de 10 minutos zera a nota de Apresentação, então o roteiro mira 9 e tem trechos marcados **[corta se atrasar]**.

**Princípio:** a demonstração ao vivo começa cedo e roda sozinha enquanto a pessoa explica. O único passo que espera (os 90 s do workflow 01) é preenchido com o console do Dataflow.

## Preparação (30 minutos antes)

Siga o checklist "Dia da apresentação" da seção 13 do [PLANO_TRABALHO3.md](PLANO_TRABALHO3.md). As abas devem estar abertas nesta ordem, da esquerda para a direita:

1. o PDF (slide 1);
2. a arquitetura interativa (`URL_DO_ATLAS/arquitetura/`), já no modo Apresentar (tecla F), com a história "O caminho de uma escola" aberta no passo 1;
3. n8n, com o workflow **01** aberto;
4. console do Dataflow, no job `ideb-predicao-...` (aba do grafo);
5. BigQuery, com `sql/11_consultas_finais.sql` colado e as consultas 2, 3, 5 e 9 prontas para rodar (selecionar o trecho e Ctrl+Enter);
6. Atlas, com o botão **Ao vivo** ligado;
7. Discord, no canal de alertas (com o alerta do ensaio visível);
8. n8n, na lista de execuções.

## Minuto a minuto

| Tempo | Tela | O que fazer | O que dizer (ideia, não decorar) |
|---|---|---|---|
| 0:00 a 0:45 | PDF, slides 1 e 2 | | "No Trabalho 2 a gente tinha o streaming limpando dados e uma API de predição isolada. O Trabalho 3 liga as duas coisas: cada escola que fica pronta passa pelo Dataflow, que chama a API no Cloud Run e grava a predição, e um orquestrador cuida de tudo." |
| 0:45 a 1:45 | arquitetura interativa, história "O caminho de uma escola" | avançar com a seta → a cada frase (9 passos, uns 7 s cada; o diagrama se aproxima sozinho de cada parte) | "O n8n dispara o gerador. Quando a escola fica completa na gold, ela publica um evento. O Dataflow valida, junta até 50 escolas, chama a API no Cloud Run, anexa a predição ao evento e grava na silver; o Atlas mostra o resultado. As bolinhas verdes são a última verificação de saúde do n8n." |
| 1:45 a 2:15 | n8n, workflow 01 | clicar **Execute workflow** | "Vou disparar agora o gerador pelo orquestrador. Ele confere se a gold está rodando, descobre as próximas escolas que ainda não foram enviadas e executa o produtor como Cloud Run Job." Mostrar os nós ficando verdes até o "Aguardar 90 s". |
| 2:15 a 3:30 | console do Dataflow | mostrar o grafo e, em Job metrics, os contadores | "Enquanto as escolas atravessam a limpeza e a gold, este é o job do Dataflow. Aqui está a etapa que chama a API. Estes contadores mostram quantas chamadas foram feitas e o tamanho médio do lote: em vez de uma chamada por escola, uma para até 50. Se a API devolver 429 ou 5xx, há novas tentativas com espera exponencial; se uma escola for recusada, o lote é dividido até isolar só ela." |
| 3:30 a 4:30 | Atlas, painel Ao vivo | deixar as escolas acenderem; passar o mouse num ponto | "E aqui elas chegam ao produto: cada ponto amarelo é uma escola que o Dataflow acabou de enriquecer. Esta, por exemplo, teve o IDEB previsto pela API em tal valor, a chamada levou tantos milissegundos, e ela saiu da gold há poucos segundos." |
| 4:30 a 5:15 | BigQuery, consulta 2 e depois a 3 | rodar | "O mesmo resultado no BigQuery: o evento original com a predição anexada. E os números do caminho de tempo real: escolas por requisição, latência p50 e p95." |
| 5:15 a 5:45 | n8n, workflow 01 | mostrar o nó "Resumo" já concluído | "O orquestrador fecha o ciclo conferindo quantas predições chegaram e registra cada etapa numa tabela de auditoria." |
| 5:45 a 6:45 | Atlas, uma escola real de 2019 | buscar um município, abrir uma escola, abas "Por que" e "Plano" | "O Atlas usa a mesma predição para as 30 mil escolas reais de 2019, calculada em lote no BigQuery ML. Aqui o modelo explica a previsão por grupos de características, e aqui propõe as ações com maior ganho esperado dentro de um orçamento." **[corta se atrasar: só a aba "Por que"]** |
| 6:45 a 7:30 | BigQuery, consulta 5 | rodar | "Os dois caminhos de inferência, a API no streaming e o ML.PREDICT no lote, dão o mesmo número para as mesmas escolas: a maior diferença é desta ordem. O workflow de saúde alerta se isso mudar." |
| 7:30 a 8:30 | n8n, lista de execuções; Discord; BigQuery, consulta 9 | mostrar o 03 rodando a cada 5 min, o alerta e a disponibilidade | "Este workflow roda a cada 5 minutos: confere a API, os serviços e jobs do Cloud Run, o Dataflow e checagens de qualidade no BigQuery, grava o histórico e avisa no Discord. Este alerta foi de quando desligamos o Dataflow no ensaio. Ele também sabe reiniciar a gold sozinho." **[corta se atrasar: pular a consulta 9]** |
| 8:30 a 9:00 | PDF, slide 10 | | "Tudo sem chave de conta de serviço: o n8n usa a identidade da VM e só é acessível por túnel. O repositório tem testes para o Dataflow, os workflows e o Atlas. Limitações: os eventos são registros reais de 2019 com ruído e defeitos controlados, gravados como 2023, e a posição das escolas no mapa é aproximada. O link está na capa. Obrigado." |

## Se algo falhar ao vivo

| Falha | O que fazer, sem parar de falar |
|---|---|
| o 01 fica vermelho | abrir o nó com erro e ler a mensagem em voz alta ("é por isso que o workflow avisa"); seguir para o Atlas, que já tem os pontos da execução de aquecimento |
| o Atlas não mostra pontos novos | mostrar a consulta 2 no BigQuery, que lê a mesma tabela |
| o Dataflow parou | mostrar o alerta do 03 sobre isso e seguir com as consultas (os dados do aquecimento estão lá) |
| o túnel do n8n caiu | a pessoa de apoio reabre o túnel; enquanto isso, falar do Dataflow e do Atlas |
| nada funciona | a pessoa de apoio põe o vídeo do ensaio; narrar por cima |

## Ensaio

Ensaie com cronômetro e anote o tempo de cada linha da tabela. Se o total passar de 9 minutos, corte primeiro os trechos marcados, depois encurte a fala do slide 3. Não corte a demonstração do Dataflow nem a do Atlas ao vivo: são a prova dos 35% do fluxo enriquecido.
