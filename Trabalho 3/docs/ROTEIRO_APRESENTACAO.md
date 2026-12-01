# Roteiro da apresentação do Trabalho 3 (alvo: 9 minutos, limite: 10)

Uma pessoa apresenta. Uma segunda fica ao lado, em silêncio, com o plano B pronto (vídeo do ensaio e PDF). Passar de 10 minutos zera a nota de Apresentação, então o roteiro mira 9 e tem trechos marcados **[corta se atrasar]**.

**Estado em 30/11/2026:** os seis workflows e o caminho real Pub/Sub → Dataflow → API → BigQuery foram validados. Este roteiro ainda precisa de ensaio cronometrado, capturas, PDF e vídeo de contingência. [Resultados e limites da validação](../evidencias/t3/validacao_fluxos_dataflow_2026-11-30.md).

**Princípio:** a demonstração ao vivo começa cedo e roda sozinha enquanto a pessoa explica. A espera de 90 s do workflow 01 é preenchida com o console do Dataflow. Ela não garante a conclusão de um produtor iniciado a frio; o aquecimento e a verificação da execução do produtor fazem parte da preparação.

## Preparação (30 minutos antes)

Ligue o Dataflow com antecedência e confirme workers processando. No conjunto atual, as 2.000 escolas já foram enviadas: configure **`pular_escolas=0` no workflow 01** para repetir as primeiras 50, como no teste real, sem zerar as tabelas. Aqueça o caminho completo e confira predições recentes; o Atlas mostra a última hora. Depois do ensaio, restaure o padrão `pular_escolas=-1` se quiser preservar a configuração de entrega.

Discord está sem webhook e autorremediação está desabilitada. A fala abaixo usa o histórico real no BigQuery. Só inclua uma entrega de alerta externo ou reinício automático se esses cenários forem configurados e validados antes.

Siga o checklist "Dia da apresentação" da seção 13 do [PLANO_TRABALHO3.md](PLANO_TRABALHO3.md). As abas devem estar abertas nesta ordem, da esquerda para a direita:

1. o PDF (slide 1);
2. a arquitetura interativa (`URL_DO_ATLAS/arquitetura/`), já no modo Apresentar (tecla F), com a história "O caminho de uma escola" aberta no passo 1;
3. n8n, com o workflow **01** aberto;
4. console do Dataflow, no job `ideb-predicao-...` (aba do grafo);
5. BigQuery, com as consultas 2, 3 e 9 de `sql/11_consultas_finais.sql` e a comparação direta com `ML.PREDICT` de `evidencias/t3/consultas_validacao_gcp.sql` prontas; a consulta 5 é complementar e pode ter correspondências históricas;
6. Atlas, com o botão **Ao vivo** ligado;
7. BigQuery, com `ops_saude_servicos` e as checagens de qualidade; Discord apenas se houver alerta real validado;
8. n8n, na lista de execuções.

## Minuto a minuto

| Tempo | Tela | O que fazer | O que dizer (ideia, não decorar) |
|---|---|---|---|
| 0:00 a 0:45 | PDF, slides 1 e 2 | | "No Trabalho 2 a gente tinha o streaming limpando dados e uma API de predição isolada. O Trabalho 3 liga as duas coisas: cada escola que fica pronta passa pelo Dataflow, que chama a API no Cloud Run e grava a predição, e um orquestrador cuida de tudo." |
| 0:45 a 1:45 | arquitetura interativa, história "O caminho de uma escola" | avançar com a seta → a cada frase (9 passos, uns 7 s cada; o diagrama se aproxima sozinho de cada parte) | "O n8n dispara o gerador. Quando a escola fica completa na gold, ela publica um evento. O Dataflow valida, junta até 50 escolas, chama a API no Cloud Run, anexa a predição ao evento e grava na silver; o Atlas mostra o resultado. As bolinhas verdes são a última verificação de saúde do n8n." |
| 1:45 a 2:15 | n8n, workflow 01 | clicar **Execute workflow** | "Vou disparar agora o gerador pelo orquestrador. Ele confere se a gold está rodando e executa o produtor como Cloud Run Job. Como o conjunto já foi enviado, selecionei a repetição das primeiras 50 escolas; novas versões podem surgir enquanto os registros são processados." Mostrar os nós ficando verdes até o "Aguardar 90 s". |
| 2:15 a 3:30 | console do Dataflow | mostrar o grafo e, em Job metrics, os contadores | "Enquanto as escolas atravessam a limpeza e a gold, este é o job do Dataflow. Aqui está a etapa que chama a API. Estes contadores mostram quantas chamadas foram feitas e o tamanho médio do lote: em vez de uma chamada por escola, uma para até 50. Se a API devolver 429 ou 5xx, há novas tentativas com espera exponencial; se uma escola for recusada, o lote é dividido até isolar só ela." |
| 3:30 a 4:30 | Atlas, painel Ao vivo | deixar as escolas acenderem; passar o mouse num ponto | "E aqui elas chegam ao produto: cada ponto amarelo é uma escola que o Dataflow acabou de enriquecer. Esta, por exemplo, teve o IDEB previsto pela API em tal valor, a chamada levou tantos milissegundos, e ela saiu da gold há poucos segundos." |
| 4:30 a 5:15 | BigQuery, consulta 2 e depois a 3 | rodar | "O mesmo resultado no BigQuery: o evento original com a predição anexada. E os números do caminho de tempo real: escolas por requisição, latência p50 e p95." |
| 5:15 a 5:45 | n8n, workflow 01 | mostrar o nó "Resumo" já concluído | "O resumo consulta as predições dos últimos cinco minutos e registra a execução. Também conferimos o término do produtor e as versões pendentes para comprovar a conclusão do fluxo." |
| 5:45 a 6:45 | Atlas, uma escola real de 2019 | buscar um município, abrir uma escola, abas "Por que" e "Plano" | "O Atlas usa a mesma predição para as 29.638 escolas reais de 2019, calculada em lote no BigQuery ML. Aqui o modelo explica a previsão por grupos de características, e aqui propõe as ações com maior ganho esperado dentro de um orçamento." **[corta se atrasar: só a aba "Por que"]** |
| 6:45 a 7:30 | BigQuery, comparação direta da gold atual com `ML.PREDICT` | rodar | "Conferimos as 1.825 versões atuais das escolas: nenhuma diferença acima de 0,001 e diferença máxima de aproximadamente 5,64e-7. Isso comprova a concordância entre a API e o BQML, não a acurácia contra o IDEB real." |
| 7:30 a 8:30 | n8n, lista de execuções; BigQuery, consulta 9 | mostrar o 03 agendado e os registros de saúde | "Este workflow roda a cada cinco minutos: confere a API, os serviços e jobs do Cloud Run, o Dataflow e a qualidade no BigQuery, e grava o histórico. Aqui aparece o alerta esperado de Dataflow parado fora da demonstração. O envio ao Discord e a autorremediação são opções implementadas, mas ainda não habilitadas nem validadas no ambiente real." **[corta se atrasar: encurtar a consulta 9]** |
| 8:30 a 9:00 | PDF, slide 10 | | "Tudo sem chave de conta de serviço: o n8n usa a identidade da VM e só é acessível por túnel. O repositório tem testes para o Dataflow, os workflows e o Atlas. Limitações: os eventos são registros reais de 2019 com ruído e defeitos controlados, gravados como 2023, e a posição das escolas no mapa é aproximada. O link está na capa. Obrigado." |

## Se algo falhar ao vivo

| Falha | O que fazer, sem parar de falar |
|---|---|
| o 01 fica vermelho | abrir o nó com erro e ler a mensagem em voz alta ("é por isso que o workflow avisa"); seguir para o Atlas, que já tem os pontos da execução de aquecimento |
| o Atlas não mostra pontos novos | mostrar a consulta 2 no BigQuery, que lê a mesma tabela |
| o Dataflow parou | mostrar o registro de saúde do 03 no BigQuery sobre isso e seguir com as consultas (os dados do aquecimento estão lá) |
| o túnel do n8n caiu | a pessoa de apoio reabre o túnel; enquanto isso, falar do Dataflow e do Atlas |
| nada funciona | a pessoa de apoio põe o vídeo do ensaio; narrar por cima |

## Números de referência para a fala

Na validação de 30/11 houve **1.963 eventos previstos**, incluindo versões intermediárias do replay, em **88 janelas**. Maior lote: **50**; p50 da chamada HTTP: **79,29 ms**, sem incluir todo o tempo de ingestão. A gold consolidada mantém **1.825 escolas do streaming** e **29.638 do lote**. Ao demonstrar ao vivo, use a janela de tempo da nova execução e diferencie os dados atuais dos resultados preservados.

Na DLQ, JSON inválido e contrato incompleto foram provocados via Pub/Sub real. O evento de indisponibilidade foi inserido como cenário controlado e recuperado pelo workflow 06; a API não foi derrubada. Os testes de 503 e 422 pertencem à suíte local com API falsa.

## Ensaio

Ensaie com cronômetro e anote o tempo de cada linha da tabela. Se o total passar de 9 minutos, corte primeiro os trechos marcados, depois encurte a fala do slide 3. Não corte a demonstração do Dataflow nem a do Atlas ao vivo: são a prova dos 35% do fluxo enriquecido.
