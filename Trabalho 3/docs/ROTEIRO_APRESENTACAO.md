# Roteiro da apresentação do Trabalho 3 (alvo: 9 minutos, limite: 10)

Uma pessoa apresenta. Uma segunda fica ao lado, em silêncio, com o plano B pronto (vídeo do ensaio e PDF). Passar de 10 minutos zera a nota de Apresentação, então o roteiro mira 9 e prioriza o disparo, a inferência e a orquestração ao vivo.

**Estado em 30/11/2026:** os seis workflows e o caminho real Pub/Sub → Dataflow → API → BigQuery foram validados. Em 01/12, os [15 prints](../evidencias/t3/LEIAME.md#as-15-capturas-para-a-entrega) foram salvos e a [nova demonstração](../evidencias/t3/validacao_demonstracao_2026-12-01.md) foi encerrada com Dataflow drenado e gold cancelada. Este roteiro ainda precisa de ensaio cronometrado, PDF e vídeo de contingência. [Resultados e limites da validação](../evidencias/t3/validacao_fluxos_dataflow_2026-11-30.md).

**Operação por qualquer integrante:** use o [guia de execução da equipe](GUIA_EXECUCAO_EQUIPE.md) para acessos, ensaio completo, consultas e encerramento. O roteiro abaixo é a versão curta da apresentação, alinhada ao enunciado informado em 01/12.

**Princípio:** a demonstração ao vivo começa cedo e roda sozinha enquanto a pessoa explica. A espera de 90 s do workflow 01 é preenchida com o console do Dataflow. Ela não garante a conclusão de um produtor iniciado a frio; o aquecimento e a verificação da execução do produtor fazem parte da preparação.

## Preparação (30 minutos antes)

Ligue o Dataflow com antecedência e confirme workers processando. No conjunto atual, as 2.000 escolas já foram enviadas: configure **`pular_escolas=0` no workflow 01** para repetir as primeiras 50, como no teste real, sem zerar as tabelas. Aqueça o caminho completo e confira predições recentes; o Atlas mostra a última hora. Depois do ensaio, restaure o padrão `pular_escolas=-1` se quiser preservar a configuração de entrega.

O WhatsApp foi configurado nos fluxos 02/03 na interface. O envio controlado do fluxo 03 teve recebimento confirmado em 01/12; o envio do 02 não foi retestado. Autorremediação permanece desabilitada e não validada em operação real. A fala usa o histórico no BigQuery e distingue o teste de mensagem de uma falha real.

Siga o checklist "Dia da apresentação" da seção 13 do [PLANO_TRABALHO3.md](PLANO_TRABALHO3.md). As abas devem estar abertas nesta ordem, da esquerda para a direita:

1. o PDF (slide 1);
2. a arquitetura interativa (`URL_DO_ATLAS/arquitetura/`), já no modo Apresentar (tecla F), com a história "O caminho de uma escola" aberta no passo 1;
3. n8n, com o workflow **01** aberto;
4. console do Dataflow, no job `ideb-predicao-...` (aba do grafo);
5. BigQuery, com `evidencias/t3/consultas_ensaio_equipe.sql` preparado: início UTC e nome do Dataflow preenchidos; SQL B mostra evento → predição, D mostra métricas, E mostra integração e F mostra auditoria. A comparação direta com BQML é complementar;
6. Atlas, com o botão **Ao vivo** ligado;
7. BigQuery, com `ops_saude_servicos` e as checagens de qualidade; registro do teste de WhatsApp do fluxo 03, com recebimento confirmado;
8. n8n, fluxos 02/03 prontos para executar e lista de execuções do ensaio, incluindo 05;
9. Cloud Run, execuções do produtor/Atlas e logs da API filtrados para o intervalo da rodada.

## Minuto a minuto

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

O 02 apenas dispara `atlas-preparar`; confirme sua conclusão no Cloud Run. Se ainda estiver rodando ao final da fala, informe o estado real e mostre a validação anterior identificada pela data. O mesmo vale para dados do aquecimento. Este cronograma precisa de ensaio; ainda não foi medido.

## Se algo falhar ao vivo

| Falha | O que fazer, sem parar de falar |
|---|---|
| o 01 fica vermelho | abrir o nó com erro e ler a mensagem em voz alta ("é por isso que o workflow avisa"); seguir para o diagnóstico/contingência; identificar explicitamente os pontos do aquecimento como anteriores ao disparo atual |
| o Atlas não mostra pontos novos | mostrar o SQL B das consultas do ensaio, recortado pelo início UTC e nome do Dataflow |
| o Dataflow parou | mostrar o registro de saúde do 03 e o estado do job; se usar dados do aquecimento, identificá-los como históricos |
| o túnel do n8n caiu | a pessoa de apoio reabre o túnel; enquanto isso, falar do Dataflow e do Atlas |
| nada funciona | a pessoa de apoio põe o vídeo do ensaio; narrar por cima |

## Números de referência para a fala

Na validação de 30/11 houve **1.963 eventos previstos**, incluindo versões intermediárias do replay, em **88 janelas**. Maior lote: **50**; p50 da chamada HTTP: **79,29 ms**, sem incluir todo o tempo de ingestão. A gold consolidada mantém **1.825 escolas do streaming** e **29.638 do lote**. Ao demonstrar ao vivo, use a janela de tempo da nova execução e diferencie os dados atuais dos resultados preservados.

Na DLQ, JSON inválido e contrato incompleto foram provocados via Pub/Sub real. O evento de indisponibilidade foi inserido como cenário controlado e recuperado pelo workflow 06; a API não foi derrubada. Os testes de 503 e 422 pertencem à suíte local com API falsa.

## Ensaio

Ensaie com cronômetro e anote o tempo de cada linha da tabela. Se o total passar de 9 minutos, corte primeiro a explicação detalhada de escola/plano e a comparação BQML; depois encurte a introdução. Não corte a demonstração do Dataflow nem a do Atlas ao vivo: são a prova dos 35% do fluxo enriquecido.
