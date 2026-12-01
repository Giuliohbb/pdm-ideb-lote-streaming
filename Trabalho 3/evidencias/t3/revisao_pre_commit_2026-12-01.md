# Revisão antes do commit — 01/12/2026

Escopo: alterações locais do Trabalho 3 sobre o commit `3481323`, arquivos novos de evidência e a entrada do repositório. A revisão não criou commit, não fez push e não alterou recursos no GCP.

> Registro histórico da revisão anterior ao commit `95c75a0`. Depois desta revisão, o código foi publicado, o [HTML entrou no Atlas](publicacao_atlas_2026-12-01.md) e os [15 prints e o encerramento de 01/12](validacao_demonstracao_2026-12-01.md) foram documentados. As pendências abaixo descrevem o momento original da revisão; o estado atualizado está no [índice](LEIAME.md).

## Resultado

Não foram encontrados bloqueios nas alterações revisadas após os ajustes abaixo. A revisão está pronta para o commit do código e da documentação; PDF, capturas da apresentação e publicação do HTML no Atlas continuam como etapas separadas da entrega.

| Verificação | Resultado |
|---|---|
| Revisão do diff de implantação | Correções de `stagingLocation`, build do Dataflow, importação offline do n8n, etiquetas determinísticas e SQL parametrizado consistentes com as evidências reais de 30/11 |
| Workflows | Seis JSONs iguais estruturalmente à saída do gerador; nomes dos nós e destinos das conexões válidos |
| Sintaxe Python, shell e JSON | 43 arquivos Python, 13 scripts shell e 16 JSONs verificados sem erro |
| JavaScript dos workflows | Nove blocos Code e 60 expressões completas passaram na análise sintática |
| HTML da arquitetura | JavaScript válido; referências locais existentes; cópias interna e externa idênticas |
| Links Markdown | Caminhos e âncoras dos documentos revisados resolvidos localmente; publicação no GitHub ainda pendente |
| Atlas em Python 3.12 | 19 verificações aprovadas com 3.106 escolas da semente, incluindo `/arquitetura/` após a renomeação |
| Dependências de teste | `atlas/requirements-test.txt` inclui as dependências do serviço e `httpx`; instalação conferida no ambiente temporário usado no teste |
| Busca de credenciais | Varredura dos arquivos de texto versionados e novos encontrou apenas o token fictício `tok-teste` do servidor simulado; nenhuma credencial real identificada |
| Tamanho dos arquivos | Nenhum arquivo candidato acima de 10 MB |
| Formatação do diff | `git diff --check` sem erros |

## Ajustes feitos nesta revisão

1. Criado [README na raiz](../../../README.md) para orientar quem abre o link do repositório e distinguir os Trabalhos 2 e 3.
2. Declarada a dependência do cliente HTTP de testes em [requirements-test.txt](../../atlas/requirements-test.txt). Os comandos do Atlas e do plano passaram a usar esse arquivo; instalar somente `requirements.txt` não incluía explicitamente o cliente necessário ao teste.
3. Mantidas as instruções e o estado da revisão na documentação, inclusive na cópia externa do plano.
4. Na conferência dos arquivos novos adicionados ao índice do Git, removidos espaços e caracteres de retorno de carro no fim das linhas de logs de terminal; valores, resultados e mensagens foram preservados.

## Seleção para o commit

Incluir o `README.md` da raiz e todas as alterações da pasta `Trabalho 3/`, incluindo arquivos novos de evidência. A exclusão de `docs/arquitetura/index.html` e a inclusão de `docs/arquitetura/arquitetura_interativa.html` fazem parte da mesma renomeação.

**Deixar `.DS_Store` da raiz fora do commit.** É um arquivo local do macOS que já estava versionado e modificado antes da revisão; não foi alterado nem removido nesta etapa. Os arquivos da pasta externa `PDM/Trabalho 3/` não pertencem ao repositório e não entram nesse commit.

## Limites da conferência

O teste do Atlas foi repetido localmente nesta revisão. Os testes de integração completos do n8n e Dataflow não foram reexecutados: foram revisados os JSONs, o código e as [evidências de validação no GCP de 30/11](validacao_fluxos_dataflow_2026-11-30.md). O Docker local estava desligado. A busca de segredos cobriu os arquivos atuais, não uma auditoria de todo o histórico Git.

O commit e o push ainda são necessários. A revisão dos links foi local; os links públicos do código devem ser conferidos após a publicação, e o HTML atualizado do Atlas ainda depende de uma nova implantação.
