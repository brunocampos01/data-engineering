# Controle de inventário no Google Sheets

Registre entradas e saídas de almoxarifado, consulte o saldo por item e local e acompanhe
as movimentações dos últimos 30 dias.

- [Planilha de inventário][planilha]
- [Dashboard do inventário][painel]
- [Dashboard com dados fictícios][demo]

[planilha]: https://docs.google.com/spreadsheets/d/1euep9kV7GqMBjDmTRCSgvLx4-rU9UsICS70te1qCnOs/edit
[painel]:
  https://docs.google.com/spreadsheets/d/1euep9kV7GqMBjDmTRCSgvLx4-rU9UsICS70te1qCnOs/edit#gid=1
[demo]:
  https://docs.google.com/spreadsheets/d/1euep9kV7GqMBjDmTRCSgvLx4-rU9UsICS70te1qCnOs/edit#gid=3

[![Dashboard com dados fictícios, gráficos e alertas de estoque](dashboard-demo.png)][demo]

## Instalação do Apps Script

Os painéis e o Apps Script revisado já estão instalados na planilha original. Use os passos
abaixo para atualizar o código ou instalá-lo em uma cópia.

1. Abra a planilha de inventário ou faça uma cópia para testar em **Arquivo → Fazer uma cópia**.
2. Em **Extensões → Apps Script**, cole [manage_inventory.js](manage_inventory.js) no
   arquivo que já contém `addItemInventory` e `dropItemInventory`. Se o projeto estiver
   vazio, use o arquivo de script inicial.
3. Adicione um arquivo de script e cole o conteúdo de
   [inventory_dashboard.js](inventory_dashboard.js). Use o runtime V8 nas configurações do projeto.
4. Em **Serviços**, clique em **+** e adicione **Google Sheets API**, versão **v4**, com o
   identificador `Sheets`. Se o projeto do Google Cloud for gerenciado manualmente,
   habilite a API nele também. [Documentação do serviço][servico]
5. Salve o projeto e recarregue a planilha para abrir o menu **Inventário**. Autorize o script
   na primeira execução. Os botões existentes continuam usando `addItemInventory` e
   `dropItemInventory`.
6. Para instalar as abas em outro arquivo com a mesma estrutura, use **Criar painel** e
   **Criar demonstração** no menu. Cada opção preserva qualquer aba que já tenha o mesmo nome.

[servico]: https://developers.google.com/apps-script/advanced/sheets

## Abas e operação

| Aba | Intervalo | Uso |
| --- | --- | --- |
| `__itens` | `A3:C` | Catálogo de referência para conferir os nomes dos itens. |
| `entradas` | `A6:D` | Categoria, item, localização e quantidade recebida. |
| `entradas` | `E6:E` | Campo auxiliar **Item Catalogado?**, fora do envio. |
| `saidas` | `A6:E` | Mesmos campos da entrada, mais a unidade de destino. |
| `estoque` | `A2:F` | Categoria, item, localização, saldo, data e usuário da criação. |
| `transacoes` | `A2:H` | Data, tipo, categoria, item, localização, quantidade, destino e usuário. |
| `Dashboard` | `B2:G55` | Indicadores, gráficos e alertas do estoque operacional. |
| `Dashboard Demo` | `B2:G55` | A mesma visão com os dados fictícios da aba `Dados Demo`. |

Preencha uma ou mais linhas no formulário, a partir da linha 6, e escolha **Registrar entradas**
ou **Registrar saídas** no menu **Inventário**. Insira quantidades como números positivos.
Cada linha gera um registro em `transacoes`. Saídas do mesmo item e local são somadas na
validação de saldo, mesmo que atendam a destinos diferentes. Se houver erro em uma linha,
o lote inteiro fica no formulário para correção.

O saldo é agrupado por categoria, item e localização, ignorando maiúsculas, minúsculas e
espaços nas extremidades. Itens com saldo zero continuam no estoque para aparecer no painel.
As colunas de criação do estoque vêm da primeira linha mantida para cada item e local.
Edite o formulário antes de acionar o registro. O bloqueio coordena execuções do script.

## Painel

- **Unidades em estoque** soma o saldo atual. **Itens por local** conta as linhas do estoque
  preenchidas com categoria. O script mantém uma linha por categoria, item e localização
  a cada movimentação dessa combinação.
- **Itens com estoque baixo** considera saldos maiores que zero e menores ou iguais ao
  limite editável em `D6`, inicialmente 5. **Itens sem estoque** conta os saldos zerados.
- O gráfico de categorias mostra as oito maiores por saldo positivo. O de movimentações
  mostra unidades recebidas e retiradas por dia, incluindo hoje e os 29 dias anteriores.
- A lista de alertas mostra até 25 itens, ordenados pelo menor saldo. As linhas zeradas são
  destacadas.

A aba `Dados Demo` tem 10 combinações de item e local, 22 movimentações e saldo total de
149 unidades. As datas fictícias são relativas ao dia atual para manter o gráfico preenchido.
O painel de demonstração mostra 2 itens zerados e 3 com estoque baixo no limite inicial.

## Revisão técnica

- A limpeza de entradas incluía a coluna auxiliar `E`. O script limpa apenas as células
  do formulário nas linhas enviadas.
- Hífens nos nomes podiam juntar itens distintos. A chave agora guarda cada campo
  separadamente e normaliza a caixa e os espaços nas extremidades.
- A validação aceitava booleanos como quantidades. Valores inválidos agora bloqueiam o lote
  e a mensagem mostra o número da linha.
- A saída usava somente a última linha duplicada de um item. Agora a validação soma essas
  linhas e a operação consolida as duplicatas do item movimentado.
- O script fazia gravações separadas para saldo, histórico e limpeza. As três alterações
  agora são aplicadas juntas em uma requisição com bloqueio por planilha. Os saldos
  afetados são atualizados em bloco e as movimentações seguem juntas para o histórico.
- Um deslocamento fixo determinava o horário. As datas agora seguem o fuso da planilha.

Na planilha atual, `estoque!B` contém `DEDERGENTE`, enquanto o catálogo lista `detergente`.
Confira se são o mesmo item antes de consolidar seus saldos. Uma próxima melhoria é usar o
catálogo para validar nomes no formulário e reduzir erros de digitação.

## Testes locais

Na raiz do repositório, execute com Node.js 20 ou mais recente.

```sh
node --test projects/inventory_google_sheet/inventory.test.js
```
