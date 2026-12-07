# Lançamento pelo chat

Cadastro de um crédito, débito ou transferência pela Banky API. `transactions_prepare` monta a prévia, `transactions_confirm` grava e `transactions_recover` consulta uma confirmação sem resposta. O titular vem da sessão autenticada da API. As credenciais ficam no `.env` local. Peça ao titular só os dados do lançamento.

Use transferência para movimentações entre duas contas cadastradas do mesmo titular. Recebimentos de terceiros são receitas (`credit`) e envios a terceiros são pagamentos (`debit`).

Sucesso e falhas esperadas chegam como JSON em `content[type=text]` com um campo `status`. `isError: true` com "writes are disabled locally" indica cadastro desligado (`BANKY_TRANSACTION_WRITES`); informe e pare.

## 1. Preparar a prévia

Chame `mcp__banky__transactions_prepare` com o que o pedido já informa:

| Campo | Regra |
| --- | --- |
| `direction` | `credit`, `debit` ou `transfer` |
| `value` | Montante positivo e finito, sem sinal |
| `description` | 1 a 255 caracteres. Quando omitida em transferência, a tool sugere uma descrição com os nomes das contas |
| `account`, `category` | Nome ou ID para crédito e débito. A tool resolve entre opções do titular e categorias do mesmo sentido |
| `origin`, `destiny` | Nome ou ID de duas contas distintas do titular para transferência |
| `date` | Opcional, `YYYY-MM-DD` entre 1970-01-02 e 2038-01-19; omitida, usa hoje no fuso local |

Trate o `status` retornado:

| `status` | Ação |
| --- | --- |
| `needs_input` | Pergunte os campos de `fields` e chame de novo |
| `needs_choice` | Mostre as opções dos campos pendentes (`accounts`, `categories`, `originOptions` ou `destinyOptions`) e repita a chamada com o `id` escolhido pelo titular |
| `invalid_input` | Corrija pelos `fields` e `guidance`, perguntando ao titular quando o dado vier dele |
| `superseded` | Outra preparação substituiu esta; use o resultado mais recente |
| `awaiting_confirmation` | Siga para o passo 2 |

Cada chamada invalida a prévia anterior: existe uma prévia ativa por vez.

**Concluído quando** o retorno for `awaiting_confirmation`.

## 2. Revisar com o titular

Mostre sentido, valor, data, descrição e o prazo `expiresAt` (dez minutos). Para transferência, mostre origem e destino. Para crédito ou débito, mostre conta e categoria. Peça aprovação explícita dessa prévia. Para corrigir os dados, volte ao passo 1 e obtenha outra referência. Se o titular desistir, abandone a prévia.

**Concluído quando** o titular aprovar explicitamente a prévia exibida, sem alterações.

## 3. Confirmar

Chame `mcp__banky__transactions_confirm` com `{ "reference": "<reference da prévia aprovada>" }`, sem outros campos.

| `status` | Significado e ação |
| --- | --- |
| `completed` | Gravado. Informe o `transactionId`, que identifica o lançamento de origem em uma transferência |
| `failed` | Falha definitiva da API (`httpStatus`); nada gravado. Explique e, se o titular quiser, prepare de novo |
| `invalid_preview` | Prévia vencida, substituída ou perdida no reinício do MCP; volte ao passo 1 e peça nova aprovação |
| `api_unavailable` | A API não respondeu antes do envio; nada foi enviado. Tente confirmar a mesma referência quando a API voltar, dentro do prazo |
| `indeterminate` | A gravação pode ter ocorrido; siga o passo 4 |

**Concluído quando** o resultado for `completed` ou `failed` informado ao titular, ou o caso seguir para o passo 1 ou 4.

## 4. Recuperar

Chame `mcp__banky__transactions_recover` com a mesma `reference`, inclusive em outra sessão ou após reiniciar o MCP. Enquanto o resultado for `indeterminate`, trate o lançamento como possivelmente gravado: informe a referência e oriente a recuperar mais tarde, em vez de preparar a mesma movimentação de novo.

| `status` | Ação |
| --- | --- |
| `completed` | Informe o `transactionId` |
| `failed` | Informe a falha definitiva |
| `indeterminate` | Ainda sem prova; mantenha a orientação acima |
| `unknown_reference` | Nenhum envio registrado neste MCP para a referência; o lançamento não foi enviado por ele |

**Concluído quando** o titular souber se o lançamento foi gravado, com o ID, ou tiver a referência para recuperar depois.

## Fora do escopo do MCP

Pagamento de fatura, lote, edição e exclusão. Informe a limitação e indique o app Banky.
