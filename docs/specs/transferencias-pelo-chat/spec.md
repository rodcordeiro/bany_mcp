# Registrar transferências entre contas pelo chat

**Estado** — pronta para implementação (`ready-for-agent`).

**Decisão aprovada** — [ADR 0002](../../docs/adrs/0002-transferencias-pelo-chat.md).

## Problema

O MCP prepara e confirma créditos e débitos. Uma movimentação entre contas do mesmo titular precisa de uma única aprovação que vincule a saída e a entrada. A rota de transferência da API já cria o par, mas os ajustes de saldo ocorrem em operações separadas e a rota ainda carece da recuperação por referência usada no lançamento simples.

## Solução

Estender as ferramentas de lançamento existentes para que o titular revise uma transferência inteira e a API grave os dois lançamentos e os dois ajustes de saldo em uma única transação de banco. Recebimentos de terceiros continuam como receita, e pagamentos a terceiros continuam como débito.

## Histórias de usuário

1. Como titular, quero informar origem, destino, valor e data em linguagem natural para registrar uma movimentação entre minhas contas.
2. Como titular, quero que o chat peça os dados obrigatórios ausentes para completar o lançamento antes de revisá-lo.
3. Como titular, quero escolher a conta quando o nome for ambíguo para evitar registrar na conta errada.
4. Como titular, quero ver a data de hoje e uma descrição sugerida quando as omitir para poder revisar e corrigir os valores adotados.
5. Como titular, quero revisar origem, destino, valor, data e descrição juntos para aprovar os dois lados de uma vez.
6. Como titular, quero corrigir ou abandonar a prévia sem movimentar saldo para poder desistir antes da confirmação.
7. Como titular, quero que apenas contas distintas que me pertencem sejam aceitas para evitar movimentações inválidas.
8. Como titular, quero que uma falha impeça a gravação da transferência inteira para preservar a consistência dos saldos.
9. Como titular, quero recuperar o resultado se perder a resposta, mesmo após reiniciar o MCP, para saber se a transferência foi registrada sem duplicá-la.
10. Como titular, quero continuar registrando receitas e pagamentos a terceiros pelo fluxo existente para manter a classificação dessas movimentações.

## MCP (`rodcordeiro/bany_mcp`)

- Estender `transactions_prepare` com a direção `transfer` e os campos `origin` e `destiny`. Os campos `account` e `category` continuam próprios de crédito e débito. Rejeitar combinações incompatíveis. O assistente extrai os dados da conversa e envia campos estruturados à ferramenta.
- Exigir origem, destino e valor positivo e finito. Usar a validação de data do lançamento simples (`YYYY-MM-DD`, de 1970-01-02 a 2038-01-19) e o mesmo cálculo de hoje quando omitida. Aceitar descrição revisável de até 255 caracteres. Se omitida, gerar “Transferência de [origem] para [destino]” respeitando o limite.
- Resolver as duas contas na lista da sessão autenticada, usando a mesma correspondência por ID ou nome do fluxo simples. Solicitar escolha só para os lados pendentes. Rejeitar o mesmo ID nos dois lados. Mostrar nome de origem e destino, valor, data, descrição, referência e validade na resposta `awaiting_confirmation`.
- Reusar uma única prévia ativa por processo, validade de dez minutos e confirmação explícita. Alteração dos dados exige nova prévia. Cancelamento, expiração e reinício antes da confirmação deixam os saldos intactos.
- `transactions_confirm` envia apenas os dados revisados ao endpoint de transferência e usa a referência como `Idempotency-Key`. Usar o registro local existente para que `transactions_recover` consulte a mesma operação após reiniciar. Manter a leitura dos registros locais existentes. Um resultado indeterminado orienta a recuperar a referência original antes de preparar outro lançamento equivalente.

## API (`rodcordeiro/banky`)

- Reusar `POST /api/v1/transactions/transfer` com `description`, `origin`, `destiny`, `date` e `value`. O titular vem da sessão JWT. O `Idempotency-Key` aceita UUID e permanece opcional para clientes existentes. Preservar HTTP 201 com o par de lançamentos para o fluxo legado, inclusive a possibilidade de omitir a data.
- Para chamadas com chave, exigir descrição, data de calendário no formato e intervalo do MCP e valor positivo e finito. Validar as duas contas pelo titular, exigir IDs distintos e resolver as categorias de origem e destino pelos parâmetros existentes do titular. Configuração inválida ou indisponível resulta em erro de negócio e nenhum lançamento. Aplicar autorização, validação das contas e atomicidade também às chamadas sem chave.
- Usar as entidades e a tabela de operações existentes. Registrar a chave por titular com fingerprint que inclua o tipo transferência e os dados revisados. Reusar a estratégia de bloqueio por chave da API. Bloquear ambas as contas em ordem determinística e gravar o par com o mesmo `batchId`, os dois ajustes de saldo e o resultado da operação na mesma transação. Nenhuma migração é prevista.
- Para chamadas com chave, devolver HTTP 201 com `id` do lançamento de origem como identificador persistente da operação. Repetição da mesma chave e dos mesmos dados devolve esse mesmo resultado. Reutilização da chave com dados ou tipo de operação diferentes devolve HTTP 409. O identificador de origem ocupa a coluna `transaction_id` já usada pelo registro de operações, sem depender de consultar um lançamento que pode ser removido depois.
- Reusar `GET /api/v1/transactions/operations/{reference}` com os formatos existentes `completed` com `transactionId`, `failed` com `httpStatus` e `indeterminate`. Aplicar a mesma política de registro de falhas definitivas do lançamento simples. Uma falha recuperável ou uma resposta perdida nunca autoriza o MCP a criar uma segunda referência automaticamente.

## Aceite e verificação

- **API HTTP com MySQL** — ampliar a cobertura existente em `test/transactions.e2e-spec.ts` pelo endpoint autenticado. Verificar par vinculado, saldos, rejeição de conta de outro titular ou repetida, configuração inválida, rollback com falha durante a gravação, repetição concorrente com uma única movimentação, conflito por chave reutilizada e consulta de resultado pelo titular. Verificar também chamadas sem chave e regressão de crédito e débito.
- **Interface pública MCP** — exercitar descoberta e chamadas `transactions_prepare`, `transactions_confirm` e `transactions_recover` contra uma API de teste, usando as verificações existentes de prévia e operação como base. Cobrir campos ausentes, nomes ambíguos, padrões de data e descrição, correção de prévia, expiração, confirmação, perda de resposta, reinício e recuperação de uma referência antiga de crédito ou débito. Confirmar que preparar, cancelar e recuperar não disparam um POST de gravação.
- **Entrega** — a mudança da API é pré-requisito para habilitar transferências no MCP. Validar as duas versões juntas em ambiente de teste. Até a API compatível estar disponível, manter a versão anterior do MCP ou desabilitar a opção de transferência no cliente. Preservar os registros de operações em qualquer rollback.

## Fora do escopo

- Iniciação de Pix ou movimentação real em bancos, envio entre titulares, pagamento de fatura e transferências recorrentes ou em lote.
- Alterações no fluxo mobile, na API NLP, nas métricas analíticas e na classificação retroativa de transações.
- Mudanças de infraestrutura, deploy e migrações.
