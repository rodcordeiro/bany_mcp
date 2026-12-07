# Transferências entre contas pelo chat

## Status

Decisão aprovada. Implementação pendente na Banky API e no MCP.

## Contexto

O [fluxo de cadastro pelo chat](0001-cadastro-de-transacoes-pela-api.md) já oferece prévia, confirmação explícita e recuperação por referência para créditos e débitos. A Banky API tem uma rota de transferência que cria dois lançamentos com o mesmo `batchId` e atualiza os saldos em operações separadas.

## Decisão

- O MCP prepara uma única prévia com origem, destino, valor, data e descrição. As contas devem ser distintas e pertencer ao titular autenticado. Se uma conta estiver ambígua, o titular escolhe antes da prévia. Se a data for omitida, vale a data de hoje. Se a descrição for omitida, o MCP sugere “Transferência de [origem] para [destino]”.
- Após a confirmação explícita, o MCP chama `POST /api/v1/transactions/transfer` com os dados revisados e a referência da operação. A API valida o titular das duas contas, usa as categorias de transferência configuradas para ele e grava os dois lançamentos e os dois ajustes de saldo na mesma transação de banco.
- Repetir a mesma referência e os mesmos dados devolve o resultado da operação original. Reutilizar a referência com dados diferentes devolve conflito. Se a resposta da confirmação se perder, o MCP consulta a referência original, inclusive após reiniciar.
- Recebimentos de terceiros seguem como receitas e envios a terceiros como pagamentos. Pagamento de fatura segue o fluxo de cartão.

## Consequências

- A atualização da API precede a habilitação do fluxo de transferência no MCP.
- A rota preserva o formato de resposta com os dois lançamentos para consumidores atuais. A referência de idempotência é opcional para clientes existentes e obrigatória no fluxo do MCP.
- A validação deve cobrir contas de outro titular, origem igual ao destino, falha parcial da gravação, confirmações concorrentes e recuperação após perda de resposta.
