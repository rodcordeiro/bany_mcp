# bany_mcp

MCP server em Node.js + TypeScript para analise e acompanhamento de transacoes do ecossistema Banky.

## Recursos

- Interface MCP via `stdio`
- Cadastro de crédito, débito e transferência entre contas do mesmo titular via Banky API, com prévia, confirmação explícita e recuperação de resultado pelo MCP local.
- Conexao direta em MySQL (`bk_tb_transactions`, `bk_tb_categories`, `bk_tb_accounts`)
- Ferramentas:
  - `transactions_overview`: resumo financeiro do periodo
  - `transactions_timeline`: serie diaria de entradas/saidas/saldo
  - `transactions_list`: listagem paginada com filtros
  - `transactions_detect_anomalies`: deteccao de anomalias de gasto
  - `transactions_credit_card_spending`: total gasto em contas de cartao de credito no periodo
  - `feedbacks_overview`: volume de feedbacks, distribuicao por status, cobertura de treino e tendencia diaria
  - `feedbacks_list`: listagem paginada de feedbacks com filtros por status, uso em treino e busca textual
  - `feedbacks_quality`: qualidade por campo comparando `predictedJson` vs `userCorrectedJson`
  - `feedbacks_training_queue`: fila apta para treino (`status != pending` e `usedForTraining = false`)

## Requisitos

- Node.js 20+
- Banco MySQL acessivel com o schema do Banky

## Configuracao

1. Copie `.env.example` para `.env`.
2. Preencha as variaveis de conexao:
   - `DB_HOST`
   - `DB_PORT`
   - `DB_USER`
   - `DB_PASSWORD`
   - `DB_NAME`
3. Opcional:
   - `DEFAULT_OWNER_ID`
   - `DEFAULT_LOOKBACK_DAYS`

## Prévia de lançamento

Configure `BANKY_API_URL` com a URL da API até `/api/v1`, `BANKY_API_USERNAME` e `BANKY_API_PASSWORD` no ambiente local. A conexão usa HTTPS, com HTTP reservado para o loopback. Mantenha o `.env` com acesso restrito ao usuário local.

Depois de disponibilizar as rotas idempotentes de lançamento e transferência e a consulta de operações na API, configure `BANKY_TRANSACTION_WRITES=true` e reinicie o MCP para habilitar preparação e confirmação. Mantenha a versão anterior do MCP até a API oferecer idempotência na rota de transferência. Em rollback da API, configure `false` e reinicie o MCP antes de alterar a API. Mantenha a consulta da API, as credenciais e a pasta de estado disponíveis enquanto houver confirmações a recuperar.

A ferramenta aceita valor, descrição de até 255 caracteres e data opcional (`AAAA-MM-DD`, de 1970-01-02 a 2038-01-19). Para `credit` ou `debit`, informe conta e categoria por nome ou ID. Para `transfer`, informe `origin` e `destiny` por nome ou ID. Quando omitida, a data usa hoje e a descrição da transferência é sugerida a partir dos nomes das contas. Use as opções retornadas para esclarecer dados ambíguos. Exiba a prévia e peça confirmação explícita ao titular. A preparação não registra o lançamento e expira em dez minutos.

1. `transactions_prepare` retorna a prévia e sua referência. Alterar os dados ou reiniciar o MCP antes de confirmar exige nova prévia.
2. `transactions_confirm` recebe só a referência após você aprovar os dados exibidos. O cadastro depende da rota idempotente e da consulta de operações documentadas na Banky API.
3. `transactions_recover` recebe a mesma referência se a confirmação ficar indeterminada, inclusive após reiniciar. Consulte esse resultado antes de pedir o mesmo lançamento de novo.

O MCP salva a referência, o identificador do titular e um hash da URL da API na pasta de dados do usuário. `BANKY_OPERATION_STATE_DIR` permite usar outra pasta local com acesso restrito. A pasta precisa oferecer suporte a hard links para gravar a referência atomicamente. Consultas analíticas continuam usando o acesso MySQL somente leitura.

## Execucao

```bash
pnpm install
pnpm run dev
```

Build:

```bash
pnpm run build
pnpm run start
```

## Integracao MCP

Exemplo de comando do servidor:

```json
{
  "command": "node",
  "args": ["dist/index.js"],
  "cwd": "D:/projetos/personal/banky/bany_mcp"
}
```

Em desenvolvimento:

```json
{
  "command": "pnpm",
  "args": ["run", "dev"],
  "cwd": "D:/projetos/personal/banky/bany_mcp"
}
```
