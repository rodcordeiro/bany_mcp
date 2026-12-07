# Runtime

Execucao:

- Desenvolvimento: `pnpm run dev`.
- Build: `pnpm run build`.
- Producao local: `pnpm run start`.
- Typecheck: `pnpm run typecheck`.

Transporte:

- `src/server.ts` usa `StdioServerTransport`.
- stdout deve ser reservado para JSON-RPC.
- Logs humanos devem ir para stderr; evite `console.log` em fluxo MCP.

Configuracao:

- `src/config.ts` valida ambiente com Zod.
- Variaveis exigidas: host, porta, usuario, senha e nome do banco.
- Variaveis opcionais: owner padrao, janela padrao, limite de conexao e metadata do servidor.
- A conexão para cadastro local usa `BANKY_API_URL`, `BANKY_API_USERNAME` e `BANKY_API_PASSWORD`. Defina `BANKY_TRANSACTION_WRITES=true` para habilitar preparação e confirmação. Em rollback, desative esse sinalizador e preserve a conexão para recuperar operações já enviadas.
- `BANKY_OPERATION_STATE_DIR` permite escolher o diretório local de recuperação. O padrão fica sob o diretório de estado do usuário.

Shutdown:

- `src/index.ts` fecha o pool MySQL em `SIGINT` e `SIGTERM`.
