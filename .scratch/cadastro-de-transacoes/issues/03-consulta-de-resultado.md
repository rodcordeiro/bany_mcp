# Consultar o resultado da confirmação

**Repositório** `banky_api`  
**Blocked by:** [02](02-confirmacao-idempotente.md)  
**Status** `blocked`  
**Especificação** [Cadastro de créditos e débitos](../spec.md)

Expor consulta autenticada pela referência da operação e documentar o contrato para consumo pelo MCP.

## Critérios de aceite

- [ ] Uma operação concluída retorna o ID original.
- [ ] A resposta distingue conclusão, resultado indeterminado e falha definitiva. Ausência de registro enquanto a operação pode estar em andamento permanece indeterminada.
- [ ] Outro titular não consegue consultar a operação.
- [ ] Os casos são verificados pelo contrato HTTP com MySQL de teste.
