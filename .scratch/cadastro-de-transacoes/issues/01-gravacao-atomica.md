# Gravar lançamento e saldo juntos

**Repositório** `banky_api`  
**Blocked by:** Nenhum  
**Status** `ready-for-agent`  
**Especificação** [Cadastro de créditos e débitos](../spec.md)

Usar o POST autenticado existente para validar os vínculos e gravar lançamento e ajuste em uma transação MySQL.

## Critérios de aceite

- [ ] Crédito soma e débito subtrai o valor conforme a categoria, com retorno HTTP 201 no formato atual.
- [ ] Conta alheia e categoria inacessível são rejeitadas sem alterar lançamento ou saldo.
- [ ] Falha no ajuste reverte a inclusão.
- [ ] Duas operações distintas concorrentes na mesma conta preservam ambos os ajustes em teste HTTP com MySQL.
