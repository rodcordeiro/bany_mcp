# Repetir a confirmação sem duplicar

**Repositório** `banky_api`  
**Blocked by:** [01](01-gravacao-atomica.md)  
**Status** `blocked`  
**Especificação** [Cadastro de créditos e débitos](../spec.md)

Adicionar à rota existente uma chave estável e opcional, com unicidade no banco, escopo por titular e persistência junto ao lançamento.

## Critérios de aceite

- [ ] A mesma chave e os mesmos dados retornam o ID original, inclusive após perda da resposta e sob concorrência.
- [ ] Reutilizar a chave com dados diferentes devolve conflito e mantém um único efeito financeiro.
- [ ] Clientes sem chave preservam o contrato atual.
- [ ] O teste HTTP demonstra que o ajuste de saldo ocorre uma única vez.
