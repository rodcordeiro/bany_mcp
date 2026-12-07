# 02 — Confirmar e recuperar por referência

Repositório: `rodcordeiro/banky`

Blocked by: [01](01-transferencia-atomica.md).

- [ ] A chave UUID e os mesmos dados produzem uma única movimentação sob concorrência.
- [ ] A mesma chave com outros dados ou tipo retorna HTTP 409.
- [ ] A confirmação com chave devolve o ID de origem, recuperável pelo endpoint de operações do titular.
- [ ] A consulta diferencia conclusão, falha definitiva e resultado indeterminado. Crédito e débito preservam o contrato atual.
