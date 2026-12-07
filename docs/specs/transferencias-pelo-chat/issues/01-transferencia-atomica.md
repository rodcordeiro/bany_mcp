# 01 — Gravar transferências de forma atômica

Repositório: `rodcordeiro/banky`

Blocked by: nenhum.

- [ ] O POST autenticado aceita somente duas contas distintas do titular.
- [ ] Configuração de categoria inválida impede qualquer gravação.
- [ ] O par com `batchId` comum e os saldos são gravados juntos, com rollback em falha parcial.
- [ ] Clientes sem chave recebem HTTP 201 com o par e podem omitir a data.
