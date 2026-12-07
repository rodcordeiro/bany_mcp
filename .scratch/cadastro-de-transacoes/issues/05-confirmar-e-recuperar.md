# Confirmar e recuperar pelo chat

**Repositório** `bany_mcp`  
**Blocked by:** [03](03-consulta-de-resultado.md), [04](04-previa-pelo-chat.md)  
**Status** `blocked`  
**Especificação** [Cadastro de créditos e débitos](../spec.md)

Enviar somente após aprovação explícita e persistir a referência da tentativa antes do envio para reconciliar falhas sem criar outro lançamento.

## Critérios de aceite

- [ ] Confirmação só aceita a referência válida da prévia. Alteração de dados, expiração ou reinício antes de confirmar exige nova prévia.
- [ ] O MCP retorna o ID apenas após comprovar a gravação. Se perder a resposta, consulta a mesma operação, inclusive após reiniciar, sem nova gravação.
- [ ] O smoke integrado comprova um crédito e um débito com um único ajuste por operação, inclusive após simular perda da resposta.
- [ ] Habilitar cadastro somente após a API oferecer todas as garantias. Em rollback, desabilitar cadastro primeiro e preservar a recuperação pendente.
