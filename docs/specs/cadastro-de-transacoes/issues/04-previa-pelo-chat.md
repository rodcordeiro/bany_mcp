# Preparar a prévia pelo chat

**Repositório** `bany_mcp`  
**Blocked by:** Nenhum  
**Status** `ready-for-agent`  
**Especificação** [Cadastro de créditos e débitos](../spec.md)

Configurar autenticação pela API com o ambiente local e disponibilizar a preparação da prévia pelo transporte stdio.

## Critérios de aceite

- [ ] Login e novo login após expiração usam credenciais do ambiente. O exemplo documenta os nomes e respostas e logs não expõem segredos.
- [ ] Conta e categoria ficam restritas às opções acessíveis. Ambiguidade exige escolha e a data omitida usa hoje no fuso local.
- [ ] A prévia apresenta sentido, valor, conta, categoria, data e descrição, com referência opaca e prazo de dez minutos.
- [ ] O teste via cliente MCP comprova que preparar não faz gravação e que uma prévia pendente desaparece após reiniciar.
