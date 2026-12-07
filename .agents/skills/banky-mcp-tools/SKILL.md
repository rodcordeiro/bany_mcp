---
name: banky-mcp-tools
description: Consulta e lançamento pelo servidor MCP `banky`. Use para resumos de transações, gastos no cartão, anomalias, listagens, qualidade e fila de treino de feedbacks, e para lançar crédito, débito ou transferência entre contas do titular com prévia, confirmação e recuperação. Mudanças no código do servidor seguem o AGENTS.md do checkout.
---

# Banky MCP Tools

## 1. Verificar disponibilidade

Use as ferramentas do servidor `banky` expostas na sessão. Os nomes do servidor aparecem com o prefixo `mcp__banky__` no host.

As tools de lançamento dependem do `.env` local: `transactions_recover` aparece com `BANKY_API_URL`, `BANKY_API_USERNAME` e `BANKY_API_PASSWORD`; `transactions_prepare` e `transactions_confirm` exigem também `BANKY_TRANSACTION_WRITES=true`. Sem elas, informe que o cadastro está desligado e aponte o [README](../../../README.md).

Se a ferramenta necessária estiver ausente, verifique o registro local com `codex mcp get banky`, quando o CLI estiver disponível. Se o registro estiver ativo, oriente a abrir uma nova sessão do Codex. Se estiver ausente e o pedido incluir instalação, siga a seção **Instalação no Codex**. Se a ferramenta continuar indisponível, informe o bloqueio. Use apenas o MCP para consultar e lançar dados do Banky.

**Concluído quando** a ferramenta necessária estiver disponível ou a indisponibilidade estiver identificada.

## 2. Escolher o caminho

- **Lançamento** de um crédito, débito ou transferência entre contas do titular, ou recuperação de uma confirmação sem resposta: siga [Lançamento pelo chat](references/registration.md).
- **Consulta** de totais, itens, anomalias ou feedbacks: siga os passos 3 e 4.

**Concluído quando** o pedido tiver um dos dois caminhos.

## 3. Definir o escopo da consulta

- **Titular.** Use o `ownerId` conhecido quando o pedido se referir a um titular específico. Omita o identificador em consultas individuais apenas quando `DEFAULT_OWNER_ID` estiver configurado para o titular pretendido. Se o escopo individual depender de um identificador desconhecido, solicite-o.
- **Feedbacks.** Sem `ownerId` nem `DEFAULT_OWNER_ID`, o servidor consulta feedbacks de todos os titulares. Use esse escopo apenas quando o usuário pedir uma visão global e o ambiente estiver configurado para esse escopo. O filtro de titular delimita a consulta.
- **Período e filtros.** Informe `days` quando o usuário definir uma janela relativa. Para limites, status e outras opções, consulte [Catálogo de ferramentas](references/tools.md). Mantenha `baselineDays > recentDays` em anomalias. Se o período pedido não couber no contrato, informe a limitação antes de usar outro período.

**Concluído quando** titular, período e filtros forem compatíveis com o pedido e com o contrato.

## 4. Consultar e responder

1. Escolha a ferramenta pelo resultado pedido. Use agregação para totais e listagem para itens, busca ou paginação. Consulte [Exemplos](references/examples.md) para pedidos compostos.
2. Confira `isError` antes de interpretar o JSON. Se faltar tabela ou coluna, informe a limitação do schema. Preserve credenciais, valores de `.env` e payloads pessoais. Use em `search` somente o texto necessário.
3. Informe período, filtros e unidades. Ao mostrar uma página, informe `limit` e `offset` e descreva a contagem como resultado da página. Converta proporções como `accuracy` em percentual somente na apresentação. Trate anomalias como sinais estatísticos e use **Net** para entradas menos saídas do período.

**Concluído quando** a resposta cobrir o pedido com métricas ou itens retornados, ou explicar o erro ou a limitação que impediu a consulta.

## Instalação no Codex

Execute na raiz do checkout com Node.js 20+, dependências instaladas e um `.env` local configurado conforme o [README](../../../README.md), incluindo as variáveis da Banky API quando o lançamento for usado. Use caminhos absolutos para que o servidor carregue o build e o `.env` mesmo quando a sessão começar em outro diretório. O modo silencioso do dotenv preserva o stdout para JSON-RPC.

```powershell
pnpm run build
$bankyNode = (Get-Command node -CommandType Application).Source
$bankyEntry = (Resolve-Path -LiteralPath dist/index.js).Path
$bankyEnvFile = (Resolve-Path -LiteralPath .env).Path
codex mcp add banky --env "DOTENV_CONFIG_PATH=$bankyEnvFile" --env DOTENV_CONFIG_QUIET=true -- $bankyNode $bankyEntry
codex mcp get banky
```

Prossiga com o registro após um build bem-sucedido. Se faltar o `.env`, siga a configuração do README antes de registrar o servidor. Mantenha credenciais no arquivo local.

**Concluído quando** o registro `banky` estiver habilitado e uma nova sessão ou um cliente MCP confirmar a inicialização e a listagem das ferramentas. Essa verificação cobre o transporte stdio. A conectividade com o MySQL e com a Banky API exige uma chamada separada.
