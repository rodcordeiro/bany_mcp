# Cadastro de créditos e débitos pelo Banky MCP

**Triage** `ready-for-agent`  
**Status** Desenho aprovado. Implementação pendente.  
**Decisão** [ADR de cadastro pela API](../../docs/adrs/0001-cadastro-de-transacoes-pela-api.md)  
**Vocabulário** [Contexto do Banky MCP](../../CONTEXT.md)

## Problema e solução

O titular consulta transações pelo chat e precisa abrir outra interface para registrar um crédito ou débito. O `bany_mcp` local permitirá preparar, revisar e confirmar um lançamento individual. A Banky API fará a gravação e o ajuste de saldo. A mesma confirmação pode ser recuperada após uma falha de comunicação sem aplicar o lançamento duas vezes.

## Histórias de usuário

1. Como titular, quero pedir pelo chat um crédito ou um débito, para registrar a movimentação sem abrir o app.
2. Como titular, quero receber sugestões claras de conta e categoria, para completar o lançamento com menos perguntas.
3. Como titular, quero escolher quando houver dúvida sobre a conta ou a categoria, para lançar no lugar certo.
4. Como titular, quero que a prévia use hoje se eu omitir a data, para registrar movimentações do dia com menos digitação.
5. Como titular, quero revisar o sentido, valor, conta, categoria, data e descrição, para identificar erros antes da gravação.
6. Como titular, quero aprovar explicitamente a prévia, para decidir quando o lançamento será gravado.
7. Como titular, quero uma nova prévia se eu editar os dados, se a anterior vencer ou se o MCP reiniciar antes da confirmação, para revisar os dados válidos antes de gravar.
8. Como titular, quero que o lançamento afete apenas uma conta e uma categoria acessíveis à minha conta Banky, para que a gravação respeite minhas permissões.
9. Como titular, quero que o saldo seja ajustado junto com a gravação, para que ambos representem a mesma movimentação.
10. Como titular, quero receber o identificador da transação gravada, para poder localizá-la depois.
11. Como titular, quero que uma confirmação repetida produza um único lançamento, para evitar duplicatas.
12. Como titular, quero verificar uma confirmação sem resposta, inclusive depois de reiniciar, para saber se o lançamento foi gravado antes de repetir o pedido.
13. Como titular, quero configurar meu login no MCP local, para que ele grave em meu nome sem pedir minha senha no chat.
14. Como titular, quero saber quando a minha sessão ou os dados impedem a gravação, para corrigir o problema sem precisar adivinhar o resultado.

## Decisões de implementação

### bany_mcp

- Preservar `stdio` e o acesso MySQL somente leitura para a superfície analítica. A escrita usa a Banky API. O titular da operação vem da sessão autenticada, independentemente de `DEFAULT_OWNER_ID` ou dos filtros das consultas existentes.
- Configurar URL da API, usuário e senha no ambiente local. Documentar os nomes no `.env.example`. Manter o `.env` ignorado pelo Git e com acesso restrito ao usuário local. Usar `POST /api/v1/auth/login` quando a escrita precisar de sessão e repetir o login após expiração. Excluir credenciais e tokens de ferramentas, prévias, logs e erros.
- Resolver conta e categoria entre opções acessíveis ao titular autenticado. Quando houver ambiguidade ou faltar informação necessária, retornar a informação que o chat precisa pedir. A data omitida usa a data civil local, exibida na prévia. O valor é um montante positivo e finito. O sentido vem da categoria e deve corresponder ao crédito ou débito solicitado.
- Expor operações MCP distintas para preparar, confirmar e recuperar o resultado. Preparar retorna referência opaca, prazo e os campos da prévia, sem gravar a transação. Confirmar recebe a referência da prévia exibida após a aprovação explícita do titular, sem campos que substituam os dados preparados. Mudança de dados invalida a prévia anterior. Prévia sem confirmação expira em dez minutos e é descartada quando o processo reinicia.
- Antes do envio da confirmação, guardar de forma recuperável a referência da operação, sua identidade autenticada e o mínimo necessário para reconciliar a tentativa após reinício. A recuperação usa a mesma identidade da operação e não grava uma nova transação. Erro de comunicação mantém o resultado indeterminado até a reconciliação. A resposta confirma sucesso somente quando a API comprovar a gravação e deve trazer o ID da transação. Enquanto houver dúvida sobre a mesma movimentação, orientar a recuperar o resultado em vez de abrir outro lançamento.

### banky_api

- Manter `POST /api/v1/transactions` com JWT e com o titular obtido do usuário autenticado. O corpo atual contém `description`, `account`, `category`, `date`, `value` e `id` opcional. Preservar o formato e o status `201` de criação para os consumidores atuais.
- Validar antes da gravação a conta do titular e a permissão de uso da categoria conforme as regras do catálogo. Efetuar a inclusão e o ajuste de saldo em uma única transação MySQL. Realizar o ajuste de forma segura sob concorrência. Em caso de falha, reverter ambos. O sentido usa `Category.positive`.
- Dar à confirmação uma chave estável reconhecida pela API. Restringir chave e recuperação ao titular autenticado. A repetição com os mesmos dados recupera a transação original. A mesma chave com dados diferentes gera conflito. A garantia inclui concorrência e perda da resposta após o commit. O `id` opcional do DTO, por si só, não estabelece essa garantia.
- Providenciar consulta autenticada do resultado pela referência da operação. Distinguir gravação concluída, ausência de resultado conclusivo e falha definitiva. A ausência momentânea de um registro não comprova falha enquanto a gravação original puder estar em andamento. Documentar o contrato aditivo adotado para chave e consulta, incluindo erros e compatibilidade. Tecnicamente, a persistência da idempotência deve ter unicidade no banco e combinar seu estado de sucesso com a transação financeira. A implementação deve justificar qualquer mudança de esquema antes de incluí-la.

### Entrega e rollback

- Entregar a garantia de autorização, atomicidade, idempotência e recuperação na API antes de habilitar as ferramentas de cadastro no MCP.
- Em rollback, desabilitar primeiro o cadastro no MCP e preservar a recuperação das confirmações em andamento. Lançamentos já concluídos continuam no histórico. Verificar a compatibilidade da API com os consumidores atuais antes de publicar.

## Decisões de teste e aceite

- Usar o seam HTTP do Jest e2e em `banky_api/test`, com banco MySQL de teste. Verificar crédito e débito, titular vindo do JWT, conta alheia, categoria inacessível, rollback quando o ajuste falhar, duas operações distintas concorrentes e repetição concorrente da mesma operação. Verificar também conflito de payload sob a mesma chave, isolamento da consulta de recuperação e compatibilidade de um cliente sem referência de confirmação.
- Exercitar o MCP pelo cliente SDK via `stdio`, com uma API de teste controlada pela interface HTTP. Cobrir login e reautenticação, pedido ambíguo, data omitida, prévia sem escrita, confirmação inválida ou vencida, alteração de dados, perda da prévia no reinício e recuperação de confirmação após resposta perdida e reinício. Conferir que erros e respostas do protocolo não contêm segredos.
- Fazer um smoke integrado do MCP com a API e banco isolados. Criar um crédito e um débito, confirmar cada um, consultar os respectivos IDs e verificar um único ajuste por operação. Simular perda da resposta após a gravação e conferir que a recuperação devolve o ID original. Executar os checks dos dois checkouts.

## Fora de escopo

- Transferências entre contas, pagamento de faturas, lançamento em lote, edição e exclusão pelo MCP.
- Hospedagem pública do MCP, suporte multiusuário e alterações no app móvel.
- Escrita direta pelo usuário MySQL do MCP e mudanças nas ferramentas de feedback ou treino.
