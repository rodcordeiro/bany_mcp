# Cadastro de transações pela Banky API

## Status

Decisão aprovada. Implementação disponível na API 1.6.0 e no MCP 0.3.0 após a publicação das versões.

## Contexto

O titular quer cadastrar créditos e débitos pelo chat no seu MCP local. As ferramentas analíticas usam MySQL diretamente com acesso somente leitura. A Banky API oferece `POST /api/v1/transactions` com JWT e obtém o titular do usuário autenticado. Antes desta decisão, o serviço gravava a transação antes de disparar a atualização do saldo e consultava conta e categoria por ID.

## Decisão

O `bany_mcp` usa a rota existente da `banky_api` para gravar o lançamento após a confirmação explícita. A API valida se a conta e a categoria podem ser usadas pelo titular autenticado e grava o lançamento e o ajuste de saldo na mesma transação de banco de dados. Reenviar a mesma confirmação produz no máximo um lançamento e um ajuste de saldo.

O titular configura o usuário e a senha do Banky no `.env` do MCP local. O MCP usa o login existente da API quando precisar de uma sessão autenticada e repete o login se a sessão expirar. O arquivo fica fora do Git, com acesso restrito ao usuário local. O `.env.example` documenta apenas os nomes das variáveis. Credenciais e tokens ficam fora do chat, dos argumentos das ferramentas e dos logs.

A prévia vincula a confirmação aos dados exibidos e expira após dez minutos. Alterar os dados ou reiniciar o MCP exige nova prévia para um lançamento que ainda aguarda confirmação.

Se a resposta da gravação se perder após a confirmação, o MCP verifica o resultado da mesma operação antes de oferecer um novo lançamento. Essa recuperação também funciona após reiniciar o MCP.

## Consequências

- O cadastro depende de autenticação e disponibilidade da API. A credencial MySQL do MCP mantém acesso somente leitura.
- A garantia contra duplicatas precisa cobrir chamadas concorrentes e falhas em que a API grava, mas a resposta não chega ao MCP.
- A atualização da API é pré-requisito para habilitar a escrita no MCP.
- Este ADR revisa a decisão [MCP lê MySQL](mysql-direto-nao-http.md) para o fluxo de cadastro.
