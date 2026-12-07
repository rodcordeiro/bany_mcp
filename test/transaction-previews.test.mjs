import assert from 'node:assert/strict';
import { once } from 'node:events';
import { createServer } from 'node:http';
import { test } from 'node:test';

import { Client } from '@modelcontextprotocol/sdk/client/index.js';
import { StdioClientTransport } from '@modelcontextprotocol/sdk/client/stdio.js';

test('prepares through stdio using only the authenticated catalog', async t => {
  let loginCount = 0;
  const transactionWrites = [];
  const fixture = createServer(async (request, response) => {
    const { pathname, searchParams } = new URL(request.url, 'http://localhost');
    const reply = (data, status = 200) => {
      response.writeHead(status, { 'content-type': 'application/json' });
      response.end(JSON.stringify(data));
    };

    if (pathname === '/api/v1/auth/login') {
      let body = '';
      for await (const chunk of request) body += chunk;
      assert.deepEqual(JSON.parse(body), { username: 'test-login', password: 'secret-fixture' });
      loginCount += 1;
      return reply({ accessToken: `fixture-token-${loginCount}` });
    }

    if (request.headers.authorization === 'Bearer fixture-token-1') {
      return reply({ detail: 'secret-fixture' }, 401);
    }

    switch (pathname) {
      case '/api/v1/accounts': {
        const currentPage = Number(searchParams.get('page'));
        return reply({
          items: [{ id: `account-${currentPage}`, name: 'Carteira' }],
          meta: { currentPage, hasNext: currentPage === 1 },
        });
      }
      case '/api/v1/categories':
        return reply({
          items: [
            { id: 'income', name: 'Crédito', positive: true, internal: false },
            {
              id: 'internal',
              name: 'Transferência',
              positive: false,
              internal: true,
              subcategories: [{ id: 'food', name: 'Alimentação', positive: false, internal: false }],
            },
          ],
          meta: { currentPage: 1, hasNext: false },
        });
      case '/api/v1/users/me':
        return reply({ id: 'authenticated-user' });
      default:
        transactionWrites.push(pathname);
        return reply({}, 404);
    }
  });
  t.after(() => new Promise(resolve => fixture.close(resolve)));
  fixture.listen(0, '127.0.0.1');
  await once(fixture, 'listening');

  const env = Object.fromEntries(Object.entries(process.env).filter(([, value]) => value !== undefined));
  const transport = new StdioClientTransport({
    command: process.execPath,
    args: ['dist/index.js'],
    env: {
      ...env,
      DB_HOST: '127.0.0.1',
      DB_USER: 'fixture-user',
      DB_NAME: 'fixture',
      DEFAULT_OWNER_ID: 'unrelated-analytics-owner',
      BANKY_API_URL: `http://127.0.0.1:${fixture.address().port}/api/v1`,
      BANKY_API_USERNAME: 'test-login',
      BANKY_API_PASSWORD: 'secret-fixture',
      BANKY_TRANSACTION_WRITES: 'true',
    },
  });
  const client = new Client({ name: 'preview-test', version: '0.0.0' });
  t.after(() => client.close());
  await client.connect(transport);

  const { tools } = await client.listTools();
  assert.ok(tools.some(tool => tool.name === 'transactions_prepare'));

  async function prepare(args) {
    const result = await client.callTool({ name: 'transactions_prepare', arguments: args });
    assert.notEqual(result.isError, true);
    assert.equal(result.content[0].type, 'text');
    assert.doesNotMatch(result.content[0].text, /secret-fixture|fixture-token|unrelated-analytics-owner|authenticated-user/);
    return JSON.parse(result.content[0].text);
  }

  const debit = { direction: 'debit', value: 12.5, description: 'Almoço', category: 'alimentacao' };
  for (const invalid of [
    { ...debit, description: '   ' },
    { ...debit, description: 'é'.repeat(256) },
    { ...debit, date: '1970-01-01' },
    { ...debit, date: '2038-01-20' },
    { ...debit, date: '2038-02-30' },
  ]) {
    const result = await prepare(invalid);
    assert.equal(result.status, 'invalid_input');
    assert.equal(result.guidance.length, 1);
  }
  assert.equal(loginCount, 0);

  assert.deepEqual((await prepare({ ...debit, account: 'Carteira' })).accounts, [
    { id: 'account-1', name: 'Carteira' },
    { id: 'account-2', name: 'Carteira' },
  ]);
  const preview = await prepare({ ...debit, account: 'account-2' });
  assert.equal(preview.status, 'awaiting_confirmation');
  assert.equal(preview.direction, 'debit');
  assert.deepEqual(preview.category, { id: 'food', name: 'Alimentação' });
  assert.equal(preview.account.id, 'account-2');
  assert.match(preview.reference, /^[\da-f-]{36}$/i);

  const now = new Date();
  const month = String(now.getMonth() + 1).padStart(2, '0');
  const day = String(now.getDate()).padStart(2, '0');
  assert.equal(preview.date, `${now.getFullYear()}-${month}-${day}`);
  const lifetime = Date.parse(preview.expiresAt) - now.getTime();
  assert.ok(lifetime > 590_000 && lifetime <= 600_000);
  const boundaryPreview = await prepare({
    ...debit, account: 'account-2', description: '🍽'.repeat(255), date: '2038-01-19',
  });
  assert.equal(boundaryPreview.status, 'awaiting_confirmation');
  assert.equal(boundaryPreview.date, '2038-01-19');
  assert.equal(loginCount, 2);
  assert.deepEqual(transactionWrites, []);
});
