import assert from 'node:assert/strict';
import { once } from 'node:events';
import { mkdtemp, readFile, rm, writeFile } from 'node:fs/promises';
import { createServer } from 'node:http';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { test } from 'node:test';

import { Client } from '@modelcontextprotocol/sdk/client/index.js';
import { StdioClientTransport } from '@modelcontextprotocol/sdk/client/stdio.js';

test('confirms and reconciles through stdio without repeating a transaction write', async t => {
  const root = await mkdtemp(join(tmpdir(), 'banky-operations-'));
  const state = join(root, 'operations');
  const clockFlag = join(root, 'expire-preview');
  t.after(() => rm(root, { recursive: true, force: true }));

  const transactions = new Map();
  const receivedPosts = [];
  let supportRecovery = true;
  let loseResponse = false;
  let hideResult = false;
  let owner = 'test-owner';
  let journal;
  const fixture = createServer(async (request, response) => {
    const { pathname } = new URL(request.url, 'http://localhost');
    const reply = (data, status = 200) => {
      response.writeHead(status, { 'content-type': 'application/json' });
      response.end(JSON.stringify(data));
    };
    switch (pathname) {
      case '/api/v1/auth/login':
        return reply({ accessToken: 'secret-token' });
      case '/api/v1/users/me':
        return reply({ id: owner });
      case '/api/v1/accounts':
        return reply({
          items: [{ id: 'wallet', name: 'Carteira' }],
          meta: { currentPage: 1, hasNext: false },
        });
      case '/api/v1/categories':
        return reply({
          items: [
            { id: 'income', name: 'Receita', positive: true, internal: false },
            { id: 'food', name: 'Alimentação', positive: false, internal: false },
          ],
          meta: { currentPage: 1, hasNext: false },
        });
      case '/api/v1/transactions': {
        assert.equal(request.method, 'POST');
        const key = request.headers['idempotency-key'];
        assert.match(key, /^[\da-f-]{36}$/i);
        journal = JSON.parse(await readFile(join(state, `${key}.json`), 'utf8'));
        let body = '';
        for await (const chunk of request) body += chunk;
        receivedPosts.push({ key, body: JSON.parse(body) });
        transactions.set(key, `txn-${transactions.size + 1}`);
        if (loseResponse) return response.destroy();
        return reply({ id: transactions.get(key), secret: 'secret-token' }, 201);
      }
      default: {
        assert.equal(request.method, 'GET');
        const key = pathname.match(/^\/api\/v1\/transactions\/operations\/([\da-f-]{36})$/i)?.[1];
        if (!key || !supportRecovery) return reply({ message: 'secret-password' }, 404);
        if (!transactions.has(key) || hideResult) return reply({ status: 'indeterminate' });
        return reply({ status: 'completed', transactionId: transactions.get(key), secret: 'secret-token' });
      }
    }
  });
  t.after(() => new Promise(resolve => fixture.close(resolve)));
  fixture.listen(0, '127.0.0.1');
  await once(fixture, 'listening');
  const inherited = Object.fromEntries(Object.entries(process.env).filter(([, value]) => value !== undefined));
  const clockOverride = `import { existsSync } from 'node:fs'; const realNow = Date.now; Date.now = () => realNow() + (existsSync(${JSON.stringify(clockFlag)}) ? 610000 : 0);`;
  let client;
  t.after(() => client?.close());

  async function restart(writesEnabled = true) {
    await client?.close();
    client = new Client({ name: 'registration-test', version: '0.0.0' });
    await client.connect(new StdioClientTransport({
      command: process.execPath,
      args: ['--import', 'data:text/javascript,' + encodeURIComponent(clockOverride), 'dist/index.js'],
      env: {
        ...inherited,
        DB_HOST: '127.0.0.1',
        DB_USER: 'fixture-user',
        DB_NAME: 'fixture',
        BANKY_API_URL: `http://127.0.0.1:${fixture.address().port}/api/v1`,
        BANKY_API_USERNAME: 'test-login',
        BANKY_API_PASSWORD: 'secret-password',
        BANKY_TRANSACTION_WRITES: String(writesEnabled),
        BANKY_OPERATION_STATE_DIR: state,
      },
    }));
  }

  async function call(tool, args) {
    const result = await client.callTool({ name: `transactions_${tool}`, arguments: args });
    assert.notEqual(result.isError, true);
    const output = result.content[0].text;
    assert.doesNotMatch(output, /secret-password|secret-token|test-owner/);
    return JSON.parse(output);
  }

  const debit = { direction: 'debit', value: 12.5, description: 'Almoço', date: '2026-12-07' };
  await restart();
  const beforeRestart = await call('prepare', debit);
  await restart();
  assert.equal((await call('confirm', { reference: beforeRestart.reference })).status, 'invalid_preview');

  const expiring = await call('prepare', debit);
  await writeFile(clockFlag, '');
  assert.equal((await call('confirm', { reference: expiring.reference })).status, 'invalid_preview');
  await rm(clockFlag);

  const superseded = await call('prepare', debit);
  const ready = await call('prepare', { ...debit, value: 14 });
  assert.equal((await call('confirm', { reference: superseded.reference })).status, 'invalid_preview');
  assert.equal((await call('confirm', { reference: ready.reference, value: 50 })).status, 'invalid_input');
  supportRecovery = false;
  assert.equal((await call('confirm', { reference: ready.reference })).status, 'api_unavailable');
  assert.deepEqual(receivedPosts, []);

  supportRecovery = true;
  const ref = { reference: ready.reference };
  const confirmations = await Promise.all([call('confirm', ref), call('confirm', ref)]);
  assert.ok(confirmations.some(result => result.status === 'completed'));
  assert.deepEqual(await call('confirm', ref), { status: 'completed', transactionId: 'txn-1' });
  assert.deepEqual(receivedPosts, [{
    key: ready.reference,
    body: {
      description: debit.description,
      account: 'wallet',
      category: 'food',
      date: debit.date,
      value: 14,
      expectedDirection: 'debit',
    },
  }]);
  assert.deepEqual(Object.keys(journal).sort(), ['apiIdentity', 'ownerId']);
  assert.equal(journal.ownerId, 'test-owner');
  assert.match(journal.apiIdentity, /^[\da-f]{64}$/);

  loseResponse = true;
  hideResult = true;
  const credit = await call('prepare', { ...debit, direction: 'credit', description: 'Salário' });
  const creditRef = { reference: credit.reference };
  assert.equal((await call('confirm', creditRef)).status, 'indeterminate');
  assert.equal((await call('recover', creditRef)).status, 'indeterminate');
  assert.equal(receivedPosts.length, 2);
  assert.equal(receivedPosts[1].body.expectedDirection, 'credit');
  assert.equal(receivedPosts[1].body.category, 'income');

  await restart(false);
  const { tools } = await client.listTools();
  assert.ok(tools.some(tool => tool.name === 'transactions_recover'));
  assert.ok(!tools.some(tool => ['transactions_prepare', 'transactions_confirm'].includes(tool.name)));
  for (const [name, args] of [
    ['transactions_prepare', debit],
    ['transactions_confirm', creditRef],
  ]) {
    const result = await client.callTool({ name, arguments: args });
    assert.equal(result.isError, true);
    assert.match(result.content[0].text, /writes are disabled/);
  }
  hideResult = false;
  owner = 'unrelated-owner';
  assert.equal((await call('recover', creditRef)).status, 'indeterminate');
  owner = 'test-owner';
  assert.deepEqual(await call('recover', creditRef), { status: 'completed', transactionId: 'txn-2' });
  await restart();
  assert.deepEqual(await call('confirm', creditRef), { status: 'completed', transactionId: 'txn-2' });
  assert.equal(receivedPosts.length, 2);
});
