import { test } from 'node:test';
import assert from 'node:assert';
import { createServer } from 'node:http';
import { createBridge, importOpenAPI, adaptServer, type BridgeServer } from '../src/index.js';

/** Fake implementing the minimal BridgeServer interface (core server not merged yet). */
function fakeServer() {
  const state = { tasks: [{ id: 1, title: 'one', done: false }], published: [] as (string | undefined)[] };
  const server: BridgeServer = {
    query(name, args) {
      if (name === 'tasks') return state.tasks;
      if (name === 'echo') return args;
      const e = new Error(`unknown query ${name}`) as Error & { code: string };
      e.code = 'not_found';
      throw e;
    },
    act(name, args) {
      if (name === 'createTask') {
        const task = { id: state.tasks.length + 1, title: (args as any).title, done: false };
        state.tasks.push(task);
        return task;
      }
      const e = new Error(`unknown action ${name}`) as Error & { code: string };
      e.code = 'not_found';
      throw e;
    },
    publish(q) { state.published.push(q); },
  };
  return { server, state };
}

async function serve(bridge: ReturnType<typeof createBridge>) {
  const { port, close } = await bridge.listen(0);
  return { base: `http://127.0.0.1:${port}`, close };
}

test('GET /queries/:name with args JSON, POST /actions/:name with body', async () => {
  const { server, state } = fakeServer();
  const { base, close } = await serve(createBridge(server, { rateLimit: false }));
  try {
    let res = await fetch(`${base}/queries/tasks`);
    assert.equal(res.status, 200);
    assert.deepEqual((await res.json()).data, state.tasks);

    res = await fetch(`${base}/queries/echo?args=${encodeURIComponent('{"a":1}')}`);
    assert.deepEqual((await res.json()).data, { a: 1 });

    res = await fetch(`${base}/actions/createTask`, {
      method: 'POST', headers: { 'content-type': 'application/json' },
      body: JSON.stringify({ title: 'two' }),
    });
    assert.equal(res.status, 200);
    assert.equal((await res.json()).data.title, 'two');
    assert.equal(state.tasks.length, 2);

    res = await fetch(`${base}/queries/nope`);
    assert.equal(res.status, 404);
    assert.equal((await res.json()).error.code, 'not_found');

    res = await fetch(`${base}/queries/echo?args=not-json`);
    assert.equal(res.status, 400);

    res = await fetch(`${base}/actions/createTask`, { method: 'POST', body: '{bad' });
    assert.equal(res.status, 400);

    res = await fetch(`${base}/queries/tasks`, { method: 'POST' });
    assert.equal(res.status, 405);
  } finally { await close(); }
});

test('x-api-key scopes: 401 missing/invalid, 403 wrong scope, wildcards pass', async () => {
  const { server } = fakeServer();
  const bridge = createBridge(server, {
    rateLimit: false,
    apiKeys: {
      'read-key': { scopes: ['query:tasks'] },
      'wild-key': ['query:*', 'action:createTask'],
      'admin-key': { scopes: ['*'], user: { id: 'root' } },
    },
  });
  const { base, close } = await serve(bridge);
  try {
    assert.equal((await fetch(`${base}/queries/tasks`)).status, 401);
    assert.equal((await fetch(`${base}/queries/tasks`, { headers: { 'x-api-key': 'nope' } })).status, 401);

    let res = await fetch(`${base}/queries/tasks`, { headers: { 'x-api-key': 'read-key' } });
    assert.equal(res.status, 200);

    res = await fetch(`${base}/actions/createTask`, {
      method: 'POST', headers: { 'x-api-key': 'read-key' }, body: '{"title":"x"}',
    });
    assert.equal(res.status, 403);
    assert.equal((await res.json()).error.code, 'forbidden');

    res = await fetch(`${base}/actions/createTask`, {
      method: 'POST', headers: { 'x-api-key': 'wild-key' }, body: '{"title":"x"}',
    });
    assert.equal(res.status, 200);

    res = await fetch(`${base}/queries/echo`, { headers: { 'x-api-key': 'admin-key' } });
    assert.equal(res.status, 200);
  } finally { await close(); }
});

test('token-bucket rate limit returns 429 with Retry-After', async () => {
  const { server } = fakeServer();
  const { base, close } = await serve(createBridge(server, {
    rateLimit: { capacity: 2, refillPerSec: 0.01 },
  }));
  try {
    assert.equal((await fetch(`${base}/queries/tasks`)).status, 200);
    assert.equal((await fetch(`${base}/queries/tasks`)).status, 200);
    const res = await fetch(`${base}/queries/tasks`);
    assert.equal(res.status, 429);
    assert.ok(Number(res.headers.get('retry-after')) >= 1);
    assert.equal((await res.json()).error.code, 'rate_limited');
  } finally { await close(); }
});

test('webhook inbox dedupes by Idempotency-Key and can publish', async () => {
  const { server, state } = fakeServer();
  const bridge = createBridge(server, { rateLimit: false });
  let calls = 0;
  bridge.onWebhook('stripe', async (payload, ctx) => {
    calls++;
    state.tasks.push({ id: 99, title: (payload as any).title, done: false });
    await ctx.publish('tasks');
    return { received: true };
  });
  const { base, close } = await serve(bridge);
  try {
    const post = (key?: string) => fetch(`${base}/webhooks/stripe`, {
      method: 'POST',
      headers: { 'content-type': 'application/json', ...(key ? { 'idempotency-key': key } : {}) },
      body: JSON.stringify({ title: 'paid' }),
    });
    let res = await post('evt-1');
    assert.equal(res.status, 200);
    assert.equal((await res.json()).deduped, false);

    res = await post('evt-1');
    assert.equal(res.headers.get('x-idempotent-replay'), 'true');
    assert.equal((await res.json()).deduped, true);
    assert.equal(calls, 1, 'handler ran once for duplicate delivery');
    assert.deepEqual(state.published, ['tasks']);

    res = await post('evt-2');
    assert.equal((await res.json()).deduped, false);
    assert.equal(calls, 2);

    res = await post(); // no key: processed, no dedupe
    assert.equal(calls, 3);

    res = await fetch(`${base}/webhooks/unknown`, { method: 'POST', body: '{}' });
    assert.equal(res.status, 404);
  } finally { await close(); }
});

test('webhook handler failure evicts idempotency key so retry reprocesses', async () => {
  const { server } = fakeServer();
  const bridge = createBridge(server, { rateLimit: false });
  let attempts = 0;
  bridge.onWebhook('flaky', () => {
    attempts++;
    if (attempts === 1) throw new Error('boom');
    return { ok: true };
  });
  const { base, close } = await serve(bridge);
  try {
    const post = () => fetch(`${base}/webhooks/flaky`, {
      method: 'POST', headers: { 'idempotency-key': 'k1' }, body: '{}',
    });
    assert.equal((await post()).status, 500);
    const res = await post();
    assert.equal(res.status, 200);
    assert.equal(attempts, 2);
  } finally { await close(); }
});

test('adaptServer: registries work, registrar-only server throws clearly', async () => {
  const adapted = adaptServer({
    liveQueries: new Map([['tasks', () => [{ id: 1 }]]]),
    actions: { ping: (args: any) => ({ pong: args }) },
    publish() {},
  });
  const { base, close } = await serve(createBridge(adapted, { rateLimit: false }));
  try {
    assert.deepEqual((await (await fetch(`${base}/queries/tasks`)).json()).data, [{ id: 1 }]);
    const res = await fetch(`${base}/actions/ping`, { method: 'POST', body: '{"x":2}' });
    assert.deepEqual((await res.json()).data, { pong: { x: 2 } });
  } finally { await close(); }

  assert.throws(
    () => adaptServer({ live() {}, action() {}, publish() {} }),
    /neither query\(\)\/act\(\) nor/,
  );
});

test('importOpenAPI stubs call a local upstream (path/query/body, errors)', async () => {
  const seen: { method?: string; url?: string; body?: string } = {};
  const upstream = createServer((req, res) => {
    let body = '';
    req.on('data', (c) => { body += c; });
    req.on('end', () => {
      seen.method = req.method; seen.url = req.url; seen.body = body;
      res.setHeader('content-type', 'application/json');
      if (req.url?.startsWith('/users/404')) { res.statusCode = 404; res.end('{"error":"no user"}'); }
      else if (req.method === 'POST') { res.statusCode = 201; res.end(JSON.stringify({ created: JSON.parse(body || '{}') })); }
      else res.end(JSON.stringify({ id: 7, name: 'Ada' }));
    });
  });
  await new Promise<void>((r) => upstream.listen(0, r));
  const upstreamPort = (upstream.address() as any).port;

  const spec = {
    servers: [{ url: `http://127.0.0.1:${upstreamPort}` }],
    paths: {
      '/users/{id}': { get: { operationId: 'getUser' } },
      '/users': { post: { operationId: 'createUser' } },
    },
  };
  const { server } = fakeServer();
  const bridge = createBridge(server, { rateLimit: false });
  importOpenAPI(spec, {
    operations: {
      getUser: { operationId: 'getUser' },
      createUser: { method: 'POST', path: '/users', queryParams: ['notify'] },
    },
  }).register(bridge);
  const { base, close } = await serve(bridge);
  try {
    let res = await fetch(`${base}/actions/getUser`, {
      method: 'POST', body: JSON.stringify({ id: 7, verbose: true }),
    });
    assert.equal(res.status, 200);
    assert.deepEqual((await res.json()).data, { id: 7, name: 'Ada' });
    assert.equal(seen.url, '/users/7?verbose=true');

    res = await fetch(`${base}/actions/createUser`, {
      method: 'POST', body: JSON.stringify({ name: 'Grace', notify: 'yes' }),
    });
    assert.equal(res.status, 200);
    assert.deepEqual((await res.json()).data, { created: { name: 'Grace' } });
    assert.equal(seen.url, '/users?notify=yes');
    assert.equal(seen.body, '{"name":"Grace"}');

    res = await fetch(`${base}/actions/getUser`, {
      method: 'POST', body: JSON.stringify({ id: 404 }),
    });
    assert.equal(res.status, 404, 'upstream status propagated');

    res = await fetch(`${base}/actions/getUser`, { method: 'POST', body: '{}' });
    assert.equal(res.status, 400, 'missing path param');
  } finally {
    await close();
    await new Promise<void>((r) => upstream.close(() => r()));
  }
});

test('importOpenAPI auto mode derives actions from operationIds', async () => {
  const imported = importOpenAPI(
    { paths: { '/ping': { get: { operationId: 'ping' } } } },
    { baseUrl: 'http://upstream.invalid', fetch: (async () =>
      new Response(JSON.stringify({ pong: true }), { status: 200 })) as typeof fetch },
  );
  assert.deepEqual(Object.keys(imported.actions), ['ping']);
  const ctx = { scopes: ['*'], source: 'openapi' as const, publish() {} };
  assert.deepEqual(await imported.actions.ping({}, ctx), { pong: true });
});
