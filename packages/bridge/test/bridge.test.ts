import { test } from 'node:test';
import assert from 'node:assert';
import { createServer } from 'node:http';
import { createBridge, importOpenAPI, adaptServer, generateOpenAPI, signWebhookPayload, verifyWebhookSignature, type BridgeServer } from '../src/index.js';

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

test('OpenAPI generation from registry + served docs JSON (auth by default with keys)', async () => {
  const server: BridgeServer = {
    query: () => null,
    act: () => null,
    registry: () => ({
      live: [{ name: 'tasks', description: 'All tasks', outputSchema: { type: 'array' } }],
      actions: [{
        name: 'createTask',
        inputSchema: { type: 'object', required: ['title'], properties: { title: { type: 'string' } } },
      }],
    }),
  };
  const bridge = createBridge(server, {
    rateLimit: false,
    apiKeys: { k: ['*'] },
    openapi: { title: 'Tasks API', version: '2.0.0' },
  });
  bridge.registerAction('imported', () => ({ ok: true }), { description: 'Local stub' });
  bridge.onWebhook('stripe', () => null, { secret: 'whsec' });

  const spec: any = bridge.openApiSpec();
  assert.equal(spec.openapi, '3.0.3');
  assert.equal(spec.info.title, 'Tasks API');
  assert.equal(spec.paths['/queries/tasks'].get.operationId, 'query_tasks');
  assert.equal(spec.paths['/queries/tasks'].get.summary, 'All tasks');
  assert.deepEqual(
    spec.paths['/queries/tasks'].get.responses[200].content['application/json'].schema.properties.data,
    { type: 'array' });
  assert.deepEqual(
    spec.paths['/actions/createTask'].post.requestBody.content['application/json'].schema.required,
    ['title']);
  assert.ok(spec.paths['/actions/imported'], 'local actions documented');
  assert.match(spec.paths['/webhooks/stripe'].post.summary, /HMAC/);
  assert.equal(spec.components.securitySchemes.ApiKeyAuth.name, 'x-api-key');
  assert.ok(spec.components.schemas.Error);

  const { base, close } = await serve(bridge);
  try {
    assert.equal((await fetch(`${base}/openapi.json`)).status, 401, 'docs need a key when apiKeys set');
    const res = await fetch(`${base}/openapi.json`, { headers: { 'x-api-key': 'k' } });
    assert.equal(res.status, 200);
    assert.equal((await res.json()).info.version, '2.0.0');
    assert.equal((await fetch(`${base}/docs.json`, { headers: { 'x-api-key': 'k' } })).status, 200);
  } finally { await close(); }

  // Open bridge: docs public; explicit lists document an opaque server.
  const open = createBridge(fakeServer().server, {
    rateLimit: false,
    openapi: { queries: ['tasks'], actions: [{ name: 'createTask' }] },
  });
  const served = await serve(open);
  try {
    const res = await fetch(`${served.base}/openapi.json`);
    assert.equal(res.status, 200);
    const doc: any = await res.json();
    assert.ok(doc.paths['/queries/tasks'] && doc.paths['/actions/createTask']);
    assert.equal(doc.components.securitySchemes, undefined);
  } finally { await served.close(); }

  // Pure generator + disabled docs route.
  assert.equal((generateOpenAPI({ live: [{ name: 'x' }] }) as any).paths['/queries/x'].get.operationId, 'query_x');
  const noDocs = await serve(createBridge(fakeServer().server, {
    rateLimit: false, openapi: { enabled: false },
  }));
  try {
    assert.equal((await fetch(`${noDocs.base}/openapi.json`)).status, 404);
  } finally { await noDocs.close(); }
});

test('CORS: off by default, preflight + actual when configured, origin allowlist', async () => {
  const { server } = fakeServer();
  const off = await serve(createBridge(server, { rateLimit: false }));
  try {
    const res = await fetch(`${off.base}/queries/tasks`, { headers: { origin: 'https://app.example' } });
    assert.equal(res.headers.get('access-control-allow-origin'), null);
  } finally { await off.close(); }

  const bridge = createBridge(server, {
    rateLimit: false,
    apiKeys: { k: ['*'] },
    cors: { origins: ['https://app.example'], credentials: true, maxAgeSec: 60 },
  });
  const { base, close } = await serve(bridge);
  try {
    // Preflight needs no api key.
    let res = await fetch(`${base}/actions/createTask`, {
      method: 'OPTIONS',
      headers: {
        origin: 'https://app.example',
        'access-control-request-method': 'POST',
        'access-control-request-headers': 'content-type, x-api-key',
      },
    });
    assert.equal(res.status, 204);
    assert.equal(res.headers.get('access-control-allow-origin'), 'https://app.example');
    assert.equal(res.headers.get('access-control-allow-credentials'), 'true');
    assert.match(res.headers.get('access-control-allow-methods')!, /POST/);
    assert.match(res.headers.get('access-control-allow-headers')!, /x-api-key/);
    assert.equal(res.headers.get('access-control-max-age'), '60');

    // Actual request from allowed origin (and on error responses too).
    res = await fetch(`${base}/queries/tasks`, {
      headers: { origin: 'https://app.example', 'x-api-key': 'k' },
    });
    assert.equal(res.headers.get('access-control-allow-origin'), 'https://app.example');
    res = await fetch(`${base}/queries/nope`, {
      headers: { origin: 'https://app.example', 'x-api-key': 'k' },
    });
    assert.equal(res.status, 404);
    assert.equal(res.headers.get('access-control-allow-origin'), 'https://app.example');

    // Disallowed origin: no ACAO on preflight or actual.
    res = await fetch(`${base}/queries/tasks`, {
      method: 'OPTIONS',
      headers: { origin: 'https://evil.example', 'access-control-request-method': 'GET' },
    });
    assert.equal(res.headers.get('access-control-allow-origin'), null);
    res = await fetch(`${base}/queries/tasks`, {
      headers: { origin: 'https://evil.example', 'x-api-key': 'k' },
    });
    assert.equal(res.headers.get('access-control-allow-origin'), null);
  } finally { await close(); }

  const anyOrigin = await serve(createBridge(server, { rateLimit: false, cors: true }));
  try {
    const res = await fetch(`${anyOrigin.base}/queries/tasks`, { headers: { origin: 'https://x.example' } });
    assert.equal(res.headers.get('access-control-allow-origin'), '*');
  } finally { await anyOrigin.close(); }
});

test('webhook HMAC: valid passes, missing/tampered/stale rejected 401', async () => {
  const { server } = fakeServer();
  const bridge = createBridge(server, { rateLimit: false });
  let calls = 0;
  bridge.onWebhook('signed', () => { calls++; return { ok: true }; }, { secret: 'whsec_test' });
  const { base, close } = await serve(bridge);
  const body = JSON.stringify({ event: 'paid', amount: 10 });
  const post = (headers: Record<string, string>, payload = body) =>
    fetch(`${base}/webhooks/signed`, { method: 'POST', headers, body: payload });
  try {
    let res = await post({ 'x-restless-signature': signWebhookPayload('whsec_test', body) });
    assert.equal(res.status, 200);
    assert.equal(calls, 1);

    res = await post({});
    assert.equal(res.status, 401);
    assert.equal((await res.json()).error.code, 'unauthorized');

    res = await post({ 'x-restless-signature': signWebhookPayload('wrong', body) });
    assert.equal(res.status, 401);

    res = await post(
      { 'x-restless-signature': signWebhookPayload('whsec_test', body) },
      JSON.stringify({ event: 'paid', amount: 9999 }));
    assert.equal(res.status, 401, 'tampered body rejected');
    assert.equal(calls, 1, 'handler never ran for bad signatures');

    const now = Math.floor(Date.now() / 1000);
    res = await post({ 'x-restless-signature': signWebhookPayload('whsec_test', body, now) });
    assert.equal(res.status, 200, 'timestamped signature inside window');
    res = await post({ 'x-restless-signature': signWebhookPayload('whsec_test', body, now - 3600) });
    assert.equal(res.status, 401, 'stale timestamp rejected');
  } finally { await close(); }

  // Helper round-trips + bare hex.
  const sig = signWebhookPayload('s', 'hello');
  assert.ok(verifyWebhookSignature('s', 'hello', sig));
  assert.ok(verifyWebhookSignature('s', 'hello', sig.slice('sha256='.length)));
  assert.ok(!verifyWebhookSignature('s', 'hellx', sig));
  assert.ok(!verifyWebhookSignature('s', 'hello', undefined));
  assert.ok(!verifyWebhookSignature('s', 'hello', 'sha256=zzzz'));
});

test('consistent REST error shape on every failure mode', async () => {
  const { server } = fakeServer();
  const bridge = createBridge(server, {
    apiKeys: { read: ['query:tasks'] },
    rateLimit: { capacity: 100, refillPerSec: 100 },
    maxBodyBytes: 16,
  });
  bridge.onWebhook('boom', () => { throw new Error('secret internals'); });
  const { base, close } = await serve(bridge);
  const check = async (res: Response, status: number, code: string) => {
    assert.equal(res.status, status);
    const body: any = await res.json();
    assert.deepEqual(Object.keys(body), ['error']);
    assert.equal(body.error.code, code);
    assert.equal(typeof body.error.message, 'string');
    assert.equal(body.error.status, status);
    assert.equal(body.error.requestId, res.headers.get('x-request-id'));
    assert.ok(body.error.requestId.length > 0);
    return body;
  };
  try {
    await check(await fetch(`${base}/nope`), 404, 'not_found');
    await check(await fetch(`${base}/queries/tasks`, { method: 'POST' }), 405, 'method_not_allowed');
    await check(await fetch(`${base}/queries/tasks`), 401, 'unauthorized');
    await check(await fetch(`${base}/actions/createTask`, {
      method: 'POST', headers: { 'x-api-key': 'read' }, body: '{}',
    }), 403, 'forbidden');
    await check(await fetch(`${base}/queries/echo?args=nope`, {
      headers: { 'x-api-key': 'read' },
    }), 403, 'forbidden'); // scope checked before args parse
    await check(await fetch(`${base}/webhooks/boom`, { method: 'POST', body: '{}' }), 500, 'internal')
      .then((b) => assert.ok(!JSON.stringify(b).includes('secret internals'), 'no leak'));
    await check(await fetch(`${base}/webhooks/boom`, {
      method: 'POST', body: 'x'.repeat(64),
    }), 413, 'payload_too_large');
    await check(await fetch(`${base}/queries/%E0%A4%A`, {
      headers: { 'x-api-key': 'read' },
    }), 400, 'bad_request');
  } finally { await close(); }
});

test('action Idempotency-Key forwarded; x-session-id becomes ctx.sessionId', async () => {
  const seen: any[] = [];
  const server: BridgeServer = {
    query: () => null,
    act: (name, args, ctx, idempotencyKey) => { seen.push({ name, ctx, idempotencyKey }); return {}; },
  };
  const { base, close } = await serve(createBridge(server, { rateLimit: false }));
  try {
    await fetch(`${base}/actions/doThing`, {
      method: 'POST',
      headers: { 'idempotency-key': 'key-1', 'x-session-id': 'sess-9' },
      body: '{}',
    });
    assert.equal(seen[0].idempotencyKey, 'key-1');
    assert.equal(seen[0].ctx.sessionId, 'sess-9');
  } finally { await close(); }
});
