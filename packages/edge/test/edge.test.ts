import assert from 'node:assert';
import { createHash, createHmac } from 'node:crypto';
import { createServer, type Server } from 'node:http';
import { after, before, test } from 'node:test';
import {
  canonicalJSON,
  createEdge,
  createEdgeAutoPublisher,
  type SignedChunk,
} from '../src/index.js';

const SECRET = 'test-secret-not-a-real-credential';

test('publish is content-addressed: same content, same hash, key order irrelevant', () => {
  const edge = createEdge({ secret: SECRET });
  const a = edge.publish('tasks', { board: 1 }, { items: [1, 2], title: 'x' });
  const b = edge.publish('tasks', { board: 1 }, { title: 'x', items: [1, 2] });
  assert.equal(a.hash, b.hash);
  assert.match(a.hash, /^[a-f0-9]{64}$/);
  assert.equal(a.url, `/edge/${a.hash}`);
  assert.equal(a.etag, `"${a.hash}"`);

  const changed = edge.publish('tasks', { board: 1 }, { items: [1, 2, 3], title: 'x' });
  assert.notEqual(changed.hash, a.hash);

  // Hash really is sha256 of the canonical JSON of the chunk.
  const expected = createHash('sha256')
    .update(canonicalJSON(a.chunk))
    .digest('hex');
  assert.equal(a.hash, expected);
  // Signature really is HMAC-SHA256 over the same canonical JSON.
  const expectedSig = createHmac('sha256', SECRET)
    .update(canonicalJSON(a.chunk))
    .digest('hex');
  assert.equal(a.signature, expectedSig);
});

test('canonicalJSON sorts nested keys and rejects non-JSON values', () => {
  assert.equal(
    canonicalJSON({ b: { d: 1, c: [true, null] }, a: 'x' }),
    '{"a":"x","b":{"c":[true,null],"d":1}}',
  );
  assert.throws(() => canonicalJSON({ a: undefined }), TypeError);
  assert.throws(() => canonicalJSON({ a: () => 1 }), TypeError);
  assert.throws(() => canonicalJSON(Number.NaN), TypeError);
  assert.throws(() => canonicalJSON({ when: new Date(0) }), TypeError);
  const circular: Record<string, unknown> = {};
  circular.self = circular;
  assert.throws(() => canonicalJSON(circular), TypeError);
});

test('verify accepts a genuine chunk and rejects every tampering', () => {
  const edge = createEdge({ secret: SECRET });
  const { signed } = edge.publish('tasks', {}, { count: 3 });
  assert.equal(edge.verify(signed), true);
  assert.equal(edge.verify(signed.chunk, signed.signature), true);

  const tamperedData: SignedChunk = structuredClone(signed);
  (tamperedData.chunk as { data: { count: number } }).data.count = 999;
  assert.equal(edge.verify(tamperedData), false, 'tampered data');

  const tamperedHash: SignedChunk = {
    ...signed,
    hash: '0'.repeat(64),
  };
  assert.equal(edge.verify(tamperedHash), false, 'tampered hash');

  const tamperedSig: SignedChunk = {
    ...signed,
    signature: 'f'.repeat(64),
  };
  assert.equal(edge.verify(tamperedSig), false, 'tampered signature');

  const other = createEdge({ secret: 'a-different-secret' });
  assert.equal(other.verify(signed), false, 'wrong secret');

  assert.equal(edge.verify(null as unknown as SignedChunk), false);
  assert.equal(edge.verify({} as SignedChunk), false);
});

test('publishDiff carries base + patch and verifies; bad base rejected', () => {
  const edge = createEdge({ secret: SECRET });
  const snap = edge.publish('tasks', {}, { items: ['a'] });
  const diff = edge.publishDiff({
    query: 'tasks',
    args: {},
    base: snap.hash,
    patch: [{ op: 'splice', path: ['items'], index: 1, deleteCount: 0, items: ['b'] }],
  });
  assert.equal(diff.chunk.kind, 'diff');
  assert.equal(edge.verify(diff.signed), true);
  assert.notEqual(diff.hash, snap.hash);

  // Positional form agrees with the object form.
  const diff2 = edge.publishDiff('tasks', {}, snap.hash, [
    { op: 'splice', path: ['items'], index: 1, deleteCount: 0, items: ['b'] },
  ]);
  assert.equal(diff2.hash, diff.hash);

  assert.throws(
    () => edge.publishDiff({ query: 'tasks', args: {}, base: 'nope', patch: [] }),
    TypeError,
  );
});

test('createEdge requires a secret; custom store is honoured', () => {
  assert.throws(() => createEdge({ secret: '' }), TypeError);
  assert.throws(
    () => createEdge({} as { secret: string }),
    TypeError,
  );
  const store = new Map<string, SignedChunk>();
  const edge = createEdge({ secret: SECRET, store });
  const { hash } = edge.publish('q', null, [1]);
  assert.equal(store.has(hash), true);
  assert.equal(edge.has(hash), true);
  assert.equal(edge.get(hash)?.chunk.kind, 'snapshot');
  assert.equal(edge.has('../../etc/passwd'), false);
  assert.equal(edge.get('not-a-hash'), undefined);
});

test('version distinguishes generations of identical data', () => {
  const edge = createEdge({ secret: SECRET });
  const v1 = edge.publish('q', {}, { n: 1 }, { version: 1 });
  const v2 = edge.publish('q', {}, { n: 1 }, { version: 2 });
  assert.notEqual(v1.hash, v2.hash);
});

// --- HTTP handler against a real server ---

let server: Server;
let base: string;
let publishedHash: string;
const httpEdge = createEdge({ secret: SECRET });

before(async () => {
  publishedHash = httpEdge.publish('tasks', { board: 7 }, { items: ['a', 'b'] }).hash;
  server = createServer(httpEdge.handler());
  await new Promise<void>((resolve) => server.listen(0, '127.0.0.1', resolve));
  const address = server.address();
  assert.ok(address && typeof address === 'object');
  base = `http://127.0.0.1:${address.port}`;
});

after(() => server.close());

test('handler serves chunk with ETag + SWR Cache-Control, body verifies', async () => {
  const res = await fetch(`${base}/edge/${publishedHash}`);
  assert.equal(res.status, 200);
  assert.equal(res.headers.get('etag'), `"${publishedHash}"`);
  const cacheControl = res.headers.get('cache-control') ?? '';
  assert.match(cacheControl, /public/);
  assert.match(cacheControl, /max-age=\d+/);
  assert.match(cacheControl, /stale-while-revalidate=\d+/);
  const body = (await res.json()) as SignedChunk;
  assert.equal(body.hash, publishedHash);
  assert.equal(httpEdge.verify(body), true);
});

test('handler answers 304 on If-None-Match (strong, weak, list, star)', async () => {
  for (const header of [
    `"${publishedHash}"`,
    `W/"${publishedHash}"`,
    `"${'0'.repeat(64)}", "${publishedHash}"`,
    '*',
  ]) {
    const res = await fetch(`${base}/edge/${publishedHash}`, {
      headers: { 'If-None-Match': header },
    });
    assert.equal(res.status, 304, header);
    assert.equal(res.headers.get('etag'), `"${publishedHash}"`);
    assert.match(res.headers.get('cache-control') ?? '', /stale-while-revalidate/);
    assert.equal(await res.text(), '');
  }
  const miss = await fetch(`${base}/edge/${publishedHash}`, {
    headers: { 'If-None-Match': `"${'0'.repeat(64)}"` },
  });
  assert.equal(miss.status, 200);
  await miss.text();
});

test('handler: HEAD, 404 unknown hash, 404 bad path, 405 write attempt', async () => {
  const head = await fetch(`${base}/edge/${publishedHash}`, { method: 'HEAD' });
  assert.equal(head.status, 200);
  assert.equal(head.headers.get('etag'), `"${publishedHash}"`);
  assert.equal(await head.text(), '');

  const unknown = await fetch(`${base}/edge/${'a'.repeat(64)}`);
  assert.equal(unknown.status, 404);
  assert.equal(unknown.headers.get('cache-control'), 'no-store');
  await unknown.text();

  const badPath = await fetch(`${base}/edge/not-a-hash`);
  assert.equal(badPath.status, 404);
  await badPath.text();

  const post = await fetch(`${base}/edge/${publishedHash}`, { method: 'POST' });
  assert.equal(post.status, 405);
  assert.equal(post.headers.get('allow'), 'GET, HEAD');
  await post.text();
});

test('handler honours custom maxAge / staleWhileRevalidate', async () => {
  const edge = createEdge({ secret: SECRET, maxAge: 60, staleWhileRevalidate: 30 });
  const { hash } = edge.publish('q', {}, 1);
  const srv = createServer(edge.handler());
  await new Promise<void>((resolve) => srv.listen(0, '127.0.0.1', resolve));
  try {
    const address = srv.address();
    assert.ok(address && typeof address === 'object');
    const res = await fetch(`http://127.0.0.1:${address.port}/edge/${hash}`);
    assert.equal(
      res.headers.get('cache-control'),
      'public, max-age=60, stale-while-revalidate=30',
    );
    await res.text();
  } finally {
    srv.close();
  }
});

// --- fix 4: seq, latest pointer, auto-publisher, cache headers ---

test('seq is part of the chunk; latest pointer tracks newest seq only', () => {
  const edge = createEdge({ secret: SECRET });
  const v1 = edge.publish('board', {}, { n: 1 }, { seq: 1 });
  const v2 = edge.publish('board', {}, { n: 2 }, { seq: 2 });
  assert.equal(v1.chunk.kind === 'snapshot' && v1.chunk.seq, 1);
  assert.notEqual(v1.hash, v2.hash);
  assert.equal(edge.latest('board', {})?.hash, v2.hash);
  assert.equal(edge.verify(v2.signed), true);

  // A stale republish must not move the pointer backwards.
  edge.publish('board', {}, { n: 1 }, { seq: 1 });
  assert.equal(edge.latest('board', {})?.hash, v2.hash);

  // Args variants are independent pointers.
  edge.publish('board', { id: 9 }, { n: 90 }, { seq: 3 });
  assert.equal(edge.latest('board', { id: 9 })?.chunk.kind, 'snapshot');
  assert.equal(edge.latest('board', {})?.hash, v2.hash);
  assert.equal(edge.latest('nope', {}), undefined);

  assert.throws(() => edge.publish('board', {}, {}, { seq: -1 }), TypeError);
  assert.throws(() => edge.publish('board', {}, {}, { seq: 1.5 }), TypeError);
});

test('snapshotUrl / template shape', () => {
  const edge = createEdge({ secret: SECRET });
  assert.equal(edge.snapshotUrl('board', {}), '/edge/latest/board?args=%7B%7D');
  assert.equal(
    edge.snapshotUrl('a/b', { x: 1 }),
    `/edge/latest/a%2Fb?args=${encodeURIComponent('{"x":1}')}`,
  );
  assert.equal(edge.snapshotUrlTemplate(), '/edge/latest/{query}?args={args}');
});

test('latest pointer: revalidation headers, ETag 304, moves on publish, 404 no-store', async () => {
  const edge = createEdge({ secret: SECRET });
  const first = edge.publish('board', {}, { n: 1 }, { seq: 1 });
  const srv = createServer(edge.handler());
  await new Promise<void>((resolve) => srv.listen(0, '127.0.0.1', resolve));
  try {
    const address = srv.address();
    assert.ok(address && typeof address === 'object');
    const base = `http://127.0.0.1:${address.port}`;
    const latestUrl = `${base}${edge.snapshotUrl('board', {})}`;

    const res = await fetch(latestUrl);
    assert.equal(res.status, 200);
    // Mutable pointer: revalidate (max-age=0) + SWR, strong ETag.
    assert.equal(
      res.headers.get('cache-control'),
      'public, max-age=0, stale-while-revalidate=30',
    );
    assert.equal(res.headers.get('etag'), first.etag);
    assert.equal(res.headers.get('content-location'), first.url);
    const body = (await res.json()) as SignedChunk;
    assert.equal(body.hash, first.hash);
    assert.equal(edge.verify(body), true);
    assert.equal(body.chunk.kind === 'snapshot' && body.chunk.seq, 1);

    const revalidated = await fetch(latestUrl, {
      headers: { 'If-None-Match': first.etag },
    });
    assert.equal(revalidated.status, 304);
    assert.equal(revalidated.headers.get('etag'), first.etag);
    assert.match(revalidated.headers.get('cache-control') ?? '', /max-age=0/);
    assert.equal(await revalidated.text(), '');

    // Publish a change: pointer moves, old ETag no longer matches,
    // and the old immutable chunk is still served with long cache.
    const second = edge.publish('board', {}, { n: 2 }, { seq: 2 });
    const moved = await fetch(latestUrl, {
      headers: { 'If-None-Match': first.etag },
    });
    assert.equal(moved.status, 200);
    assert.equal(moved.headers.get('etag'), second.etag);
    assert.equal(((await moved.json()) as SignedChunk).hash, second.hash);

    const immutable = await fetch(`${base}${first.url}`);
    assert.equal(immutable.status, 200);
    assert.equal(
      immutable.headers.get('cache-control'),
      'public, max-age=31536000, stale-while-revalidate=86400',
    );
    assert.equal(immutable.headers.get('etag'), first.etag);
    await immutable.text();

    const missing = await fetch(`${base}${edge.snapshotUrl('unknown', {})}`);
    assert.equal(missing.status, 404);
    assert.equal(missing.headers.get('cache-control'), 'no-store');
    await missing.text();

    const badArgs = await fetch(`${base}/edge/latest/board?args=not-json`);
    assert.equal(badArgs.status, 400);
    assert.equal(badArgs.headers.get('cache-control'), 'no-store');
    await badArgs.text();
  } finally {
    srv.close();
  }
});

test('createEdgeAutoPublisher adapts edge to the server hook shape', () => {
  const edge = createEdge({ secret: SECRET });
  const pub = createEdgeAutoPublisher(edge, { baseUrl: 'https://cdn.example.com/' });
  assert.equal(
    pub.snapshotUrlTemplate,
    'https://cdn.example.com/edge/latest/{query}?args={args}',
  );
  assert.equal(
    pub.snapshotUrl('board', {}),
    'https://cdn.example.com/edge/latest/board?args=%7B%7D',
  );
  const result = pub.publish('board', {}, { n: 1 }, { seq: 7 });
  assert.equal(result.chunk.kind === 'snapshot' && result.chunk.seq, 7);
  assert.equal(pub.latest('board', {})?.hash, result.hash);
  assert.equal(pub.edge, edge);

  const pathOnly = createEdgeAutoPublisher(createEdge({ secret: SECRET }));
  assert.equal(pathOnly.snapshotUrlTemplate, '/edge/latest/{query}?args={args}');
});

// --- issue #28: gzip/br content negotiation ---

import { request as httpRequest } from 'node:http';
import { brotliDecompressSync, gunzipSync } from 'node:zlib';
import { negotiateContentEncoding } from '../src/index.js';

interface RawResponse {
  status: number;
  headers: Record<string, string | string[] | undefined>;
  body: Buffer;
}
function rawGet(url: string, headers: Record<string, string> = {}, method = 'GET'): Promise<RawResponse> {
  return new Promise((resolve, reject) => {
    const req = httpRequest(url, { method, headers }, (res) => {
      const chunks: Buffer[] = [];
      res.on('data', (c) => chunks.push(c as Buffer));
      res.on('end', () =>
        resolve({ status: res.statusCode ?? 0, headers: res.headers, body: Buffer.concat(chunks) }),
      );
    });
    req.on('error', reject);
    req.end();
  });
}

const bigBoard = {
  tasks: Array.from({ length: 100 }, (_, i) => ({
    id: `t-${i}`,
    title: `Task ${i} with a realistic title`,
    column: ['todo', 'doing', 'done'][i % 3],
    assignee: 'team',
  })),
};

async function withEdgeServer(
  edgeOpts: Parameters<typeof createEdge>[0],
  fn: (base: string, edge: ReturnType<typeof createEdge>) => Promise<void>,
): Promise<void> {
  const edge = createEdge(edgeOpts);
  const srv = createServer(edge.handler());
  await new Promise<void>((resolve) => srv.listen(0, '127.0.0.1', resolve));
  try {
    const address = srv.address();
    assert.ok(address && typeof address === 'object');
    await fn(`http://127.0.0.1:${address.port}`, edge);
  } finally {
    srv.close();
  }
}

test('negotiateContentEncoding: q-values, wildcard, identity refusal', () => {
  assert.equal(negotiateContentEncoding(undefined), 'identity');
  assert.equal(negotiateContentEncoding('gzip'), 'gzip');
  assert.equal(negotiateContentEncoding('gzip, deflate, br'), 'br', 'tie prefers br');
  assert.equal(negotiateContentEncoding('br;q=0.5, gzip;q=1'), 'gzip', 'higher q wins');
  assert.equal(negotiateContentEncoding('br;q=0, gzip'), 'gzip', 'q=0 refusal honoured');
  assert.equal(negotiateContentEncoding('gzip;q=0'), 'identity');
  assert.equal(negotiateContentEncoding('identity'), 'identity');
  assert.equal(negotiateContentEncoding('*'), 'br');
  assert.equal(negotiateContentEncoding('*;q=0, identity'), 'identity');
  assert.equal(negotiateContentEncoding('*;q=0'), null, '*;q=0 also refuses identity');
  assert.equal(negotiateContentEncoding('identity;q=0, gzip;q=0, br;q=0'), null);
  assert.equal(negotiateContentEncoding('identity;q=0, *;q=0.5'), 'br');
  assert.equal(negotiateContentEncoding('GZIP'), 'gzip', 'case-insensitive');
  assert.equal(negotiateContentEncoding(['gzip', 'br']), 'br', 'array header joined');
});

test('handler compresses big chunks: gzip/br round-trip, per-encoding ETag, Vary', async () => {
  await withEdgeServer({ secret: SECRET }, async (base, edge) => {
    const pub = edge.publish('board', { room: 'lobby' }, bigBoard, { seq: 1 });
    const url = `${base}${pub.url}`;

    const identity = await rawGet(url);
    assert.equal(identity.status, 200);
    assert.equal(identity.headers['content-encoding'], undefined);
    assert.equal(identity.headers.etag, `"${pub.hash}"`);
    assert.equal(identity.headers.vary, 'Accept-Encoding');
    assert.ok(identity.body.length > 4096, `identity is board-sized (${identity.body.length}B)`);

    for (const [ae, enc, decode] of [
      ['gzip', 'gzip', gunzipSync],
      ['br', 'br', brotliDecompressSync],
      ['gzip, deflate, br', 'br', brotliDecompressSync],
    ] as const) {
      const res = await rawGet(url, { 'accept-encoding': ae });
      assert.equal(res.status, 200, ae);
      assert.equal(res.headers['content-encoding'], enc, ae);
      assert.equal(res.headers.etag, `"${pub.hash}-${enc}"`, ae);
      assert.equal(res.headers.vary, 'Accept-Encoding', ae);
      assert.equal(Number(res.headers['content-length']), res.body.length, ae);
      assert.ok(res.body.length < identity.body.length / 3, `${enc} much smaller`);
      assert.deepEqual(decode(res.body), identity.body, `${enc} round-trips to identity`);
      assert.equal(edge.verify(JSON.parse(decode(res.body).toString())), true);
    }

    // Refused encodings are never sent.
    const refused = await rawGet(url, { 'accept-encoding': 'gzip;q=0, br;q=0' });
    assert.equal(refused.headers['content-encoding'], undefined);
    assert.equal(refused.headers.etag, `"${pub.hash}"`);
    const notAcceptable = await rawGet(url, {
      'accept-encoding': 'identity;q=0, gzip;q=0, br;q=0',
    });
    assert.equal(notAcceptable.status, 406);
    assert.equal(notAcceptable.headers['cache-control'], 'no-store');
  });
});

test('304 is per-encoding: matching tag 304s, other-encoding tag gets 200', async () => {
  await withEdgeServer({ secret: SECRET }, async (base, edge) => {
    const pub = edge.publish('board', {}, bigBoard, { seq: 1 });
    const url = `${base}${pub.url}`;

    const gz = await rawGet(url, { 'accept-encoding': 'gzip' });
    const gzEtag = gz.headers.etag as string;
    const revalidated = await rawGet(url, {
      'accept-encoding': 'gzip',
      'if-none-match': gzEtag,
    });
    assert.equal(revalidated.status, 304);
    assert.equal(revalidated.headers.etag, gzEtag);
    assert.equal(revalidated.headers['content-encoding'], 'gzip');
    assert.equal(revalidated.headers.vary, 'Accept-Encoding');
    assert.match(revalidated.headers['cache-control'] as string, /max-age=31536000/);
    assert.equal(revalidated.body.length, 0);

    // Identity validator + gzip request: different representation, no 304.
    const crossed = await rawGet(url, {
      'accept-encoding': 'gzip',
      'if-none-match': `"${pub.hash}"`,
    });
    assert.equal(crossed.status, 200);
    assert.equal(crossed.headers['content-encoding'], 'gzip');

    // Weak form of the selected encoding's tag still matches.
    const weak = await rawGet(url, {
      'accept-encoding': 'br',
      'if-none-match': `W/"${pub.hash}-br"`,
    });
    assert.equal(weak.status, 304);
  });
});

test('latest pointer compresses too; small chunks and disabled threshold stay identity', async () => {
  await withEdgeServer({ secret: SECRET }, async (base, edge) => {
    const pub = edge.publish('board', { room: 'lobby' }, bigBoard, { seq: 3 });
    const latestUrl = `${base}${edge.snapshotUrl('board', { room: 'lobby' })}`;
    const res = await rawGet(latestUrl, { 'accept-encoding': 'br' });
    assert.equal(res.status, 200);
    assert.equal(res.headers['content-encoding'], 'br');
    assert.equal(res.headers.etag, `"${pub.hash}-br"`);
    assert.equal(res.headers['content-location'], pub.url);
    assert.equal(
      res.headers['cache-control'],
      'public, max-age=0, stale-while-revalidate=30',
    );
    const revalidated = await rawGet(latestUrl, {
      'accept-encoding': 'br',
      'if-none-match': `"${pub.hash}-br"`,
    });
    assert.equal(revalidated.status, 304);
    assert.equal(revalidated.body.length, 0);

    // Below the 1024 B threshold: identity even when br is offered.
    const small = edge.publish('board', { room: 'tiny' }, { n: 1 }, { seq: 4 });
    const smallRes = await rawGet(`${base}${small.url}`, { 'accept-encoding': 'br' });
    assert.equal(smallRes.headers['content-encoding'], undefined);
    assert.equal(smallRes.headers.etag, `"${small.hash}"`);

    // HEAD on a compressed variant: same headers/length, no body.
    const head = await rawGet(`${base}${pub.url}`, { 'accept-encoding': 'gzip' }, 'HEAD');
    const get = await rawGet(`${base}${pub.url}`, { 'accept-encoding': 'gzip' });
    assert.equal(head.status, 200);
    assert.equal(head.headers['content-encoding'], 'gzip');
    assert.equal(head.headers['content-length'], get.headers['content-length']);
    assert.equal(head.body.length, 0);
  });

  await withEdgeServer(
    { secret: SECRET, compressionThresholdBytes: Infinity },
    async (base, edge) => {
      const pub = edge.publish('board', {}, bigBoard, { seq: 1 });
      const res = await rawGet(`${base}${pub.url}`, { 'accept-encoding': 'br, gzip' });
      assert.equal(res.headers['content-encoding'], undefined);
      assert.equal(res.headers.etag, `"${pub.hash}"`);
    },
  );
});
