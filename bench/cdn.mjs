#!/usr/bin/env node
// CDN cold public load bench (issue #28): one public board snapshot
// served by @geltraxgt/restless-edge's latest pointer, fetched cold with
// identity / gzip / br, then revalidated (If-None-Match -> 304).
//
// Honesty notes: loopback only, so median ms is mostly local stack
// noise — the byte counts are the real result; `modelledWireMs`
// converts bytes at two labelled link rates and is arithmetic, not a
// measurement. The first compressed hit pays compression once per
// chunk+encoding (variant cache); `firstHitMs` shows that cost.
// Run after `npm run build`:  npm run bench:cdn
import { createServer, request } from 'node:http';
import { writeFileSync } from 'node:fs';
import { dirname, join } from 'node:path';
import { fileURLToPath } from 'node:url';
import { createEdge, createEdgeAutoPublisher } from '../packages/edge/dist/src/index.js';

const here = dirname(fileURLToPath(import.meta.url));
const board = {
  name: 'lobby',
  tasks: Array.from({ length: 100 }, (_, i) => ({
    id: `t-${i}`,
    title: `Task ${i} with a realistic title`,
    column: ['todo', 'doing', 'done'][i % 3],
    assignee: i % 4 ? 'team' : '',
  })),
  activity: Array.from({ length: 30 }, (_, i) => ({
    id: `a-${i}`, text: `someone moved “Task ${i}” → doing`, ts: 1765000000000 + i,
  })),
  notes: [],
};

const edge = createEdge({ secret: 'bench-secret-not-a-credential' });
const publisher = createEdgeAutoPublisher(edge);
publisher.publish('board', { room: 'lobby' }, board, { seq: 1 });
const server = createServer(edge.handler());
await new Promise((r) => server.listen(0, '127.0.0.1', r));
const port = server.address().port;
const path = edge.snapshotUrl('board', { room: 'lobby' });

function get(headers) {
  return new Promise((resolve, reject) => {
    const t0 = performance.now();
    const req = request({ host: '127.0.0.1', port, path, headers }, (res) => {
      let bytes = 0;
      res.on('data', (c) => { bytes += c.length; });
      res.on('end', () => resolve({
        status: res.statusCode, bytes, ms: performance.now() - t0,
        etag: res.headers.etag, encoding: res.headers['content-encoding'] ?? 'identity',
      }));
    });
    req.on('error', reject);
    req.end();
  });
}
const median = (a) => [...a].sort((x, y) => x - y)[Math.floor(a.length / 2)];
const round = (n, d = 2) => Math.round(n * 10 ** d) / 10 ** d;

async function measure(headers, runs = 50) {
  const first = await get(headers); // cold: may pay one compression
  const times = [];
  let last = first;
  for (let i = 0; i < runs; i++) { last = await get(headers); times.push(last.ms); }
  return { first, medianMs: round(median(times)), bytes: last.bytes, etag: last.etag, encoding: last.encoding, status: last.status };
}

const identity = await measure({});
const gzip = await measure({ 'accept-encoding': 'gzip' });
const br = await measure({ 'accept-encoding': 'gzip, deflate, br' });
const revalidated = await measure({ 'accept-encoding': 'gzip, deflate, br', 'if-none-match': br.etag });

const wire = (bytes, kbps) => round((bytes * 8) / kbps, 1); // ms at kbps
const row = (m) => ({
  status: m.status, encoding: m.encoding, bodyBytes: m.bytes,
  vsIdentity: `${round((1 - m.bytes / identity.bytes) * 100, 1)}% smaller`,
  firstHitMs: round(m.first.ms), medianLoopbackMs: m.medianMs,
  modelledWireMs: { '400kbps': wire(m.bytes, 400), '1.6Mbps': wire(m.bytes, 1600) },
});
const results = {
  workload: 'cold public load of a 100-task board snapshot via edge latest pointer; loopback; body bytes only (headers excluded)',
  identity: row(identity),
  gzip: row(gzip),
  br: row(br),
  cachedRevalidate304: { ...row(revalidated), note: 'body bytes; a real cache also saves the origin round trip on immutable chunk URLs (max-age=31536000)' },
  notes: 'modelledWireMs is bytes/link-rate arithmetic, not measured WAN time. Compression is paid once per chunk+encoding (variant cache), shown in firstHitMs.',
};
writeFileSync(join(here, 'cdn-results.json'), JSON.stringify(results, null, 2) + '\n');
console.log(JSON.stringify(results, null, 2));
server.close();
