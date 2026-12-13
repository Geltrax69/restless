// Baseline 1: plain REST + polling, the thing most apps actually ship.
// GET /board returns the whole board; readers poll every 500 ms (a common
// production interval — faster polling trades bytes for latency linearly).
// Mutations are POSTs. No ETag/304 handling: many real APIs skip it, and
// adding it is exactly the cache-invalidation work Restless removes.
// Payload bytes only are counted (HTTP headers excluded — that favours
// this baseline, since its headers are the largest of the three).

import { createServer } from 'node:http';
import { makeBoard, applyToggle, applyBulk, READERS, POLL_INTERVAL_MS, runPhases, sleep } from './workload.mjs';

export async function runRestPollingBench() {
  const board = makeBoard();
  const server = createServer((req, res) => {
    const url = new URL(req.url, 'http://localhost');
    if (req.method === 'GET' && url.pathname === '/board') {
      const body = JSON.stringify(board);
      res.writeHead(200, { 'content-type': 'application/json' });
      res.end(body);
    } else if (req.method === 'POST' && url.pathname.startsWith('/actions/')) {
      let raw = '';
      req.on('data', (c) => { raw += c; });
      req.on('end', () => {
        const args = raw ? JSON.parse(raw) : {};
        if (url.pathname === '/actions/toggle') applyToggle(board, args.i);
        else applyBulk(board, 0);
        res.writeHead(200, { 'content-type': 'application/json' });
        res.end(JSON.stringify({ rev: board.rev }));
      });
    } else { res.writeHead(404); res.end(); }
  });
  await new Promise((r) => server.listen(0, '127.0.0.1', r));
  const base = `http://127.0.0.1:${server.address().port}`;

  let readerBytes = 0;
  const readers = [];
  for (let r = 0; r < READERS; r++) {
    const state = { rev: -1, polling: true, timer: null };
    const poll = async () => {
      if (!state.polling) return;
      try {
        const res = await fetch(`${base}/board`);
        const text = await res.text();
        readerBytes += Buffer.byteLength(text);
        state.rev = JSON.parse(text).rev;
      } catch { /* server gone during teardown */ }
      if (state.polling) state.timer = setTimeout(poll, POLL_INTERVAL_MS);
    };
    poll();
    readers.push(state);
  }
  await sleep(300);

  try {
    return await runPhases({
      mutate: async (kind, i) => {
        await fetch(`${base}/actions/${kind}`, {
          method: 'POST', headers: { 'content-type': 'application/json' },
          body: JSON.stringify({ i }),
        });
      },
      readerRev: () => readers[0].rev,
      readerBytes: () => readerBytes,
      dropReader: async () => { readers[0].polling = false; clearTimeout(readers[0].timer); },
      healReader: async () => {
        readers[0].polling = true;
        const res = await fetch(`${base}/board`);
        const text = await res.text();
        readerBytes += Buffer.byteLength(text);
        readers[0].rev = JSON.parse(text).rev;
        const again = async () => {
          if (!readers[0].polling) return;
          try {
            const r2 = await fetch(`${base}/board`);
            const t2 = await r2.text();
            readerBytes += Buffer.byteLength(t2);
            readers[0].rev = JSON.parse(t2).rev;
          } catch {}
          if (readers[0].polling) readers[0].timer = setTimeout(again, POLL_INTERVAL_MS);
        };
        readers[0].timer = setTimeout(again, POLL_INTERVAL_MS);
      },
    });
  } finally {
    for (const r of readers) { r.polling = false; clearTimeout(r.timer); }
    server.close();
  }
}
