// Baseline 2: REST mutations + WebSocket broadcast of the FULL board JSON
// on every change — the usual "just add sockets" upgrade. Latency is as
// good as push gets; bytes are the problem: every reader pays for the
// whole document on every keystroke-sized change. No resume: a reconnect
// gets a fresh full snapshot (that part is simple and honest).

import { createServer } from 'node:http';
import { WebSocketServer, WebSocket } from 'ws';
import { makeBoard, applyToggle, applyBulk, READERS, runPhases, sleep } from './workload.mjs';

export async function runRestWsBench() {
  const board = makeBoard();
  const sockets = new Set();
  const broadcast = () => {
    const payload = JSON.stringify({ type: 'board', data: board });
    for (const s of sockets) if (s.readyState === 1) s.send(payload);
  };
  const server = createServer((req, res) => {
    const url = new URL(req.url, 'http://localhost');
    if (req.method === 'POST' && url.pathname.startsWith('/actions/')) {
      let raw = '';
      req.on('data', (c) => { raw += c; });
      req.on('end', () => {
        const args = raw ? JSON.parse(raw) : {};
        if (url.pathname === '/actions/toggle') applyToggle(board, args.i);
        else applyBulk(board, 0);
        broadcast();
        res.writeHead(200, { 'content-type': 'application/json' });
        res.end(JSON.stringify({ rev: board.rev }));
      });
    } else { res.writeHead(404); res.end(); }
  });
  const wss = new WebSocketServer({ server });
  wss.on('connection', (socket) => {
    sockets.add(socket);
    socket.send(JSON.stringify({ type: 'board', data: board }));
    socket.on('close', () => sockets.delete(socket));
  });
  await new Promise((r) => server.listen(0, '127.0.0.1', r));
  const port = server.address().port;

  let readerBytes = 0;
  const readers = [];
  const connectReader = (state) => new Promise((resolve) => {
    const ws = new WebSocket(`ws://127.0.0.1:${port}`);
    state.ws = ws;
    ws.on('message', (data) => {
      readerBytes += Buffer.byteLength(String(data));
      state.rev = JSON.parse(String(data)).data.rev;
    });
    ws.on('open', resolve);
  });
  for (let r = 0; r < READERS; r++) {
    const state = { rev: -1, ws: null };
    await connectReader(state);
    readers.push(state);
  }
  await sleep(300);

  try {
    return await runPhases({
      mutate: async (kind, i) => {
        await fetch(`http://127.0.0.1:${port}/actions/${kind}`, {
          method: 'POST', headers: { 'content-type': 'application/json' },
          body: JSON.stringify({ i }),
        });
      },
      readerRev: () => readers[0].rev,
      readerBytes: () => readerBytes,
      dropReader: async () => { readers[0].ws.terminate(); },
      healReader: async () => { await connectReader(readers[0]); },
    });
  } finally {
    for (const r of readers) r.ws?.terminate();
    wss.close();
    server.close();
  }
}
