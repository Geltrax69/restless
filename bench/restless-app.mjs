// The Restless version of the benchmark app: one live query, two actions.
// This file is also the "app-code lines" sample for Restless — everything
// a developer writes; transport, diffing, resume and the outbox are the
// library's problem.

import WebSocket from 'ws';
import { createRestlessServer } from '../packages/server/dist/src/index.js';
import { RestlessClient } from '../packages/client/dist/src/index.js';
import { makeBoard, applyToggle, applyBulk, READERS, runPhases, sleep } from './workload.mjs';

export async function runRestlessBench() {
  const board = makeBoard();
  const server = createRestlessServer({ auth: (t) => (t === 'bench' ? { id: 'bench' } : null) });
  server.live('board', () => structuredClone(board));
  server.action('toggle', (a, b) => {
    const args = a?.i !== undefined ? a : b;
    return { id: applyToggle(board, args.i), rev: board.rev };
  });
  server.action('bulk', () => { applyBulk(board, 0); return { rev: board.rev }; });
  const { port, close } = await server.listen(0);
  // Default attach path is core's choice; probe the contract-plausible ones.
  let url = null;
  for (const path of ['/restless', '/']) {
    const probe = new RestlessClient(`ws://127.0.0.1:${port}${path}`,
      { token: 'bench', WebSocketImpl: WebSocket });
    try {
      await Promise.race([probe.connect(),
        sleep(1500).then(() => { throw new Error('probe timeout'); })]);
      url = `ws://127.0.0.1:${port}${path}`;
      probe.close();
      break;
    } catch { try { probe.close(); } catch {} }
  }
  if (!url) throw new Error('could not connect RestlessClient to bench server');

  let readerBytes = 0;
  const readers = [];
  for (let r = 0; r < READERS; r++) {
    const state = { rev: -1, killed: false, sockets: new Set() };
    class CountingWS extends WebSocket {
      constructor(u, protocols) {
        super(state.killed ? 'ws://127.0.0.1:9/restless' : u, protocols);
        state.sockets.add(this);
        this.on('message', (data) => { readerBytes += Buffer.byteLength(String(data)); });
        this.on('close', () => state.sockets.delete(this));
      }
    }
    const client = new RestlessClient(url, {
      token: 'bench', WebSocketImpl: CountingWS,
      reconnect: { initialDelayMs: 200, maxDelayMs: 800 },
    });
    await client.connect();
    client.live('board', {}, (data) => {
      const d = data?.tasks ? data : data?.data;
      if (d) state.rev = d.rev;
    });
    readers.push({ client, state });
  }
  const writer = new RestlessClient(url, { token: 'bench', WebSocketImpl: WebSocket });
  await writer.connect();
  await sleep(300); // snapshots settle; not counted (bytes snapshot taken in runPhases)

  try {
    return await runPhases({
      mutate: (kind, i) => writer.call(kind, { i }),
      readerRev: () => readers[0].state.rev,
      readerBytes: () => readerBytes,
      dropReader: async () => {
        readers[0].state.killed = true;
        for (const s of [...readers[0].state.sockets]) s.terminate();
      },
      healReader: async () => { readers[0].state.killed = false; },
    });
  } finally {
    for (const r of readers) r.client.close();
    writer.close();
    await close();
    await server.close?.();
  }
}
