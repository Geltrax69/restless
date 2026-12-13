#!/usr/bin/env node
// Low-internet benchmark: same 100-task board through shaped links.
//
// Shaping: each reader gets its own TCP proxy with a token-bucket
// bandwidth limit + fixed one-way delay (RTT/2) in both directions,
// applied to actual wire bytes (headers/framing included in wireBytes).
// This is a userspace link simulator, NOT tc/netem: no TCP congestion
// control interaction, no retransmission, no jitter, no loss recovery.
// "Packet drop" is modelled as connection severing (what a bad link
// eventually does to a socket), which tests resume/reconnect, not TCP.
//
// Profiles: 2G-ish 50 kbps/300 ms RTT, 3G 400 kbps/150 ms,
// slow-4G 1.6 Mbps/80 ms, plus 3G with reader-0 connection killed
// every 4 s. Writer is unshaped (fast server-side writer); readers are
// the constrained clients. 20 toggle mutations, one every 800 ms.
//
// Run after npm ci && npm run build:  node bench/lownet.mjs

import { createServer as httpServer } from 'node:http';
import { createServer as netServer, connect as netConnect } from 'node:net';
import { writeFileSync } from 'node:fs';
import { dirname, join } from 'node:path';
import { fileURLToPath } from 'node:url';
import WebSocket, { WebSocketServer } from 'ws';
import { createRestlessServer } from '../packages/server/dist/src/index.js';
import { RestlessClient } from '../packages/client/dist/src/index.js';
import { makeBoard, applyToggle, sleep, stats, round } from './workload.mjs';

const here = dirname(fileURLToPath(import.meta.url));
const READERS = 5;
const MUTATIONS = 20;
const INTERVAL_MS = 800;
const PROFILES = [
  { name: '2g', kbps: 50, rttMs: 300 },
  { name: '3g', kbps: 400, rttMs: 150 },
  { name: 'slow-4g', kbps: 1600, rttMs: 80 },
  { name: '3g-disconnects', kbps: 400, rttMs: 150, killEveryMs: 4000 },
];

// ---- shaped TCP proxy -------------------------------------------------
class Shaper {
  constructor(kbps, delayMs, sink) {
    this.rateBps = (kbps * 1000) / 8;
    this.delayMs = delayMs;
    this.sink = sink;
    this.nextFree = 0;
    this.dead = false;
  }
  push(buf) {
    let off = 0;
    while (off < buf.length) {
      const slice = buf.subarray(off, off + 1024);
      off += slice.length;
      const now = Date.now();
      const start = Math.max(now, this.nextFree);
      const txMs = (slice.length / this.rateBps) * 1000;
      this.nextFree = start + txMs;
      const releaseIn = start + txMs + this.delayMs - now;
      const copy = Buffer.from(slice);
      setTimeout(() => { if (!this.dead) { try { this.sink.write(copy); } catch {} } }, releaseIn);
    }
  }
}

async function shapedProxy(targetPort, profile) {
  const state = { wireDown: 0, wireUp: 0, blocked: false, sockets: new Set(), kills: 0 };
  const server = netServer((client) => {
    if (state.blocked) { client.destroy(); return; }
    const upstream = netConnect(targetPort, '127.0.0.1');
    const pair = { client, upstream };
    state.sockets.add(pair);
    const down = new Shaper(profile.kbps, profile.rttMs / 2, client);
    const up = new Shaper(profile.kbps, profile.rttMs / 2, upstream);
    pair.shapers = [down, up];
    upstream.on('data', (d) => { state.wireDown += d.length; down.push(d); });
    client.on('data', (d) => { state.wireUp += d.length; up.push(d); });
    const kill = () => { down.dead = up.dead = true; state.sockets.delete(pair); };
    client.on('close', () => { kill(); upstream.destroy(); });
    upstream.on('close', () => { kill(); client.destroy(); });
    client.on('error', () => {});
    upstream.on('error', () => {});
  });
  await new Promise((r) => server.listen(0, '127.0.0.1', r));
  return {
    port: server.address().port,
    state,
    killAll() {
      state.kills++;
      for (const p of [...state.sockets]) {
        for (const s of p.shapers ?? []) s.dead = true;
        p.client.destroy(); p.upstream.destroy();
      }
    },
    setBlocked(b) { state.blocked = b; if (b) this.killAll(); },
    close() { this.killAll(); server.close(); },
  };
}

// ---- shared phase driver ----------------------------------------------
async function runProfile(adapter, profile) {
  const revSeenAt = new Map();
  let watching = true;
  const watcher = (async () => {
    while (watching) {
      const rev = adapter.readerRev();
      for (let r = 1; r <= rev; r++) if (!revSeenAt.has(r)) revSeenAt.set(r, Date.now());
      await sleep(5);
    }
  })();
  const waitRev = async (target, timeoutMs = 180000) => {
    const t0 = Date.now();
    while (adapter.readerRev() < target) {
      if (Date.now() - t0 > timeoutMs) throw new Error(`timeout rev ${target} at ${adapter.readerRev()}`);
      await sleep(10);
    }
    return Date.now();
  };

  // main phase
  const wireStart = adapter.wireDown();
  const payloadStart = adapter.payloadBytes();
  const issuedAt = [];
  let killTimer = null;
  if (profile.killEveryMs) {
    killTimer = setInterval(() => adapter.killReader0(), profile.killEveryMs);
  }
  for (let i = 0; i < MUTATIONS; i++) {
    issuedAt.push(Date.now());
    await adapter.mutate(i);
    await sleep(INTERVAL_MS);
  }
  const caughtAt = await waitRev(MUTATIONS);
  if (killTimer) clearInterval(killTimer);
  await sleep(300);
  const latencies = issuedAt.map((t0, i) => (revSeenAt.get(i + 1) ?? caughtAt) - t0);
  const main = {
    mutations: MUTATIONS,
    intervalMs: INTERVAL_MS,
    timeToVisibleMs: stats(latencies),
    staleMs: stats(latencies),
    drainAfterLastMutationMs: caughtAt - issuedAt[issuedAt.length - 1],
    wireBytesDownAllReaders: adapter.wireDown() - wireStart,
    wireBytesPerMutationPerReader: round((adapter.wireDown() - wireStart) / MUTATIONS / READERS),
    payloadBytesPerMutationPerReader: round((adapter.payloadBytes() - payloadStart) / MUTATIONS / READERS),
  };

  // idle
  const idleWire = adapter.wireDown();
  await sleep(3000);
  const idle = { durationMs: 3000, wireBytesDownAllReaders: adapter.wireDown() - idleWire };

  // resume: reader0 offline, 5 mutations, heal
  adapter.dropReader0();
  await sleep(500);
  for (let i = 0; i < 5; i++) await adapter.mutate(1000 + i);
  const healStart = Date.now();
  const healWire = adapter.reader0WireDown();
  adapter.healReader0();
  const resumeCaught = await waitRev(MUTATIONS + 5);
  const resume = {
    missedMutations: 5,
    recoveryMs: resumeCaught - healStart,
    reader0WireBytesDown: adapter.reader0WireDown() - healWire,
  };

  watching = false;
  await watcher;
  return { main, idle, resume };
}

// ---- transports ---------------------------------------------------------
async function setupRestless(profile) {
  const board = makeBoard();
  const server = createRestlessServer({ auth: (t) => (t === 'bench' ? { id: 'bench' } : null) });
  server.live('board', () => structuredClone(board));
  server.action('toggle', (a, b) => {
    const args = a?.i !== undefined ? a : b;
    return { id: applyToggle(board, args.i), rev: board.rev };
  });
  const { port, close } = await server.listen(0);
  const proxies = [];
  for (let r = 0; r < READERS; r++) proxies.push(await shapedProxy(port, profile));
  let payload = 0;
  const readers = [];
  const coldStart = Date.now();
  await Promise.all(proxies.map(async (proxy, r) => {
    const state = { rev: -1, firstRevAt: null };
    class CountingWS extends WebSocket {
      constructor(u, protocols) {
        super(u, protocols);
        this.on('message', (d) => { payload += Buffer.byteLength(String(d)); });
      }
    }
    const client = new RestlessClient(`ws://127.0.0.1:${proxy.port}/restless`, {
      token: 'bench', WebSocketImpl: CountingWS,
      reconnect: { initialDelayMs: 200, maxDelayMs: 800 },
    });
    readers[r] = { client, state };
    await client.connect();
    client.live('board', {}, (data) => {
      const d = data?.tasks ? data : data?.data;
      if (d) { state.rev = d.rev; if (state.firstRevAt == null) state.firstRevAt = Date.now(); }
    });
  }));
  while (readers.some((r) => r.state.rev < 0)) await sleep(10);
  const coldMs = readers.map((r) => r.state.firstRevAt - coldStart);
  const writer = new RestlessClient(`ws://127.0.0.1:${port}/restless`, { token: 'bench', WebSocketImpl: WebSocket });
  await writer.connect();
  await sleep(200);
  return {
    coldStartMs: stats(coldMs),
    adapter: {
      mutate: (i) => writer.call('toggle', { i }),
      readerRev: () => readers[0].state.rev,
      payloadBytes: () => payload,
      wireDown: () => proxies.reduce((s, p) => s + p.state.wireDown, 0),
      reader0WireDown: () => proxies[0].state.wireDown,
      killReader0: () => proxies[0].killAll(),
      dropReader0: () => proxies[0].setBlocked(true),
      healReader0: () => proxies[0].setBlocked(false),
    },
    cleanup: async () => {
      for (const r of readers) r.client.close();
      writer.close();
      for (const p of proxies) p.close();
      await close(); await server.close?.();
    },
    _internals: { server, port, board },
  };
}

function boardHttpServer(board, onMutate) {
  return httpServer((req, res) => {
    const url = new URL(req.url, 'http://localhost');
    if (req.method === 'GET' && url.pathname === '/board') {
      res.writeHead(200, { 'content-type': 'application/json' });
      res.end(JSON.stringify(board));
    } else if (req.method === 'POST' && url.pathname === '/actions/toggle') {
      let raw = '';
      req.on('data', (c) => { raw += c; });
      req.on('end', () => {
        applyToggle(board, JSON.parse(raw || '{}').i);
        onMutate?.();
        res.writeHead(200, { 'content-type': 'application/json' });
        res.end(JSON.stringify({ rev: board.rev }));
      });
    } else { res.writeHead(404); res.end(); }
  });
}

async function setupPolling(profile) {
  const board = makeBoard();
  const server = boardHttpServer(board);
  await new Promise((r) => server.listen(0, '127.0.0.1', r));
  const port = server.address().port;
  const proxies = [];
  for (let r = 0; r < READERS; r++) proxies.push(await shapedProxy(port, profile));
  let payload = 0;
  const readers = proxies.map((proxy) => ({ rev: -1, firstRevAt: null, polling: true, proxy }));
  const coldStart = Date.now();
  for (const state of readers) {
    (async () => {
      while (state.polling) {
        try {
          const res = await fetch(`http://127.0.0.1:${state.proxy.port}/board`);
          const text = await res.text();
          payload += Buffer.byteLength(text);
          state.rev = JSON.parse(text).rev;
          if (state.firstRevAt == null) state.firstRevAt = Date.now();
        } catch { /* killed/blocked: retry next cycle */ }
        await sleep(500);
      }
    })();
  }
  while (readers.some((r) => r.rev < 0)) await sleep(10);
  const coldMs = readers.map((r) => r.firstRevAt - coldStart);
  return {
    coldStartMs: stats(coldMs),
    adapter: {
      mutate: async (i) => {
        await fetch(`http://127.0.0.1:${port}/actions/toggle`, {
          method: 'POST', headers: { 'content-type': 'application/json' },
          body: JSON.stringify({ i }),
        });
      },
      readerRev: () => readers[0].rev,
      payloadBytes: () => payload,
      wireDown: () => proxies.reduce((s, p) => s + p.state.wireDown, 0),
      reader0WireDown: () => proxies[0].state.wireDown,
      killReader0: () => proxies[0].killAll(),
      dropReader0: () => proxies[0].setBlocked(true),
      healReader0: () => proxies[0].setBlocked(false),
    },
    cleanup: async () => {
      for (const r of readers) r.polling = false;
      for (const p of proxies) p.close();
      server.close();
    },
  };
}

async function setupWsFull(profile) {
  const board = makeBoard();
  const sockets = new Set();
  const broadcast = () => {
    const payload = JSON.stringify({ type: 'board', data: board });
    for (const s of sockets) if (s.readyState === 1) s.send(payload);
  };
  const server = boardHttpServer(board, broadcast);
  const wss = new WebSocketServer({ server });
  wss.on('connection', (socket) => {
    sockets.add(socket);
    socket.send(JSON.stringify({ type: 'board', data: board }));
    socket.on('close', () => sockets.delete(socket));
  });
  await new Promise((r) => server.listen(0, '127.0.0.1', r));
  const port = server.address().port;
  const proxies = [];
  for (let r = 0; r < READERS; r++) proxies.push(await shapedProxy(port, profile));
  let payload = 0;
  const readers = proxies.map((proxy) => ({ rev: -1, firstRevAt: null, proxy, ws: null, stopped: false }));
  const coldStart = Date.now();
  const connectReader = (state) => {
    if (state.stopped) return;
    const ws = new WebSocket(`ws://127.0.0.1:${state.proxy.port}`);
    state.ws = ws;
    ws.on('message', (d) => {
      payload += Buffer.byteLength(String(d));
      state.rev = JSON.parse(String(d)).data.rev;
      if (state.firstRevAt == null) state.firstRevAt = Date.now();
    });
    ws.on('close', () => { if (!state.stopped) setTimeout(() => connectReader(state), 300); });
    ws.on('error', () => {});
  };
  for (const state of readers) connectReader(state);
  while (readers.some((r) => r.rev < 0)) await sleep(10);
  const coldMs = readers.map((r) => r.firstRevAt - coldStart);
  return {
    coldStartMs: stats(coldMs),
    adapter: {
      mutate: async (i) => {
        await fetch(`http://127.0.0.1:${port}/actions/toggle`, {
          method: 'POST', headers: { 'content-type': 'application/json' },
          body: JSON.stringify({ i }),
        });
      },
      readerRev: () => readers[0].rev,
      payloadBytes: () => payload,
      wireDown: () => proxies.reduce((s, p) => s + p.state.wireDown, 0),
      reader0WireDown: () => proxies[0].state.wireDown,
      killReader0: () => proxies[0].killAll(),
      dropReader0: () => proxies[0].setBlocked(true),
      healReader0: () => proxies[0].setBlocked(false),
    },
    cleanup: async () => {
      for (const r of readers) { r.stopped = true; r.ws?.terminate(); }
      for (const p of proxies) p.close();
      wss.close(); server.close();
    },
  };
}

// Offline queue: Restless writer on shaped link, severed, 10 actions
// queued, heal, measure flush. Baselines have no outbox: a POST while
// severed simply fails (verified once, recorded).
async function offlineQueue(profile) {
  const board = makeBoard();
  const server = createRestlessServer({ auth: (t) => (t === 'bench' ? { id: 'bench' } : null) });
  server.live('board', () => structuredClone(board));
  server.action('toggle', (a, b) => {
    const args = a?.i !== undefined ? a : b;
    return { id: applyToggle(board, args.i), rev: board.rev };
  });
  const { port, close } = await server.listen(0);
  const proxy = await shapedProxy(port, profile);
  const state = { rev: -1 };
  const client = new RestlessClient(`ws://127.0.0.1:${proxy.port}/restless`, {
    token: 'bench', WebSocketImpl: WebSocket,
    reconnect: { initialDelayMs: 200, maxDelayMs: 800 },
  });
  await client.connect();
  client.live('board', {}, (data) => {
    const d = data?.tasks ? data : data?.data;
    if (d) state.rev = d.rev;
  });
  while (state.rev < 0) await sleep(10);
  proxy.setBlocked(true);
  await sleep(600);
  const calls = [];
  for (let i = 0; i < 10; i++) calls.push(client.call('toggle', { i }));
  await sleep(300);
  const queued = client.outboxSize;
  const healStart = Date.now();
  const wireStart = proxy.state.wireDown + proxy.state.wireUp;
  proxy.setBlocked(false);
  await Promise.all(calls);
  const ackedAt = Date.now();
  while (state.rev < 10) await sleep(10);
  const visibleAt = Date.now();
  const result = {
    queuedActions: 10,
    outboxSizeWhileOffline: queued,
    flushToAllAckedMs: ackedAt - healStart,
    flushToVisibleMs: visibleAt - healStart,
    wireBytesDuringFlush: proxy.state.wireDown + proxy.state.wireUp - wireStart,
  };
  client.close(); proxy.close();
  await close(); await server.close?.();
  return result;
}

async function baselineOfflineAttempt() {
  const board = makeBoard();
  const server = boardHttpServer(board);
  await new Promise((r) => server.listen(0, '127.0.0.1', r));
  const proxy = await shapedProxy(server.address().port, PROFILES[1]);
  proxy.setBlocked(true);
  let outcome;
  try {
    await Promise.race([
      fetch(`http://127.0.0.1:${proxy.port}/actions/toggle`, {
        method: 'POST', headers: { 'content-type': 'application/json' },
        body: JSON.stringify({ i: 0 }),
      }),
      sleep(3000).then(() => { throw new Error('timeout 3000ms'); }),
    ]);
    outcome = 'unexpectedly succeeded';
  } catch (e) {
    outcome = `failed (${e.cause?.code ?? e.message}); no built-in queue/retry in baseline`;
  }
  proxy.close(); server.close();
  return outcome;
}

// ---- run ----------------------------------------------------------------
const SETUPS = { restless: setupRestless, 'rest-polling': setupPolling, 'rest-ws-full': setupWsFull };
const results = {
  generatedAt: new Date().toISOString(),
  node: process.version,
  method: {
    shaping: 'Userspace per-reader TCP proxy: token-bucket bandwidth + RTT/2 fixed delay each direction on actual wire bytes. Not tc/netem.',
    limits: [
      'No TCP congestion-control interaction, retransmission, jitter, or radio behaviour; real 2G/3G will differ, usually worse.',
      'Packet drop modelled as connection severing (resume/reconnect test), not per-packet loss.',
      'Writer unshaped; each reader gets the full profile bandwidth (per-client link, not shared cell).',
      'No TLS, no compression. Wire bytes include HTTP/WS framing; payload bytes also reported.',
      'Single run per profile/transport; treat small differences as noise, order-of-magnitude gaps as signal.',
    ],
    workload: { tasks: 100, readers: READERS, mutations: MUTATIONS, intervalMs: INTERVAL_MS, pollIntervalMs: 500 },
  },
  profiles: {},
};

for (const profile of PROFILES) {
  results.profiles[profile.name] = { kbps: profile.kbps, rttMs: profile.rttMs, killEveryMs: profile.killEveryMs ?? null, transports: {} };
  for (const [name, setup] of Object.entries(SETUPS)) {
    process.stdout.write(`${profile.name} ${name} … `);
    const t0 = Date.now();
    try {
      const { adapter, cleanup, coldStartMs } = await setup(profile);
      const phases = await runProfile(adapter, profile);
      results.profiles[profile.name].transports[name] = { status: 'ok', coldStartMs, ...phases };
      await cleanup();
      console.log(`done ${((Date.now() - t0) / 1000).toFixed(1)}s medianVisible=${phases.main.timeToVisibleMs.median}ms p95=${phases.main.timeToVisibleMs.p95}ms`);
    } catch (err) {
      results.profiles[profile.name].transports[name] = { status: 'failed', error: String(err.message ?? err) };
      console.log(`FAILED ${err.message}`);
    }
    await sleep(500);
  }
  process.stdout.write(`${profile.name} restless offline-queue … `);
  try {
    results.profiles[profile.name].restlessOfflineQueue = await offlineQueue(profile);
    console.log(JSON.stringify(results.profiles[profile.name].restlessOfflineQueue));
  } catch (err) {
    results.profiles[profile.name].restlessOfflineQueue = { status: 'failed', error: String(err.message ?? err) };
    console.log(`FAILED ${err.message}`);
  }
}
results.baselineOfflineAttempt = await baselineOfflineAttempt();

writeFileSync(join(here, 'lownet-results.json'), JSON.stringify(results, null, 2) + '\n');
console.log('\nwrote bench/lownet-results.json');
for (const [pname, p] of Object.entries(results.profiles)) {
  console.log(`\n${pname} (${p.kbps}kbps/${p.rttMs}ms)`);
  for (const [name, t] of Object.entries(p.transports)) {
    if (t.status !== 'ok') { console.log(`  ${name}: ${t.status}`); continue; }
    console.log(`  ${name.padEnd(14)} cold=${t.coldStartMs.median}ms visible med=${t.main.timeToVisibleMs.median}ms p95=${t.main.timeToVisibleMs.p95}ms wire/mut/reader=${t.main.wireBytesPerMutationPerReader}B idle3s=${t.idle.wireBytesDownAllReaders}B resume=${t.resume.recoveryMs}ms/${t.resume.reader0WireBytesDown}B`);
  }
  console.log(`  offline flush: ${JSON.stringify(p.restlessOfflineQueue)}`);
}
process.exit(0);
