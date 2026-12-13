#!/usr/bin/env node
// Restless benchmark: same 100-task board, same mutations, three transports.
//   1. restless      — live query + server-pushed JSON diffs (this repo)
//   2. rest-polling  — GET /board every 500 ms per reader
//   3. rest-ws-full  — REST mutations + full-board WebSocket broadcast
//
// Metrics: reader payload bytes, update latency (mutation start -> reader 0
// sees the new rev; that is also the stale time), idle bytes, reconnect
// recovery, and app-code lines for each implementation in this folder.
//
// Honesty notes: payload bytes only (HTTP/WS framing and headers excluded,
// which favours REST polling most). Loopback only — no TLS, no WAN RTT, no
// compression. The bulk phase rewrites every task, where diffs cannot help
// and Restless is expected to lose on bytes. Results land in results.json;
// losses are printed, not hidden.
//
// Run after `npm install && npm run build`:  npm run bench

import { readFileSync, writeFileSync } from 'node:fs';
import { dirname, join } from 'node:path';
import { fileURLToPath } from 'node:url';
import { N_TASKS, READERS, MUTATIONS, BULK_MUTATIONS, POLL_INTERVAL_MS } from './workload.mjs';
import { runRestPollingBench } from './rest-polling.mjs';
import { runRestWsBench } from './rest-ws.mjs';

const here = dirname(fileURLToPath(import.meta.url));

function appCodeLines(file) {
  return readFileSync(join(here, file), 'utf8')
    .split('\n')
    .filter((l) => l.trim() && !l.trim().startsWith('//')).length;
}

async function timed(label, fn) {
  process.stdout.write(`running ${label} … `);
  const t0 = Date.now();
  try {
    const result = await fn();
    console.log(`done in ${((Date.now() - t0) / 1000).toFixed(1)}s`);
    return { status: 'ok', ...result };
  } catch (err) {
    console.log(`FAILED: ${err.message}`);
    return { status: 'failed', error: String(err.message ?? err) };
  }
}

const results = {
  generatedAt: new Date().toISOString(),
  node: process.version,
  workload: {
    tasks: N_TASKS, readers: READERS, mutations: MUTATIONS,
    bulkMutations: BULK_MUTATIONS, pollIntervalMs: POLL_INTERVAL_MS,
    note: 'Loopback, payload bytes only (headers/framing/TLS/compression excluded). ' +
      'Latency = mutation start to reader 0 observing the new revision (= stale time).',
  },
  transports: {},
};

// Restless needs the built core packages; if slice A has not landed yet the
// baselines still run and the gap is recorded instead of faked.
try {
  const { runRestlessBench } = await import('./restless-app.mjs');
  results.transports.restless = await timed('restless', runRestlessBench);
} catch (err) {
  console.log(`restless unavailable: ${err.message}`);
  results.transports.restless = {
    status: 'unavailable',
    error: String(err.message ?? err),
    note: 'Core packages not built/merged yet. Run npm install && npm run build, then npm run bench.',
  };
}
results.transports['rest-polling'] = await timed('rest-polling', runRestPollingBench);
results.transports['rest-ws-full'] = await timed('rest-ws-full', runRestWsBench);

results.appCodeLines = {
  restless: appCodeLines('restless-app.mjs'),
  'rest-polling': appCodeLines('rest-polling.mjs'),
  'rest-ws-full': appCodeLines('rest-ws.mjs'),
  note: 'Non-empty, non-comment lines of each bench implementation, transport plumbing included.',
};

writeFileSync(join(here, 'results.json'), JSON.stringify(results, null, 2) + '\n');

const fmt = (t, path) => {
  let v = t;
  for (const k of path) v = v?.[k];
  return v == null ? '—' : v;
};
console.log('\n=== summary (per reader) ===');
console.log('transport      bytes/mutation  median latency  bulk bytes/mut  idle B/s  reconnect ms  app lines');
for (const [name, t] of Object.entries(results.transports)) {
  console.log(
    name.padEnd(14),
    String(fmt(t, ['main', 'bytesPerMutationPerReader'])).padStart(14),
    String(fmt(t, ['main', 'updateLatencyMs', 'median'])).padStart(15),
    String(fmt(t, ['bulk', 'bytesPerMutationPerReader'])).padStart(15),
    String(fmt(t, ['idle', 'bytesPerSecondPerReader'])).padStart(9),
    String(fmt(t, ['reconnect', 'recoveryMs'])).padStart(13),
    String(results.appCodeLines[name]).padStart(10),
    t.status !== 'ok' ? `  (${t.status})` : '',
  );
}
console.log('\nwrote bench/results.json');
