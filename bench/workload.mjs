// Shared workload for every transport in the benchmark, so the comparison
// is about the wire protocol, not about different apps.
//
// Board: 100 tasks. Main phase: 60 small mutations (toggle one task).
// Bulk phase: 10 mutations that rewrite every task title (diffs stop
// helping — this is where Restless is expected to lose). Idle phase:
// no mutations at all (polling keeps paying; push transports should not).
// Reconnect phase: one reader drops, 5 mutations happen, reader returns.

export const N_TASKS = 100;
export const READERS = 5;
export const MUTATIONS = 60;
export const MUTATION_INTERVAL_MS = 40;
export const BULK_MUTATIONS = 10;
export const IDLE_MS = 1500;
export const POLL_INTERVAL_MS = 500;

export function makeBoard() {
  return {
    rev: 0,
    tasks: Array.from({ length: N_TASKS }, (_, i) => ({
      id: `t${i + 1}`,
      title: `Task ${i + 1}: review the quarterly planning document`,
      done: i % 3 === 0,
      assignee: `user-${(i % 7) + 1}`,
      priority: ['low', 'med', 'high'][i % 3],
    })),
  };
}

export function applyToggle(board, i) {
  const task = board.tasks[(i * 37) % board.tasks.length];
  task.done = !task.done;
  board.rev++;
  return task.id;
}

export function applyBulk(board, i) {
  for (const task of board.tasks) task.title = task.title.replace(/ \(rev \d+\)$/, '') + ` (rev ${board.rev + 1})`;
  board.rev++;
}

export const sleep = (ms) => new Promise((r) => setTimeout(r, ms));

export function stats(samples) {
  if (!samples.length) return { n: 0, median: null, p95: null, mean: null };
  const s = [...samples].sort((a, b) => a - b);
  const pick = (q) => s[Math.min(s.length - 1, Math.floor(q * s.length))];
  return {
    n: s.length,
    median: round(pick(0.5)),
    p95: round(pick(0.95)),
    mean: round(s.reduce((a, b) => a + b, 0) / s.length),
  };
}

export const round = (x) => (x == null ? null : Math.round(x * 10) / 10);

export async function waitForRev(getRev, target, timeoutMs = 8000) {
  const t0 = Date.now();
  while (getRev() < target) {
    if (Date.now() - t0 > timeoutMs) throw new Error(`timeout waiting rev ${target}, at ${getRev()}`);
    await sleep(2);
  }
  return Date.now();
}

// Drives the shared phases against a transport adapter:
//   adapter.mutate(kind, i)      -> Promise, performs one mutation
//   adapter.readerRev()          -> rev seen by reader 0
//   adapter.readerBytes()        -> payload bytes received by all readers
//   adapter.dropReader() / healReader() for the reconnect phase
export async function runPhases(adapter) {
  // Mutations are issued on a fixed schedule (not gated on reader 0), and a
  // watcher records when reader 0 first observes each revision. Gating on
  // the reader would phase-lock polling and inflate its latency; issuing
  // blind is what real writers do.
  const revSeenAt = new Map();
  let watching = true;
  const watcher = (async () => {
    while (watching) {
      const rev = adapter.readerRev();
      for (let r = 1; r <= rev; r++) if (!revSeenAt.has(r)) revSeenAt.set(r, Date.now());
      await sleep(2);
    }
  })();

  async function phase(kind, count, startRev) {
    const bytesStart = adapter.readerBytes();
    const issuedAt = [];
    for (let i = 0; i < count; i++) {
      issuedAt.push(Date.now());
      await adapter.mutate(kind, i);
      await sleep(MUTATION_INTERVAL_MS);
    }
    await waitForRev(adapter.readerRev, startRev + count);
    await sleep(50); // let trailing frames/polls land before counting bytes
    const latencies = issuedAt.map((t0, i) => (revSeenAt.get(startRev + i + 1) ?? t0) - t0);
    const bytes = adapter.readerBytes() - bytesStart;
    return {
      mutations: count,
      readerPayloadBytes: bytes,
      bytesPerMutationPerReader: round(bytes / count / READERS),
      updateLatencyMs: stats(latencies),
    };
  }

  let rev = adapter.readerRev();
  const main = await phase('toggle', MUTATIONS, rev);
  rev += MUTATIONS;
  const bulk = await phase('bulk', BULK_MUTATIONS, rev);
  rev += BULK_MUTATIONS;

  const idleStart = adapter.readerBytes();
  await sleep(IDLE_MS);
  const idleBytes = adapter.readerBytes() - idleStart;

  // Reconnect: reader 0 drops, 5 mutations land, reader returns.
  await adapter.dropReader();
  await sleep(300);
  for (let i = 0; i < 5; i++) { await adapter.mutate('toggle', 1000 + i); rev++; }
  const healStart = Date.now();
  const healBytesStart = adapter.readerBytes();
  await adapter.healReader();
  const caughtUpAt = await waitForRev(adapter.readerRev, rev);
  const reconnect = {
    recoveryMs: caughtUpAt - healStart,
    readerBytesDuringRecovery: adapter.readerBytes() - healBytesStart,
    missedMutations: 5,
  };

  watching = false;
  await watcher;
  return {
    main,
    bulk,
    idle: {
      durationMs: IDLE_MS,
      readerPayloadBytes: idleBytes,
      bytesPerSecondPerReader: round(idleBytes / (IDLE_MS / 1000) / READERS),
    },
    reconnect,
  };
}
