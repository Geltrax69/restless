# Restless in Node / TypeScript

The reference implementation. Server, client, protocol, and the companion
packages (edge, blob, bridge, CLI) are TypeScript in this repo's
`packages/`.

## How to add it today

The packages are named `@geltraxgt/restless-{protocol,client,server,edge,blob,bridge,cli}`
(all version `0.1.0`), publish-ready but **not on npm yet** — the first
publish is the owner's step, tracked in [RELEASING.md](../../RELEASING.md)
and issue #29. So this does **not** work yet:

```bash
# ROADMAP — will work once the first npm publish lands (issue #29).
# Do not put this in a project today; it will not resolve.
npm install @geltraxgt/restless-server @geltraxgt/restless-client
```

What works today, in order of least friction:

1. **Work in a clone** (trying it out, contributing, running the demo):
   ```bash
   git clone https://github.com/GeltraxGT/restless.git
   cd restless
   npm install
   npm run build
   npm run demo          # http://localhost:4731, ws path /restless, token "demo"
   ```
   The monorepo is npm workspaces (`packages/*`, `apps/*`), so
   `@geltraxgt/restless-*` imports resolve locally after `npm install`.
2. **Vendor the built packages** into your app (what the real app
   [PulseBoard](https://github.com/GeltraxGT/pulseboard) does today):
   clone, `npm install && npm run build`, copy the `packages/*/dist`
   output you need into e.g. `vendor/restless/`, and point your
   `package.json` at it with `file:` dependencies or path aliases. Pin
   the commit you vendored from and re-copy to upgrade.
3. **Git dependency on the monorepo** — possible, but the packages live
   in workspace subdirectories, so this needs a tool that understands
   monorepo subdirectory installs. Vendoring (option 2) is the path
   that is actually exercised today; prefer it.

Runtime requirements: the server depends on `ws` (installed with it).
The client has no runtime dependencies beyond
`@geltraxgt/restless-protocol`; it uses the global `WebSocket` (browsers,
Node ≥ 22). On older Node, pass an implementation:
`new RestlessClient(url, { WebSocketImpl: WebSocket })` with the `ws`
package. React is an optional peer, only for the
`@geltraxgt/restless-client/react` entry point.

## Server

```ts
import { createRestlessServer } from '@geltraxgt/restless-server';

interface Task { id: string; title: string; done: boolean }

const tasks: Task[] = [
  { id: 't1', title: 'Subscribe to state, not endpoints', done: true },
  { id: 't2', title: 'Ship it', done: false },
];
let nextId = 3;
const board = () => ({
  tasks: tasks.map((t) => ({ ...t })),
  count: tasks.length,
  open: tasks.filter((t) => !t.done).length,
});

const restless = createRestlessServer({
  // token is whatever the client sent in hello; return a user ctx or null.
  auth: (token) => (token === 'demo' ? { id: 'demo-user' } : null),
});

// Live query: (args, ctx) -> JSON-serialisable state. Recomputed after
// every successful action and on publish(); clients get diffs.
restless.live('tasks', () => board());

// Actions: (args, ctx) -> result (sent back in the ack frame).
restless.action('create', ({ title }: { title: string }) => {
  const task = { id: `t${nextId++}`, title: String(title ?? '').trim(), done: false };
  if (!task.title) throw new Error('title is required');
  tasks.push(task);
  return { task };
});
restless.action('toggle', ({ id }: { id: string }) => {
  const task = tasks.find((t) => t.id === id);
  if (!task) throw new Error(`no such task: ${id}`);
  task.done = !task.done;
  return { task: { ...task } };
});

await restless.listen(4731);   // ws://127.0.0.1:4731/restless
// or attach to your own HTTP server: restless.attach(httpServer, '/restless')
```

Per-handler authorization is an option on registration:
`restless.live('tasks', fn, { authorize: (ctx, args) => … })` — returning
false (or throwing) rejects with a `forbidden` error frame. Call
`await restless.publish('tasks')` when state changes outside an action
(a webhook, a cron job) to push diffs to subscribers.

## Client: connect/auth, subscribe, snapshot → diff, action

```ts
import { RestlessClient } from '@geltraxgt/restless-client';

interface Board { tasks: Task[]; count: number; open: number }

const client = new RestlessClient('ws://127.0.0.1:4731/restless', {
  token: 'demo',                       // sent in hello; auth() decides
  onStatus: (s) => console.log(s),     // 'connected' | 'disconnected'
  onError: (err) => console.error(err.code, err.message),
});

// live() before connect() is fine — subscriptions piggyback on hello,
// so the first snapshot rides the welcome frame (one round trip).
// The callback fires with the snapshot, then again per applied diff.
const sub = client.live<Board>('tasks', {}, (board) => {
  render(board);                       // board.count, board.open, board.tasks…
});
await client.connect();

const ack = await client.call<{ task: Task }>('create', { title: 'Ship it' });
// ack === { task: { id: 't3', title: 'Ship it', done: false } }
// The diff and the ack are both applied before call() resolves.

sub.unsubscribe();
client.close();                        // final: no reconnect, pending calls reject
```

Notes:

- `client.live(query, args, cb)` returns `{ id, unsubscribe(), get() }`;
  `get()` is the current replica or `undefined` before the first snapshot.
- `client.call(name, args)` generates an idempotency key per call;
  pass `{ idempotencyKey }` to dedupe across client instances, and
  `{ optimistic: { query, apply } }` for an optimistic local mutation
  (server wins on reconcile; see SPEC.md).
- React: `import { useLive } from '@geltraxgt/restless-client/react'`,
  then `const board = useLive<Board>(client, 'tasks', {})` —
  `undefined` until the first snapshot.

## Offline queue and resume

Both are built in; there is nothing to wire up:

```ts
client.disconnect();                   // drop socket, keep subscriptions+outbox,
                                       // auto-reconnect (demo kill-switch)
const queued = client.call('toggle', { id: 't2' });  // queued in the outbox
console.log(client.outboxSize);        // 1
await queued;                          // resolves after reconnect + flush
```

On reconnect the client sends `hello` with its `sessionId`, `lastSeq`,
and `resumeToken`; if the server can replay, missed diffs apply in order
and subscriptions survive. If not (`resumed: false`), it re-subscribes
and fresh snapshots replace the replicas. Outbox entries flush with their
original idempotency keys, so a flush that races a retry still runs each
action once. Pass `storage` (a localStorage-compatible adapter) in the
client options to persist the outbox across page reloads, and
`reconnect: { initialDelayMs, maxDelayMs, maxAttempts }` to tune backoff
(default: 250 ms doubling to 5 s, never gives up).

## Raw frames (no client package)

If you only want the protocol — e.g. to test a server, or in a runtime
where the client package does not fit — the wire is plain JSON. Node ≥ 22
has a global `WebSocket`; `applyPatch` comes from
`@geltraxgt/restless-protocol`:

```js
import { applyPatch } from '@geltraxgt/restless-protocol';

const ws = new WebSocket('ws://127.0.0.1:4731/restless');
let board, lastSeq = 0;
const send = (frame) => ws.send(JSON.stringify(frame));

ws.onopen = () =>
  // capabilities:{} = extended hello (welcome carries resumeToken)
  // that opts into nothing: no batch/compressed frames to handle.
  send({ type: 'hello', protocol: 1, token: 'demo', capabilities: {} });

ws.onmessage = (event) => {
  const frame = JSON.parse(event.data);
  if (frame.seq && frame.type !== 'welcome')
    lastSeq = Math.max(lastSeq, frame.seq);
  if (frame.type === 'welcome') {
    send({ type: 'subscribe', id: 's1', query: 'tasks', args: {} });
  } else if (frame.type === 'snapshot') {
    board = frame.data;
    send({ type: 'action', id: 'a1', name: 'create',
           args: { title: 'Raw frames' },
           idempotencyKey: crypto.randomUUID() });
  } else if (frame.type === 'diff') {
    board = applyPatch(board, frame.patch);   // pure; returns a new doc
  } else if (frame.type === 'ack') {
    console.log(frame.result, board);         // diff may precede the ack
  } else if (frame.type === 'error') {
    console.error(frame.code, frame.message);
  }
};
```

For resume, keep `welcome.sessionId` and `welcome.resumeToken` and send
them with `lastSeq` in the next `hello` — see
[the README flow](README.md#the-wire-in-60-seconds) and the Python/Go
clients, which implement the full loop.

## Testing

- In this repo: `npm test` builds everything and runs unit, integration
  (real WebSocket client ↔ server), and conformance tests.
- In your app, test the server handlers as plain functions, and drive
  one scripted raw-frames client (above) against a listening server for
  the wire-level assertions: snapshot shape, diff-after-action,
  `resumed: true` after a drop, duplicate idempotency key → one effect.
- Conformance vectors (landing in PR #35, not on `main` yet) will pin
  frame shapes and patch semantics cross-language; `@geltraxgt/restless-protocol`
  exports `diff`/`applyPatch`/`parseClientFrame`/`parseServerFrame` to
  check them against from TypeScript.

```ts
import { applyPatch, diff } from '@geltraxgt/restless-protocol';
import assert from 'node:assert';

const before = { tasks: [{ id: 't1', done: false }], count: 1 };
const after  = { tasks: [{ id: 't1', done: true }],  count: 1 };
assert.deepEqual(applyPatch(before, diff(before, after)), after);
```

## Pitfalls

- **npm install will not work yet** (see above). If a tutorial or an
  LLM tells you to `npm install @geltraxgt/restless-client` today, it
  is ahead of reality; vendor or clone.
- **Handler argument order is `(args, ctx)`**, where
  `ctx = { user, sessionId }` and `user` is whatever `auth()` returned.
- **Live values must be JSON-serialisable** — no functions, class
  instances, `undefined`, cycles, or `BigInt`. Large binaries go through
  `@geltraxgt/restless-blob` refs, not diffs.
- **Live functions are recomputed whole** (O(document)) per affected
  subscription per action. Keep them cheap or cache in your app.
- **State, not events:** slow clients get coalesced diffs and may skip
  intermediate values. Must-not-drop events belong inside the state
  (e.g. an append-only list) or in a real queue.
- **Node scripts and reconnect:** the reconnect timer is `unref()`'d so
  it does not keep a Node process alive by itself. A bare script that
  disconnects and awaits a queued call can exit before reconnecting —
  keep the event loop alive (a server, an interval) or `await` something
  else. Browsers are unaffected.
- **Idempotency is retry protection**, bounded-cache sized (default
  1000 keys), not an exactly-once ledger across eviction or restarts.
- The demo token (`demo`) and in-memory board are a demo. Issue real
  tokens from your own auth system; run `wss://` outside localhost.
