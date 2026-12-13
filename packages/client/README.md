# @geltraxgt/restless-client

Live replica + offline outbox over one WebSocket.

```ts
import { RestlessClient } from "@geltraxgt/restless-client";
// In Node pass a WebSocket impl (browsers use the global):
import { WebSocket } from "ws";

const client = new RestlessClient("ws://localhost:8080/restless", {
  token,
  WebSocketImpl: WebSocket,
  storage: localStorage, // optional, persists the offline outbox
});
await client.connect();

const sub = client.live("tasks", {}, (tasks) => render(tasks));
sub.get();          // current replica, undefined until first snapshot
sub.unsubscribe();

const task = await client.call("createTask", { title: "hi" });
await client.doIt("toggleTask", { id: task.id }); // alias for call()
```

- **Offline outbox** — `call()` while disconnected queues (memory +
  optional localStorage-compatible `storage`) and flushes on
  reconnect with the same idempotency keys, so resends are deduped
  server-side. Pending promises resolve on ack. A new client
  instance with the same storage restores and flushes the queue.
- **Cold start** — `live()` before `connect()` piggybacks auth +
  subscriptions + resume token on hello; snapshots ride the first
  `welcome` frame (one round trip). Old servers fall back to
  subscribe frames automatically. Opt-in `bootstrap: true` also
  races an HTTP snapshot bootstrap against the socket and renders
  whichever lands first, reconciled by server `rev` so stale state
  never wins. `client.capabilities` shows what was negotiated.
- **Bulk** — negotiates batch frames (applied together, one emit
  per subscription), zlib-compressed frames, and bulk-diff-to-
  snapshot substitution. Opt out with `batch: false`,
  `compression: false`, `bulkSnapshot: false`, `piggyback: false`;
  tune with `batchWindowMs`.
- **Reconnect/resume** — exponential backoff (`reconnect` option),
  resume via `sessionId`/`resumeToken`+`lastSeq`; if the server can't resume,
  subscriptions re-create and fresh snapshots replace replicas.
  Auth/version errors are fatal (no retry loop). `disconnect()`
  drops the socket but keeps state + auto-reconnect; `close()` is
  final and rejects pending calls.
- **Optimistic** — `call(name, args, { optimistic: { query, args?,
  apply } })` mutates that live replica immediately. Authoritative
  state is tracked underneath; on ack the overlay is dropped and
  server state emitted (no double-apply), on error it rolls back.
  Limit: while an optimistic action is in flight, other updates to
  that one subscription are held until it settles.
- `onStatus("connected"|"disconnected")`, `onError(err, frame)` for
  errors not tied to a call (e.g. forbidden subscription),
  `client.connected`, `client.outboxSize`, `client.ping()`.

React (optional peer, not required by the core client):

```tsx
import { useLive } from "@geltraxgt/restless-client/react";
const tasks = useLive<Task[]>(client, "tasks", {}); // undefined while loading
```
