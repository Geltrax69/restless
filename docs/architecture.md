# Restless architecture

## Shape of the system

```
┌──────────────────────────── client ────────────────────────────┐
│  app code ── live(query,args,cb) ──▶ local replica (snapshot   │
│           └─ call(action,args) ───▶  + applied diffs)          │
│  offline outbox (idempotency keys) · reconnect + resume        │
└───────────────────────────┬────────────────────────────────────┘
                            │  one WebSocket, JSON frames (SPEC.md)
┌───────────────────────────▼────────────────────────────────────┐
│  @restless/server                                              │
│  sessions · subscriptions · seq + replay ring buffer           │
│  action dispatch (auth, authorize, idempotency dedupe)         │
│  recompute live queries ──▶ diff vs last-sent ──▶ diff frames  │
│  backpressure: coalesce per subscription for slow sockets      │
└──────┬──────────────────┬──────────────────┬───────────────────┘
       │                  │                  │
  your state/DB     @restless/edge     @restless/bridge
  (any store)       signed chunks      HTTP queries/actions,
                    for CDNs           webhooks, OpenAPI import
                    @restless/blob     @restless/cli
                    chunked uploads    init/dev/doctor/inspect/replay
```

Packages: `protocol` (frames, diff/patch, errors) ← `client`, `server`;
`edge`, `blob`, `bridge`, `cli` build on the core. The demo
(`apps/demo`) and benchmark (`bench/`) are consumers, not part of the
runtime.

## Data flow, one edit

1. Panel A calls `call('toggle', { id })`. The client assigns an
   idempotency key and sends an `action` frame (or queues it in the
   outbox if offline).
2. The server authenticates the session (done once, at `hello`),
   authorizes the action, checks the idempotency cache, and runs the
   handler against application state.
3. The server recomputes live queries affected by the action, diffs each
   result against the value last sent to each subscribed session, and
   sends `diff` frames with the next per-session `seq`.
4. Every subscribed client applies the patch to its local replica and
   invokes its callback. The actor also receives an `ack` with the
   handler's return value.
5. External changes (a webhook, a cron job, another service writing the
   DB) enter the same flow at step 3 via `server.publish(query?)`.

There is no client cache to invalidate and no polling interval to tune.
Freshness is bounded by one round trip plus handler/recompute time.

## The pieces that carry the design

### Diff/patch (`@restless/protocol`)

`diff(a, b)` produces `set`/`delete`/`splice` ops; `applyPatch` is pure.
This is the bandwidth story: a one-field change in a 100-task board is a
~100-byte frame instead of a ~12 KB document (see `bench/results.json`).
It is also the honesty boundary: when everything changes at once (bulk
rewrite), a diff is the document plus patch overhead, and Restless loses
to full-payload broadcast on bytes. The benchmark publishes that case.

### Sessions, seq, and resume

Each connection is a session with a monotonic `seq` and a ring buffer of
recently sent frames (default 1000). Reconnecting with `sessionId` +
`lastSeq` replays exactly the missed frames; if the buffer no longer
covers the gap, the client re-subscribes for fresh snapshots. Sessions
are in-memory: a server restart means fresh snapshots, not data loss —
application state lives in the application's store.

### Idempotency cache

Action results are cached by idempotency key (bounded). Retries,
double-submits, and outbox flushes after a reconnect return the original
ack without re-running the handler. Bounded means eviction is possible;
this protects against transport retries, not against replaying a key
next week.

### Offline outbox (client)

Actions taken while disconnected queue locally (memory, plus an optional
localStorage-compatible adapter) with their original idempotency keys and
flush in order on reconnect. Their promises resolve on ack. The demo
shows the queue length while a panel is killed.

### Backpressure by coalescing

If a socket's `bufferedAmount` grows, the server stops queueing diffs for
that session and instead remembers "this subscription is dirty"; when the
socket drains, one diff from last-sent to current state is sent. Memory
per session is bounded by subscription document sizes, and slow clients
converge to current state while skipping intermediates. Consequence:
live queries model state, never an event log.

### Edge, blob, bridge

- **Edge** turns a public live query into signed, content-addressed
  (sha256 of canonical JSON — the Git idea) snapshot/diff chunks that
  CDNs cache with ETag/`stale-while-revalidate`. Private data never goes
  here.
- **Blob** is chunked, resumable, content-addressed file transfer (the
  tus idea) with dedupe; documents reference `blob:sha256:…` instead of
  embedding bytes in diffs.
- **Bridge** is the HTTP on-ramp: API-key queries/actions with scopes and
  rate limits, a deduped webhook inbox that publishes diffs, and minimal
  OpenAPI import so upstream REST services appear as actions.

## Scaling, honestly

This is a single-process design. One Node process holds sessions,
subscriptions, replay buffers and the idempotency cache in memory.
That comfortably serves the demo/bench scale and a lot of real apps, and
it is the limit: there is no cross-process session sharing, no pub/sub
fan-out between instances, and no persistence of sessions or outbox
server-side. Running two instances behind a load balancer today means
sticky sessions and `publish()` only reaching clients on the instance
that received the change. The roadmap (README) names the work: shared
pub/sub for publish fan-out, externalised idempotency/session storage,
and per-subscription recompute scheduling. Until then, scale vertically
and keep live functions cheap — recompute is O(document) per affected
subscription per action, with no incremental view maintenance.

## Failure modes

| Failure | Behaviour |
|---|---|
| Client disconnects mid-action | Action may or may not have run; outbox retry with the same idempotency key resolves the ambiguity without double-applying. |
| Client offline for a long time | Resume buffer expires → fresh snapshots; queued actions still flush. |
| Server restarts | Sessions die; clients reconnect, re-subscribe, get snapshots. App state is wherever the app stores it. |
| Slow consumer | Diffs coalesce; client skips intermediates, converges to current state; server memory stays bounded. |
| Handler throws | `error` frame with a protocol code; no diffs for that action; other sessions unaffected. |
| Duplicate action frame | Original ack returned from the idempotency cache; handler not re-run. |
| Bad/expired token | `unauthorized` at `hello`; client refreshes token and reconnects. |

## Credits

Content addressing from Git, resumable uploads from tus, and the
replica/diff mindset from CRDT research. Restless itself is
server-authoritative and much simpler than a CRDT — that simplicity is
the point, and its limits (no offline multi-writer merge) are documented
rather than papered over.
