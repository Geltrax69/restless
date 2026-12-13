# Restless protocol specification

Version 1. This document is the wire contract; `CONTRACT.md` is the build
contract the packages were written against. If the two disagree, this file
describes the protocol as implemented and the discrepancy is a bug.

## Idea

No REST, no cache, no polling. A client **subscribes to state** (a named
live query with arguments) and the server pushes **diffs** as that state
changes. Writes are named **actions** with idempotency keys. One WebSocket
carries everything; there are no per-resource endpoints to design, version,
or invalidate caches for.

Borrowed ideas, credited: content addressing from **Git**, resumable
chunked transfer from **tus**, and diff/replica thinking from **CRDT**
research. All code here is written from scratch; Restless is not a CRDT —
the server is the authority and diffs flow one way.

## Transport and framing

- WebSocket (RFC 6455), one connection per client session.
- Each frame is a single JSON object in one WebSocket text message.
- `protocol` version is `1` (`PROTOCOL_VERSION` in `@restless/protocol`).
- Every server data frame carries `seq`: a monotonically increasing
  per-session sequence number. Clients track the highest `seq` seen and
  present it on reconnect to resume (see below).
- Frame `id`s are client-chosen strings, unique per in-flight request on
  that connection. Subscription ids and action ids share the namespace.

## Client → server frames

```jsonc
{ "type": "hello",     "protocol": 1, "token": "…", "sessionId": "…", "lastSeq": 42 }
{ "type": "subscribe", "id": "s1", "query": "tasks", "args": { "boardId": "b1" },
  "bootSeq": 7 }
{ "type": "unsubscribe", "id": "s1" }
{ "type": "action",    "id": "a1", "name": "create", "args": { "title": "…" },
  "idempotencyKey": "9f1c…" }
{ "type": "ping",      "t": 1734000000000 }
```

- `hello` must be the first frame. `token` is optional and opaque; the
  server's `auth(token)` callback decides who it belongs to. `sessionId`
  and `lastSeq` are sent only when resuming a previous session.
- `subscribe` starts (or replaces, for a reused `id`) a live query.
  Optional `bootSeq` (additive, fix 4) is the publisher seq of an edge
  snapshot the client already booted from; see Edge auto-publish below.
- `action` invokes a named server handler. `idempotencyKey` is required
  and must be stable across retries of the same logical action — the
  client library generates one per `call()` and reuses it when flushing
  its offline outbox.
- `ping` is answered with `pong` echoing `t`; clients use it for
  liveness and clock-skew estimation.

## Server → client frames

```jsonc
{ "type": "welcome",  "sessionId": "…", "seq": 0, "resumed": false,
  "edgeSnapshotUrl": "https://cdn.example/edge/latest/{query}?args={args}" }
{ "type": "snapshot", "id": "s1", "query": "tasks", "args": {…}, "data": {…}, "seq": 1 }
{ "type": "diff",     "id": "s1", "seq": 2, "patch": [ /* PatchOp[] */ ] }
{ "type": "ack",      "id": "a1", "result": {…}, "seq": 3 }
{ "type": "error",    "id": "a1", "code": "forbidden", "message": "…" }
{ "type": "pong",     "t": 1734000000000 }
```

- `welcome` answers `hello`. Optional `edgeSnapshotUrl` (additive,
  fix 4) advertises the edge snapshot URL template for public queries.
  `resumed: true` means the server replayed
  the frames the client missed; `false` means the client must
  re-subscribe and accept fresh snapshots.
- `snapshot` is the full current value of a live query, sent once per
  subscription (and again after a non-resumed reconnect).
- `diff` is an incremental patch against the last value sent for that
  subscription. Applying every diff in `seq` order to the snapshot
  reproduces the server's current value exactly.
- `ack` resolves an action with its handler's return value. Diffs caused
  by the action are sent as their own frames; ordering between an `ack`
  and the diffs it caused is by `seq`, and clients must not assume the
  ack arrives last.
- `error` rejects a request. `id` is omitted for connection-level errors
  (for example a bad `hello`).

### Error codes

| Code | Meaning |
|---|---|
| `unauthorized` | No/invalid token for a server that requires auth. |
| `forbidden` | Authenticated, but the handler's `authorize` said no. |
| `not_found` | Unknown query/action name, or handler-reported missing entity. |
| `bad_request` | Malformed frame or invalid arguments. |
| `conflict` | Handler-reported state conflict (safe to surface to the user). |
| `version` | Protocol version mismatch in `hello`. |
| `internal` | Anything else; message is not guaranteed stable. |

## Patch operations

Diffs use a small JSON-patch-like vocabulary, implemented and tested in
`@restless/protocol` (`diff(a, b)` and the pure `applyPatch(doc, patch)`,
which never mutates its input):

```jsonc
{ "op": "set",    "path": ["tasks", 3, "done"], "value": true }
{ "op": "delete", "path": ["tasks", 3] }
{ "op": "splice", "path": ["tasks"], "index": 6, "deleteCount": 0, "items": [ {…} ] }
```

- `path` is an array of object keys (strings) and array indices (numbers).
  An empty path addresses the document root.
- `set` creates or replaces the value at `path`.
- `delete` removes an object key, or splices out an array element.
- `splice` edits the array at `path` in place: remove `deleteCount`
  elements starting at `index`, then insert `items` there. List appends,
  inserts, removals and reorders are expressed this way when that is
  smaller than replacing the array.
- A patch is applied atomically and in order. An empty patch means the
  recomputed value was identical; servers should not send empty diffs.

Live-query values must be JSON-serialisable. Functions, class instances,
`undefined`, cyclic structures and `BigInt` are out of contract.

## Semantics

### Subscriptions and recomputation

`subscribe` → the server evaluates the live function and replies with a
`snapshot` at the current `seq`. After every successful action, and
whenever application code calls `publish(query?)`, the server recomputes
affected live queries, diffs each against the value last sent to that
session, and sends a `diff` frame if anything changed. Recomputation is
deliberately simple — there is no incremental view maintenance — so live
functions should be cheap or cached by the application.

### Resume

The server keeps a per-session ring buffer of recently sent frames
(default 1000). On reconnect the client sends `hello` with its previous
`sessionId` and the highest `seq` it applied as `lastSeq`:

- If the buffer still covers `lastSeq`, the server replays every buffered
  frame with `seq > lastSeq`, then answers `welcome` with
  `resumed: true`. Subscriptions survive; no new snapshots are needed.
- If the gap is too large (or the session is unknown/expired), the server
  answers `resumed: false` and the client re-subscribes, receiving fresh
  snapshots.

Resume is a bandwidth optimisation, not a durability guarantee: sessions
live in server memory and do not survive a server restart.

### Idempotency

The server dedupes actions by `idempotencyKey` in a bounded cache. A
duplicate action frame returns the original `ack` (same result) without
re-running the handler. This is what makes the client's offline outbox
safe: an action queued offline, flushed on reconnect, and accidentally
sent twice still runs once. Keys must be unique per logical action —
reusing a key for a *different* action returns the first action's result,
which is the caller's bug. The cache is bounded, so a key replayed after
eviction may run again; treat idempotency as protection against retries
and reconnects, not as an exactly-once ledger.

### Auth and authorization

`createRestlessServer({ auth })`: `auth(token)` returns a user context or
`null`. Handlers receive `ctx = { user, sessionId }`. Each live query and
action may define `authorize(ctx, args)`; returning false (or throwing)
rejects with `forbidden`. Authentication answers "who are you";
authorization is per-handler because only the handler knows what the
arguments mean.

### Backpressure

The server checks each socket's `bufferedAmount`. For a slow consumer it
coalesces pending diffs per subscription — latest state wins — instead of
queueing unboundedly. A client that cannot keep up therefore skips
intermediate states but always converges to the current one, and server
memory per session stays bounded by (subscriptions × document size), not
by update rate. The trade-off is real: a slow client may never observe
some intermediate values, so live queries must represent *state*, not an
event log. Events that must not be dropped belong in the state itself
(for example an append-only list inside the document).

### Optimistic updates (client)

`client.call(name, args, { optimistic })` may apply a local mutation to a
named live replica immediately. The server's diff (or an error ack)
replaces/rolls back the optimistic value. This is a latency cosmetic, not
a merge algorithm: concurrent edits resolve as "server wins", and the
optimistic callback should be a pure function of the current replica.

## Companion packages

The core protocol above is `@restless/protocol` + `@restless/client` +
`@restless/server`. The rest of the monorepo builds on the same ideas:

- **`@restless/edge`** — public live queries published as signed,
  content-addressed snapshot/diff chunks (sha256 of canonical JSON, the
  Git idea) served over HTTP with `ETag`, `Cache-Control: public,
  max-age=…, stale-while-revalidate=…`, 304 handling, and HMAC-SHA256
  signatures (`.verify(chunk)`). For read-mostly public data that CDNs
  should cache.

### Edge auto-publish + snapshot boot (fix 4)

Register a query `{ public: true, publicArgs: [{}] }` and pass
`edge: createEdgeAutoPublisher(edge, { baseUrl })` to
`createRestlessServer`, mounting `edge.handler()` on an HTTP origin.
Every change (action, `publish()`, subscribe, `publishEdge()`)
republishes that query+args variant as a signed snapshot chunk
carrying a server-global publisher `seq` (only on actual change).
Public values are computed with an anonymous ctx and must be identical
for every viewer; if `authorize` rejects anonymous, nothing publishes.

Two URLs per variant: the immutable chunk `/edge/<hash>`
(`Cache-Control: public, max-age=31536000, stale-while-revalidate=86400`,
strong `ETag`, 304 on `If-None-Match`) and the mutable latest pointer
`/edge/latest/<query>?args=<json>`
(`Cache-Control: public, max-age=0, stale-while-revalidate=30`, `ETag`
of the current chunk, `Content-Location` of the immutable URL, 304
when unchanged). The welcome frame advertises the pointer as a
`{query}`/`{args}` template in `edgeSnapshotUrl`.

Clients opt in with `edgeBoot: true` (use the advertised template) or
`edgeBoot: { snapshotUrl }` (exact pinned chunk URL, template, or
function). The replica is seeded and emitted from the HTTP snapshot,
then `subscribe` carries `bootSeq`; when the server still holds that
state (bounded history, default 100 per variant) it replies with a
diff to current — empty when already current — instead of a snapshot.
Unknown/evicted `bootSeq`, boot fetch failure, query/args mismatch, or
chunk hash mismatch all fall back to a normal snapshot. Limits:
variants are learned from `publicArgs`, subscriptions, and
`publishEdge()` (an unseeded variant with no subscribers is not
published); history and latest pointers are in-memory per process;
the HMAC secret never reaches clients, so boot integrity is the
content hash plus TLS.
- **`@restless/blob`** — chunked resumable upload/download with sha256
  content addressing and dedupe (the tus idea): create an upload, write
  chunks at offsets, ask status for the next offset after a disconnect,
  complete to get `blob:sha256:…`. Downloads support HTTP `Range`.
- **`@restless/bridge`** — an HTTP façade for things that cannot speak
  the protocol: `GET /queries/:name`, `POST /actions/:name` behind API
  keys with scopes and a token-bucket rate limit; a webhook inbox
  (`POST /webhooks/:name`, `Idempotency-Key` dedupe) whose handlers mutate
  state and `publish()` diffs to live clients; and a minimal
  `importOpenAPI` that turns described upstream endpoints into action
  stubs via explicit mapping.
- **`@restless/cli`** — `restless init|dev|doctor|inspect|replay`:
  scaffold an app, run it, check the environment, pretty-print JSONL
  frame logs, and replay recorded client frames at a server.

## Versioning

`hello.protocol` gates compatibility. A server that cannot speak the
client's version answers `error` with code `version` and closes. Additive
changes (new optional fields, new frame types a peer may ignore) do not
bump the version; changing the meaning of an existing field does.

## Security notes

- Run over `wss://` (TLS) outside localhost; tokens are bearer secrets.
- The demo token in `apps/demo` is a demo. Real deployments issue tokens
  from their own auth system and pass them to `auth()`.
- Live-query arguments are untrusted input: validate them in `authorize`
  and in the handler, exactly as you would a REST query string.
- Edge chunks are public by design — never publish a private query to the
  edge. Blob refs are content hashes: knowing a hash grants read access
  unless the application checks authorization before serving.
