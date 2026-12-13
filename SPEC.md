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
- `protocol` version is `1` (`PROTOCOL_VERSION` in `@geltraxgt/restless-protocol`).
- Every server data frame carries `seq`: a monotonically increasing
  per-session sequence number. Clients track the highest `seq` seen and
  present it on reconnect to resume (see below).
- Frame `id`s are client-chosen strings, unique per in-flight request on
  that connection. Subscription ids and action ids share the namespace.
- Additive v1 extensions are **negotiated** in `hello.capabilities`
  (cold-start piggyback, batch frames, zlib compression, bulk
  snapshots). A peer that does not offer them gets the original
  frame shapes exactly; a server that does not understand them
  ignores the extra hello fields and the client falls back to
  plain `subscribe` frames. Negotiated data frames also carry
  `rev`, a server-wide monotonic revision (see Bootstrap).

## Client → server frames

```jsonc
{ "type": "hello",     "protocol": 1, "token": "…", "sessionId": "…", "lastSeq": 42,
  "resumeToken": "…",
  "subscriptions": [ { "id": "s1", "query": "tasks", "args": { "boardId": "b1" },
                       "bootSeq": 7 } ],
  "capabilities": { "piggyback": true, "batch": true, "compression": "zlib",
                    "bulkSnapshot": true, "batchWindowMs": 4 } }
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
- **Cold-start piggyback:** `hello` may also carry `subscriptions`
  (auth + subscriptions + resume token in one frame, so first render
  costs one round trip after the socket opens instead of
  hello → welcome → subscribe → snapshot). The server establishes
  them during hello — authorize and evaluation included — and their
  snapshots ride inside the first `welcome` frame (below).
  `resumeToken` is the opaque token from a previous `welcome`;
  clients send it alongside `sessionId`/`lastSeq` so old servers
  still resume. If both identifiers are sent they must agree.
  Duplicate subscription ids: last wins. Servers cap the count
  (default 100); excess subscriptions get per-subscription errors.
  A piggybacked subscription may carry `bootSeq` (fix 4): when the
  query is public and the server still holds that edge state, the
  welcome answers with a diff in `welcome.diffs` instead of a full
  snapshot in `welcome.snapshots` — one round trip and diff bytes.
  Subscriptions whose edge boot is still in flight (or waiting for
  the welcome-advertised URL) are not piggybacked; the client
  subscribes them after welcome with `bootSeq` instead, since the
  edge seed already rendered.
- `capabilities` offers optional features: `piggyback`, `batch`,
  `compression: "zlib"`, `bulkSnapshot`, and a requested
  `batchWindowMs` (server clamps it). Absent capabilities = old
  client: no batch/compressed frames, no bulk substitution, no
  `rev` fields, welcome keeps its original exact shape.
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
{ "type": "welcome",  "sessionId": "…", "seq": 2, "resumed": false,
  "resumeToken": "…",
  "capabilities": { "piggyback": true, "batch": true, "compression": "zlib",
                    "bulkSnapshot": true, "batchWindowMs": 4,
                    "compressionThresholdBytes": 1024, "bulkSnapshotRatio": 0.85 },
  "snapshots": [ { "type": "snapshot", "id": "s1", "query": "tasks",
                   "args": {…}, "data": {…}, "seq": 1, "rev": 7 } ],
  "diffs": [ { "type": "diff", "id": "s2", "seq": 2, "patch": [ /* PatchOp[] */ ],
               "rev": 7 } ],
  "subscriptionErrors": [ { "type": "error", "id": "s3",
                            "code": "forbidden", "message": "…" } ],
  "edgeSnapshotUrl": "https://cdn.example/edge/latest/{query}?args={args}",
  "rev": 7 }
{ "type": "snapshot", "id": "s1", "query": "tasks", "args": {…}, "data": {…}, "seq": 1, "rev": 7 }
{ "type": "diff",     "id": "s1", "seq": 2, "patch": [ /* PatchOp[] */ ], "rev": 8 }
{ "type": "ack",      "id": "a1", "result": {…}, "seq": 3, "rev": 9 }
{ "type": "batch",    "seq": 5, "frames": [ /* snapshot|diff|ack, seq order */ ] }
{ "type": "compressed", "seq": 5, "encoding": "zlib", "data": "<base64>" }
{ "type": "error",    "id": "a1", "code": "forbidden", "message": "…" }
{ "type": "pong",     "t": 1734000000000 }
```

- `welcome` answers `hello`. Optional `edgeSnapshotUrl` (additive,
  fix 4) advertises the edge snapshot URL template for public queries.
  `resumed: true` means the server replayed
  the frames the client missed; `false` means the client must
  re-subscribe and accept fresh snapshots. For an extended hello
  (capabilities / subscriptions / resumeToken present) it also
  carries `resumeToken`, the negotiated `capabilities`, and — when
  subscriptions were piggybacked — `snapshots`, `diffs` (bootSeq
  catchups, see above), plus `subscriptionErrors` for the ones that
  failed (a failed subscription never fails the hello; auth failure
  still does).
  Each welcome snapshot/diff has its own `seq` (≤ `welcome.seq`) and
  is in the resume buffer. On a resumed session, piggybacked
  subscriptions that already exist unchanged get no snapshot
  (replay covers them); new or changed ones are snapshotted and
  their superseded replay frames are withheld. A plain old hello
  gets the original exact welcome shape with none of these fields,
  except `edgeSnapshotUrl` when an edge publisher is configured.
- `batch` coalesces a burst of data frames (snapshot/diff/ack only,
  in `seq` order, never nested; `batch.seq` is the highest inner
  seq). Clients apply every inner frame, then emit once per
  affected subscription with its final state; ack promises resolve
  after those emits. Only sent to clients that negotiated `batch`.
- `compressed` wraps one data frame (welcome/batch/snapshot/diff/
  ack): zlib (RFC 1950) + base64, `seq` equal to the inner frame's.
  Only for negotiated `compression: "zlib"`, only at/above the
  server threshold (default 1024 bytes), and only when smaller.
  Error/pong frames are never batched or compressed.
- `rev` (negotiated sessions only) is a server-wide monotonic
  revision stamped on snapshot/diff/ack frames in creation order.
  It exists to reconcile the HTTP bootstrap against the socket
  stream; per-session ordering is still `seq`.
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
`@geltraxgt/restless-protocol` (`diff(a, b)` and the pure `applyPatch(doc, patch)`,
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

### Cold start

Two mechanisms, usable together:

1. **Piggybacked hello** (above): auth, subscriptions and the
   resume token travel in the first client frame; snapshots return
   inside the first server frame. A client that calls `live()`
   before `connect()` renders from the welcome — one round trip
   after socket open, no subscribe round trip. Against an old
   server the welcome has no `snapshots` field and the client
   falls back to `subscribe` frames automatically.
2. **HTTP snapshot bootstrap** (opt-in client option): in parallel
   with the socket connect, the client POSTs
   `{ token?, subscriptions: [{id, query, args}] }` to
   `<path>/bootstrap` (token may be a Bearer header instead).
   The response is
   `{ type: "bootstrap", rev, snapshots: [{id, query, args, data, rev}], errors: [error…] }`,
   `Cache-Control: no-store`, gzipped above the compression
   threshold when accepted. Auth failure is a 401 for the whole
   request; per-subscription failures ride `errors`. `listen()`
   serves the endpoint; with `attach()` the app routes
   `server.handleBootstrap(req, res)` (or `bootstrapHandler()` /
   the express adapter) itself.
   **Reconciliation by `rev`:** a bootstrap snapshot renders as
   soon as it lands, unless socket state with a higher `rev` was
   already applied (then it is discarded). Socket frames older
   than a rendered bootstrap snapshot still update the
   authoritative replica silently but are not rendered until a
   frame with `rev` ≥ the bootstrap rev arrives — so neither path
   can overwrite newer state with stale state, and the diff chain
   (whose base is the socket snapshot) is never disturbed.

### Bulk changes and coalescing

For negotiated `batch` sessions the server coalesces outbound
data frames over a short window (default 4 ms; client may request,
server clamps to `maxBatchWindowMs`, default 50; 0 = same-turn
coalescing; negative server option disables batching). Inside the
window, repeated changes to one subscription collapse to a single
frame built at flush time from the last state sent to the latest
state — intermediate states cost zero bytes, the same
latest-state-wins trade-off as backpressure coalescing. A flush
with one frame sends it bare; with more, one `batch` frame.
Batches flush early at `maxBatchFrames` (default 100) or
~`maxBatchBytes` (default 256 KiB) queued. Diff-before-ack order
is preserved inside a batch. Frames are seq-stamped and buffered
for resume at flush time; disconnecting mid-window flushes the
queue into the resume buffer. Resume replay itself stays
frame-by-frame so clients observe intermediate states in order.

**Bulk fallback:** when a diff frame would be at least
`bulkSnapshotRatio` (default 0.85) of the snapshot frame's size
(and at least `bulkSnapshotMinBytes`, default 512), the server
sends a snapshot instead of the diff — no larger, cheaper to
apply, compresses at least as well (the compressed-snapshot
fallback when compression is negotiated). Only for sessions that
negotiated `bulkSnapshot`; other clients keep receiving diffs,
and small changes always stay diffs. Clients must therefore
accept a `snapshot` for an existing subscription at any time
(the reference client always has).

### Resume

The server keeps a per-session ring buffer of recently sent frames
(default 1000). On reconnect the client sends `hello` with its previous
`sessionId` (and/or the `resumeToken` from its last welcome) and the
highest `seq` it applied as `lastSeq`:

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

The core protocol above is `@geltraxgt/restless-protocol` + `@geltraxgt/restless-client` +
`@geltraxgt/restless-server`. The rest of the monorepo builds on the same ideas:

- **`@geltraxgt/restless-edge`** — public live queries published as signed,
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
An already-booted subscription piggybacked on `hello` carries
`bootSeq` there instead and the diff rides `welcome.diffs`.
Unknown/evicted `bootSeq`, boot fetch failure, query/args mismatch, or
chunk hash mismatch all fall back to a normal snapshot. Limits:
variants are learned from `publicArgs`, subscriptions, and
`publishEdge()` (an unseeded variant with no subscribers is not
published); history and latest pointers are in-memory per process;
the HMAC secret never reaches clients, so boot integrity is the
content hash plus TLS.
- **`@geltraxgt/restless-blob`** — chunked resumable upload/download with sha256
  content addressing and dedupe (the tus idea): create an upload, write
  chunks at offsets, ask status for the next offset after a disconnect,
  complete to get `blob:sha256:…`. Downloads support HTTP `Range`.
- **`@geltraxgt/restless-bridge`** — an HTTP façade for things that cannot speak
  the protocol: `GET /queries/:name`, `POST /actions/:name` behind API
  keys with scopes and a token-bucket rate limit; a webhook inbox
  (`POST /webhooks/:name`, `Idempotency-Key` dedupe, optional
  HMAC-SHA256 signature verification — `sha256=<hex>` over the raw body
  or timestamped `t=…,v1=…`) whose handlers mutate state and
  `publish()` diffs to live clients; OpenAPI 3 generation from the
  live/action registry (`server.registry()`, handler
  `description`/`inputSchema`/`outputSchema` when declared), served as
  JSON at `GET /openapi.json` (key required when API keys are
  configured); configurable CORS (off by default); one REST error shape
  on every route, `{error:{code,message,status,requestId}}`; and a
  minimal `importOpenAPI` that turns described upstream endpoints into
  action stubs via explicit mapping.
- **`@geltraxgt/restless-cli`** — `restless init|dev|doctor|inspect|replay` plus
  `query|action|tail`, curl for a running server: one-shot live query /
  action and a subscribing tail with pretty diffs
  (`~ tasks[0].done = true`), over the wire protocol by default or
  HTTP against the bridge / dev debug endpoint. `--log` exports frames
  as JSONL (`{ts,dir,frame}`, hello tokens redacted) for
  `inspect`/`replay --token …`. The server's HTTP debug endpoint
  (`/__restless/debug`: index, query, action, frame-log export) is
  **off by default**, warns loudly when enabled, and is dev-only.

## Versioning

`hello.protocol` gates compatibility. A server that cannot speak the
client's version answers `error` with code `version` and closes. Additive
changes (new optional fields, new frame types a peer may ignore) do not
bump the version; changing the meaning of an existing field does.
The cold-start/bulk extensions are additive and negotiated:
new client ↔ old server falls back to subscribe frames and plain
diffs; old client ↔ new server receives the original frame shapes
(no batch/compressed frames, no bulk substitution, no `rev`; welcome
keeps its original shape plus `edgeSnapshotUrl` when an edge
publisher is configured) because it offered no capabilities.

## Security notes

- Run over `wss://` (TLS) outside localhost; tokens are bearer secrets.
- The demo token in `apps/demo` is a demo. Real deployments issue tokens
  from their own auth system and pass them to `auth()`.
- Live-query arguments are untrusted input: validate them in `authorize`
  and in the handler, exactly as you would a REST query string.
- The bootstrap endpoint takes the same bearer token as `hello`
  (body or `Authorization` header) over HTTP: serve it over HTTPS
  outside localhost, same as `wss://`. Its responses are per-user
  and `no-store`; the default CORS origin is `*` (bearer tokens,
  no cookies) — restrict it with `bootstrapCorsOrigin` if your
  deployment needs to. `resumeToken` is a bearer credential for
  the session: treat it like the token.
- Edge chunks are public by design — never publish a private query to the
  edge. Blob refs are content hashes: knowing a hash grants read access
  unless the application checks authorization before serving.
