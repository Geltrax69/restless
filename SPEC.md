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

- WebSocket (RFC 6455), one connection per client session. The
  reference server upgrades only the exact configured pathname
  (default `/restless`; the query string is ignored, no subprotocol
  is negotiated, and `permessage-deflate` is not enabled — the only
  frame compression is the application-level `compressed` frame).
- Each frame is a single JSON object in one WebSocket text message.
  The server `JSON.parse`s the message payload as UTF-8 text; a
  payload that is not a JSON object with a string `type`, or that
  fails the per-frame validation below, is answered with a
  connection-level `error` (`bad_request`, no `id`) and the socket
  stays open. Unknown extra fields on any frame are ignored
  (forward compatibility); unknown frame `type`s from a client get
  a `bad_request` error, while the reference client silently
  ignores unparseable/unknown server frames.
- `protocol` version is `1` (`PROTOCOL_VERSION` in `@geltraxgt/restless-protocol`).
- Every server data frame carries `seq`: a monotonically increasing
  per-session sequence number. Clients track the highest `seq` seen and
  present it on reconnect to resume (see below). `seq` is stamped
  only on `snapshot`/`diff`/`ack` frames (and copied onto the
  `welcome`/`batch`/`compressed` wrappers around them); `error` and
  `pong` never consume a `seq`. A fresh session starts at `seq` 0,
  so a plain first `welcome` has `"seq": 0` and the first data
  frame is `seq` 1. `welcome` itself is never stored in the resume
  buffer and does not consume a `seq` — `welcome.seq` is the
  highest data-frame `seq` issued so far in the session. Delivered
  `seq`s are strictly increasing within a session but are **not
  guaranteed contiguous** (coalescing, withheld replay frames, and
  dropped queued frames all create gaps); a client must track the
  maximum, never require `lastSeq + 1`.
- Frame `id`s are client-chosen strings, unique per in-flight request on
  that connection. Subscription ids and action ids share the namespace:
  an `error`/`ack`/`snapshot`/`diff` is correlated by `id` alone.
  The reference client generates `s…`/`a…`/`k…` ids (counter +
  random suffix); a stranger client may use any strings, including
  empty ones (validation checks only `typeof === "string"`).
- Client frames on one connection are handled **strictly in arrival
  order** (the server serialises them), so pipelined frames cannot
  overtake each other on the server. Application-side `publish()`
  calls and other sessions' actions may still interleave.
- Additive v1 extensions are **negotiated** in `hello.capabilities`
  (cold-start piggyback, batch frames, zlib compression, bulk
  snapshots). A peer that does not offer them gets the original
  frame shapes exactly; a server that does not understand them
  ignores the extra hello fields and the client falls back to
  plain `subscribe` frames. Negotiated data frames also carry
  `rev`, a server-wide monotonic revision (see Bootstrap).
- There is no server-side hello timeout, heartbeat, or frame-size
  limit configured by the reference server (the `ws` library
  defaults apply); liveness is the client's `ping` (see below).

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
  liveness and clock-skew estimation. `t` is an opaque number echoed
  verbatim (the reference client sends `Date.now() + Math.random()`
  and matches the pong by exact `t` equality; it sets no timeout,
  so a lost pong leaves its `ping()` promise pending). A `pong`
  may overtake data frames still queued in a batch window — it
  carries no `seq`, so this is harmless.

### Client frame fields

`args` is any JSON value on every frame that carries it (not only
an object); when omitted/`null` the server passes `{}` to the
handler. Handler return values of `undefined` become `null` on the
wire; all values cross the wire as a JSON round-trip (so `Date`
becomes its ISO string, `undefined` object members are dropped).

| Frame | Field | Required | Type / notes |
|---|---|---|---|
| `hello` | `protocol` | yes | number, must equal `1` exactly (`"1"` is `bad_request`, `2`/`1.5` is `version`) |
| | `token` | no | string, opaque bearer token for `auth(token)` |
| | `sessionId` | no | string, previous session to resume |
| | `lastSeq` | no | number, highest `seq` applied; resume is only attempted when present |
| | `resumeToken` | no | string, opaque token from a previous extended `welcome` |
| | `subscriptions` | no | array of `{id, query, args?, bootSeq?}` (piggyback, below) |
| | `capabilities` | no | object, see negotiation table below |
| `subscribe` | `id`, `query` | yes | strings; reusing an `id` replaces that subscription |
| | `args` | no | any JSON, default `{}` |
| | `bootSeq` | no | non-negative integer publisher seq of an edge snapshot already held |
| `unsubscribe` | `id` | yes | string; unknown ids are a silent no-op, never answered |
| `action` | `id`, `name` | yes | strings |
| | `args` | no | any JSON, default `{}` |
| | `idempotencyKey` | yes | non-empty string (empty/missing is `bad_request`) |
| `ping` | `t` | yes | number, echoed in `pong` |

Validation is exactly the table above (plus `bootSeq` integrality
and capability field types): ids/names may be empty strings,
`lastSeq` may be fractional or negative (it is only compared
against the buffer), and no length limits are enforced.

`hello` must be the first frame: any other frame before a
successful hello is answered `bad_request`
(`"hello required before other frames"`, with the frame's `id`
when it has one) and the socket stays open. A second `hello` on
an established connection is `bad_request` (`"duplicate hello"`)
and the connection stays up. Only the hello failures in the
close-code table below close the socket.

### Capability negotiation

| `hello.capabilities` field | Type | Negotiated result in `welcome.capabilities` |
|---|---|---|
| `piggyback` | boolean | echoed as `piggyback` — note the server processes `hello.subscriptions` **whether or not** this is `true`; the flag only advertises client support |
| `batch` | boolean | `batch` is `true` only if requested and the server's `batchWindowMs >= 0` |
| `compression` | boolean or `"zlib"` | `compression: "zlib"` if `true` or `"zlib"` was offered and the server threshold is finite and `>= 0`, else `null` |
| `bulkSnapshot` | boolean | `true` only if requested and the server ratio is finite and `> 0` |
| `batchWindowMs` | number `>= 0` | effective window: requested (or server default 4) clamped to `[0, maxBatchWindowMs]` (default 50); `0` when batch is off |

`welcome.capabilities` is present iff the hello carried a
`capabilities` object (even an empty/all-false one), and then
always contains all seven fields: `piggyback`, `batch`,
`compression`, `bulkSnapshot`, `batchWindowMs`,
`compressionThresholdBytes`, `bulkSnapshotRatio` (the last two
echo server configuration even when the feature is off). Unknown
capability keys are ignored; wrongly-typed known keys are
`bad_request`. Sessions with a `capabilities` object are
"negotiated" and get `rev` on data frames; sessions without one
never see `rev`, `batch`, or `compressed` frames and never get a
bulk snapshot substitution.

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
  ack): zlib (RFC 1950, Node `deflateSync` default level) +
  standard padded base64 of the inner frame's JSON text, `seq`
  equal to the inner frame's. Only for negotiated
  `compression: "zlib"`, only when the inner JSON is at/above
  the server threshold in **bytes** (default 1024), and only
  when the whole `compressed` frame's text is shorter than the
  inner text. Replay frames are compressed individually under
  the new session's negotiation. Error/pong frames are never
  batched or compressed, and a `compressed` frame never wraps
  another `compressed` frame. There is no gzip/brotli variant
  on the WebSocket — those exist only as HTTP content-encodings
  (bootstrap/edge).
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
  by the action are sent as their own frames **before** the ack
  (lower `seq`, earlier in any batch), so by the time a client's
  call resolves its replicas already reflect the action. Diffs
  from other sessions' actions or application `publish()` calls
  may still arrive on either side of an ack.
- `error` rejects a request. `id` is omitted for connection-level errors
  (for example a bad `hello`). Errors are never batched, compressed,
  buffered for resume, or assigned a `seq`; an error flushes any
  queued batch first so it cannot overtake queued data. An error
  for a disconnected session is dropped.

### Server frame fields

| Frame | Field | Presence | Notes |
|---|---|---|---|
| `welcome` | `sessionId`, `seq`, `resumed` | always | `seq` = highest data `seq` issued in the session so far |
| | `resumeToken` | extended hello only | present iff hello carried `capabilities`, `subscriptions`, or `resumeToken` |
| | `capabilities` | iff hello carried `capabilities` | negotiated table above |
| | `snapshots` | iff hello carried `subscriptions` | possibly `[]`; piggyback snapshots in hello order |
| | `diffs` | only when non-empty | `bootSeq` catchups for piggybacked subscriptions |
| | `subscriptionErrors` | only when non-empty | per-subscription piggyback failures |
| | `rev` | negotiated + snapshots/diffs present | highest `rev` among the welcome snapshots **and** diffs |
| | `edgeSnapshotUrl` | iff an edge publisher/template is configured | sent even to plain old hellos |
| `snapshot` | `id`, `query`, `args`, `data`, `seq` | always | `args` echoes the subscription args (`{}` default); `data` is the full value (`null` for `undefined`) |
| | `rev` | negotiated sessions only | |
| `diff` | `id`, `seq`, `patch` | always | `patch` is a `PatchOp[]`, possibly empty only for an already-current `bootSeq` catchup |
| | `rev` | negotiated sessions only | |
| `ack` | `id`, `result`, `seq` | always | `result` is the handler return value (`null` for `undefined`); a deduped retry gets a **new** `seq`/`rev` with the original result |
| | `rev` | negotiated sessions only | |
| `batch` | `seq`, `frames` | negotiated `batch` only | `frames` non-empty, snapshot/diff/ack only, `seq` order, `batch.seq` = last inner `seq`; a single queued frame is sent bare, never wrapped |
| `compressed` | `seq`, `encoding: "zlib"`, `data` | negotiated compression only | `data` is standard padded base64 of zlib (RFC 1950) bytes of the inner frame's JSON text; inner frame is welcome/batch/snapshot/diff/ack, never nested, never error/pong |
| `error` | `code`, `message` | always | `id` present iff tied to a request; messages are human-readable and not a stable API (except as noted) |
| `pong` | `t` | always | exact echo of `ping.t` |

`rev` is a server-wide counter incremented for **every** stamped
data frame (including frames for non-negotiated sessions, which
just don't see it) and for every bootstrap snapshot, in creation
order. It is comparable only within one server process lifetime.

### Connection state machine

```
            connect
               │
               ▼
        ┌─────────────┐  bad JSON / bad frame / frame-before-hello
        │ awaiting    │ ──► error(bad_request), stay in awaiting-hello
        │ hello       │  version mismatch ─► error(version) + close 4406
        └──────┬──────┘  auth failure ─────► error(unauthorized) + close 4401
               │         sessionId/resumeToken disagree
               │         ─► error(bad_request) + close 4400
               │ hello ok
               ▼
        ┌─────────────┐  subscribe/action/ping/unsubscribe, diffs pushed
        │ established │  duplicate hello ─► error(bad_request), stay
        └──────┬──────┘
               │ socket closes (either side, any code)
               ▼
        session retained for resume (default 10 min from disconnect;
        no expiry while connected), subscriptions + ring buffer kept
```

Close codes a client can observe:

| Code | Reason | Meaning |
|---|---|---|
| 4406 | `protocol version` | `hello.protocol !== 1` (after an `error` frame) |
| 4401 | `unauthorized` | `auth(token)` rejected (after an `error` frame) |
| 4400 | `bad hello` | `sessionId` and `resumeToken` identify different sessions |
| 4409 | `session resumed elsewhere` | this session was resumed on a newer socket; the old socket is closed |
| 1013 | `backpressure` | socket `bufferedAmount` exceeded the hard cap; session retained for resume |
| 1001 | `server closing` | server shutdown |
| 1000 | `client closing` / `client disconnect` | reference client `close()` / `disconnect()` |

The reference client treats a pre-welcome `unauthorized`/`version`
error as fatal (no reconnect); every other close — including
4409 and 1013 — reconnects with backoff (250 ms doubling to a
5 s cap, no jitter, unlimited attempts by default) and resumes.

### Error codes

| Code | Meaning | Produced when |
|---|---|---|
| `unauthorized` | No/invalid token for a server that requires auth. | `auth(token)` returns `null`/`undefined`/`false` or throws (hello, bootstrap 401); also a handler throwing `RestlessError("unauthorized", …)` |
| `forbidden` | Authenticated, but the handler's `authorize` said no. | `authorize` returns falsy, or throws a non-`RestlessError` (its message is carried); a thrown `RestlessError` keeps its own code |
| `not_found` | Unknown query/action name, or handler-reported missing entity. | subscribe/piggyback/bootstrap of an unregistered query, action of an unregistered name |
| `bad_request` | Malformed frame or invalid arguments. | unparseable/invalid frame, frame before hello, duplicate hello, disagreeing resume identifiers, too many piggybacked subscriptions, invalid patch application |
| `conflict` | Handler-reported state conflict (safe to surface to the user). | handler throws it; also a shared-store idempotency claim still in progress on another node past its deadline |
| `version` | Protocol version mismatch in `hello`. | `hello.protocol !== 1`; socket then closes 4406 |
| `internal` | Anything else; message is not guaranteed stable. | an action/live handler throws a non-`RestlessError` (its `message` is carried on the wire) |

A failing **live query during recomputation** (after subscribe)
produces no frame at all: the subscription keeps its last sent
state and the next publish/action retries. A failing live query
at subscribe/piggyback/bootstrap time is an `error` for that
subscription id (in `welcome.subscriptionErrors` / bootstrap
`errors` when piggybacked) and — for a re-subscribe reusing an
id — leaves any previous subscription with that id untouched,
because evaluation happens before replacement.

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
  An empty path addresses the document root. Every intermediate
  segment must already exist and be a container — ops never create
  intermediate objects/arrays. A numeric segment into an object is
  coerced to its string key; a string segment into an array is
  invalid.
- `set` creates or replaces the value at `path`. On an array,
  `index === length` appends; `index > length` is invalid. At the
  root (`path: []`) it replaces the whole document (this is how a
  type change, e.g. object → array, is expressed). `value` is
  required and may be any JSON value including `null`.
- `delete` removes an object key, or splices out an array element
  (later elements shift down). Deleting the root is invalid.
  The server's differ only emits `delete` for object keys; array
  removals come out as `splice` (or elementwise edits, below).
- `splice` edits the array at `path` in place: remove `deleteCount`
  elements starting at `index`, then insert `items` there.
  `index` must satisfy `0 <= index <= length`, `deleteCount >= 0`
  (a `deleteCount` past the end is clamped, as in JS
  `Array.prototype.splice`), and `items` must be an array
  (possibly empty). List appends, inserts, removals and reorders
  are expressed this way when that is smaller than replacing the
  array.
- A patch is applied in order, each op against the result of the
  previous one; application is pure (the input document is never
  mutated) and a structurally invalid op/path throws
  `bad_request` — a client whose replica cannot apply a diff has
  diverged and must re-subscribe for a fresh snapshot (the
  reference client does exactly this, without `bootSeq`). An
  empty patch means the recomputed value was identical; the
  server never sends an empty diff for a normal recomputation
  (no change = no frame), but an already-current `bootSeq`
  catchup is an empty-patch `diff`.
- How the reference differ generates ops (a stranger client only
  needs `applyPatch`, but this pins the shapes it will see):
  deep-equal values produce no ops; two objects emit `delete`s
  for removed keys (in old key order), then per new/changed key
  (in new key order) a `set` or a recursion; two arrays trim the
  common prefix/suffix, diff a same-length middle
  element-by-element (so one changed field in one row is one
  small `set`), and express any other middle as a single
  `splice`; anything else is one root-of-subtree `set`.

Live-query values must be JSON-serialisable. Functions, class instances,
`undefined`, cyclic structures and `BigInt` are out of contract.

## Semantics

### Subscriptions and recomputation

`subscribe` → the server evaluates the live function and replies with a
`snapshot` (stamped at send/flush time; on a batching session it
may ride the next batch). Re-subscribing an existing `id`
replaces query/args and snapshots afresh; `unsubscribe` is never
acknowledged and also drops that subscription's queued batch
entries. There is no per-session subscription-count limit for
plain `subscribe` frames (only piggyback/bootstrap are capped).
After every successful action, and whenever application code
calls `publish(query?, args?)`, the server recomputes affected
live queries (all, one query name, or one query+args variant),
diffs each against the value last sent to that session, and
sends a `diff` frame if anything changed. Recomputations of one
subscription are serialised so a slow live function cannot
deliver stale diffs out of order; a live function that throws
during recomputation keeps the last state and sends nothing.
Recomputation is deliberately simple — there is no incremental
view maintenance — so live functions should be cheap or cached
by the application.

### Ordering guarantees

- Per session, data frames are delivered in `seq` order, with
  three named exceptions: the `welcome` (whose `seq` is the
  session maximum) precedes replayed frames with lower `seq`s;
  a `bootSeq` catchup `diff` is sent immediately and can overtake
  snapshot/ack/diff frames still queued in a batch window (its
  `seq` is still lower than theirs will be); and `pong`/`error`
  carry no `seq` (errors flush the batch queue first, pongs do
  not).
- Diffs caused by an action precede its `ack` (above).
- Inside a `batch`, frames are in `seq` order; a coalesced
  subscription keeps the queue position of its first enqueue in
  the window, and its frame is built at flush time from
  last-sent to latest, so intermediate states never appear.
- A client must apply frames in delivery order, track
  `lastSeq = max(lastSeq, frame.seq)` (including batch/compressed
  wrappers and welcome snapshot/diff seqs), and accept a
  `snapshot` for an existing subscription at any time (bulk
  fallback, re-subscribe, resume re-snapshot). The reference
  client drops snapshot/diff/ack frames for unknown ids but
  still advances `lastSeq` past them.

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

   Wire details: the path is `<path>/bootstrap` (default
   `/restless/bootstrap`, overridable with `bootstrapPath`) and
   only that exact pathname matches. `OPTIONS` answers 204 with
   CORS headers and no auth; non-`POST` is 405. The body is
   capped at `maxBootstrapBodyBytes` (default 64 KiB, 413 above
   it), must be JSON with a `subscriptions` array (400
   otherwise), and `Authorization: Bearer …` takes precedence
   over a body `token`. Subscriptions are evaluated sequentially
   in request order, are **not** deduplicated by id (duplicate
   ids each get a snapshot), are capped at
   `maxSubscriptionsPerHello` (default 100; excess entries get a
   per-subscription `bad_request` error), ignore `bootSeq`, and
   create no session or subscription. A malformed entry (no
   string `id`/`query`) yields an `errors` entry **without** an
   `id`. Each snapshot gets its own freshly incremented `rev`;
   the response `rev` is their maximum, or 0 when there are
   none. Every response carries `Cache-Control: no-store`,
   `Vary: authorization, accept-encoding`, and CORS headers
   (`bootstrapCorsOrigin`, default `*`, `false` disables).
   Whole-request failures use the shape
   `{ "error": { "code": …, "message": … } }` (401
   `unauthorized`, 400/405/413 `bad_request`). A 200 response at
   or above `compressionThresholdBytes` is content-encoded when
   `Accept-Encoding` allows: `br` (quality 5) preferred over
   `gzip` (level 6) on ties, q-values and `*` honoured, only
   when actually smaller; if the client refuses `br`, `gzip`,
   and `identity`, the answer is 406 with the same error shape.
   (This HTTP `br`/`gzip` negotiation is separate from the
   WebSocket `compressed` frame, which is always zlib.) The
   reference client races bootstrap only on `connect()` when
   subscriptions already exist, sends the token both as Bearer
   header and in the body, times out after 10 s, and silently
   ignores any bootstrap failure.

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

The server keeps a per-session ring buffer of recently sent data
frames (default 1000 **frames**, not bytes; oldest evicted first).
Only logical `snapshot`/`diff`/`ack` frames are buffered — never
`welcome`, `batch`/`compressed` wrappers (their inner frames are
buffered individually), `error`, or `pong`. Frames produced while
the session is disconnected (publish during an outage, a batch
flushed on socket close, a coalesced backpressure diff) are
stamped and buffered the same way, so they replay on resume. On
reconnect the client sends `hello` with its previous `sessionId`
(and/or the `resumeToken` from its last welcome) and the highest
`seq` it applied as `lastSeq`. Auth runs again on every hello,
including resumes.

**Resume requires proof of ownership.** A `sessionId` is not a
secret (applications commonly show it to other users), so the
server resumes a session only when the hello carries that
session's `resumeToken` (compared in constant time) **and** the
newly authenticated user has the same identity as the session's
user (`user.id`, else `user.sub`, else the whole auth value).
Otherwise the hello gets a fresh session; the old session is not
touched — its socket stays open and nothing from its buffer is
sent. A plain (non-extended) hello never receives a
`resumeToken`, so plain clients cannot resume unless the server
opts in with `allowLegacyIdResume: true` (insecure: anyone who
learns a `sessionId` can take that session over).

Resume succeeds iff the session is found **and** `lastSeq` is a
number with `oldestBufferedSeq - 1 <= lastSeq <= sessionSeq`
(an empty buffer counts as `oldest = sessionSeq + 1`, so
`lastSeq === sessionSeq` resumes with nothing to replay).
Omitting `lastSeq`, a `lastSeq` ahead of the server, an unknown
or expired session, or a gap the buffer no longer covers all
produce a **fresh session**: new `sessionId`/`resumeToken`,
`seq` restarting from 0, no subscriptions except piggybacked
ones, `welcome.resumed: false`, and the client re-subscribes
for fresh snapshots. `sessionId` and `resumeToken` may be sent
together or alone; if both are sent and identify different
sessions the hello is rejected (`bad_request`, close 4400). A
`resumeToken` that matches nothing, or a `sessionId` sent without
its `resumeToken`, produces a fresh session (see above).

On a successful resume the wire order is: **`welcome` first**
(`resumed: true`, `welcome.seq` = the session's current highest
`seq`, piggyback snapshots/diffs/errors inside it as usual),
**then** the replay — every buffered frame with `seq > lastSeq`,
frame-by-frame in `seq` order (never batched; each frame may
individually be `compressed` if the new hello negotiated it),
except `snapshot`/`diff` frames for subscriptions that were just
re-snapshotted or diff-caught-up in the welcome, which are
withheld because their patch base no longer matches. Acks are
never withheld. Clients must therefore apply welcome snapshots
before replayed frames and tolerate replayed `seq`s that are
`<= welcome.seq`. (The reference client resolves `connect()`,
re-subscribes unknown subscriptions, and flushes its outbox on
welcome, i.e. before replay is applied — queued actions can
reach the server before the client has applied replayed diffs;
server-side idempotency and diff-before-ack ordering keep this
safe.) Subscriptions survive a resume, including ones **not**
listed in the piggyback — the client must `unsubscribe` any it
no longer wants. Piggybacked subscriptions that already exist
unchanged (same query+args, no `bootSeq`) get no snapshot;
new/changed/`bootSeq` ones are re-evaluated and snapshotted or
diff-caught-up. If the session is still attached to an older
open socket, that socket is closed with 4409.

Resume is a bandwidth optimisation, not a durability guarantee:
by default sessions live in server memory, expire 10 minutes
after disconnect (`sessionTtlMs`; no expiry while connected),
and do not survive a server restart. With shared stores
configured (multi-node), session records are persisted and a
session created on another node can resume by `sessionId`
(token-only resume does not consult the shared store); see
`docs/multi-node.md`. `sessionId`/`resumeToken` are bearer
credentials for the session: whoever presents them (with a
token that passes `auth`, when configured) takes the session
over. Note `authorize` is **not** re-run for surviving
subscriptions on resume or on recomputation — it runs at
subscribe/piggyback/bootstrap time only, so revoking access
does not stop diffs to an already-subscribed session.

### Idempotency

The server dedupes actions by `idempotencyKey` in a bounded cache. A
duplicate action frame returns the original `ack` (same result, new
`seq`/`rev`) without re-running the handler. This is what makes the
client's offline outbox safe: an action queued offline, flushed on
reconnect, and accidentally sent twice still runs once. The dedupe
scope is **`(userId, action name, idempotencyKey)`**, where
`userId` is `String(user.id ?? user.sub)` when the authenticated
user object carries one, and the `sessionId` otherwise — so
authenticated retries dedupe across sessions/reconnects, while
anonymous dedupe is per-session and a fresh session re-runs the
action. Args are **not** part of the scope: reusing a key for the
same action name with different args returns the first result,
which is the caller's bug (reusing it under a different action
name or user is a different scope). A duplicate that arrives
while the original is still in flight waits for and returns the
same outcome. **Failures are not cached**: if the handler throws,
the key is released and a retry may succeed (concurrent
duplicates waiting on the failed attempt fail with it).
`authorize` runs before the dedupe check, so a duplicate whose
authorization has since been revoked gets `forbidden`, not the
cached ack; an unknown action name is `not_found` before either.
After a (possibly deduped) action the server still runs the
publish/recompute pass before the ack, so a duplicate ack may be
preceded by diffs from other changes. The in-memory cache holds
1000 entries by default (`idempotencyCacheSize`), evicting
oldest-first (including, under pressure, in-flight entries), with
no TTL; a key replayed after eviction may run again. With a
shared idempotency store the claim/result is cross-node: settled
results are kept 1 hour (`idempotencyTtlMs`), a pending claim may
be taken over after 30 s (`idempotencyPendingTtlMs`), and a
duplicate that waits past twice that gets `conflict`. Treat
idempotency as protection against retries and reconnects, not as
an exactly-once ledger.

### Auth and authorization

`createRestlessServer({ auth })`: `auth(token)` returns a user context or
`null`. With no `auth` configured the token is ignored and
`ctx.user` is `null`; with one, a return of `null`/`undefined`/
`false` or a throw rejects the hello (`unauthorized`, close
4401) or bootstrap (401) — any other value, including `0` or
`""`, is the user. Handlers receive `ctx = { user, sessionId }`
(`sessionId` is `"bootstrap"` for bootstrap evaluation,
`"edge"` with `user: null` for public edge evaluation, `"debug"`
for the debug endpoint, `"programmatic"` for direct calls).
Each live query and action may define `authorize(ctx, args)`;
returning falsy rejects with `forbidden`, throwing a
`RestlessError` rejects with that error's code, and throwing
anything else rejects `forbidden` with its message.
Authentication answers "who are you"; authorization is
per-handler because only the handler knows what the arguments
mean. `authorize` runs at subscribe, piggyback, bootstrap, and
action time — not on resume and not on diff recomputation (see
Resume).

### Backpressure

The server checks each socket's `bufferedAmount` when delivering a
diff. Above `backpressureBytes` (default 1 MiB, strictly greater)
the diff is coalesced per subscription — latest state wins —
instead of queueing unboundedly; the coalesced diff (from the
last state actually sent to the latest) goes out when the socket
drains to/below the threshold or after `coalesceMaxMs` (default
1000 ms), whichever first, polled every 10 ms. Above
`hardBackpressureBytes` (default 16 MiB) the socket is closed
(1013, `backpressure`) and the session retained; the pending
diff is buffered into the resume ring at the next hello and
replayed. Only diff delivery is backpressure-checked:
snapshots, acks, errors, and pongs are sent regardless (batch
queueing still applies to snapshots/acks). A client that cannot
keep up therefore skips intermediate states but always converges
to the current one, and server memory per session stays bounded
by (subscriptions × document size), not by update rate. The
trade-off is real: a slow client may never observe some
intermediate values, so live queries must represent *state*, not
an event log. Events that must not be dropped belong in the
state itself (for example an append-only list inside the
document).

### Offline outbox (client)

The reference client's `call()` always appends
`{id, name, args, idempotencyKey}` to an outbox first (even when
connected) and removes it only when the matching `ack` or
`error` arrives. On every (re)connect, after welcome handling
and re-subscribing, the whole outbox is re-sent in FIFO order
with the **same frame ids and idempotency keys** — delivery is
at-least-once and server dedupe (above) makes it effectively
once. Pending call promises survive disconnects and settle on
the eventual ack/error; there is no call timeout. With a
`storage` adapter the outbox is persisted as a JSON array under
`storageKey` (default `"restless.outbox"`, removed when empty);
entries restored from storage after a restart are flushed the
same way, their acks silently clear them, and their errors
surface via `onError` since no promise is waiting. `close()`
rejects pending promises but leaves the persisted outbox intact
for the next client instance.

### Optimistic updates (client)

`client.call(name, args, { optimistic })` may apply a local mutation to a
named live replica immediately. The authoritative server state is
tracked separately underneath: incoming diffs update it silently
while an overlay is pending, and on ack **or** error the overlay
is dropped and the authoritative state is emitted (no
double-apply, no rollback flicker). Multiple overlays on one
subscription compose in call order. This is a latency cosmetic,
not a merge algorithm: concurrent edits resolve as "server
wins", other updates to that subscription are not emitted while
an optimistic action is in flight (including queued offline),
and the optimistic callback should be a pure function of the
current replica. An optimistic call against a subscription with
no server data yet applies no overlay.

### Limits and defaults

Server options that change the wire, with defaults. A stranger
client must not assume the defaults — negotiated values arrive
in `welcome.capabilities`; the rest are observable only through
behaviour (resume success, coalescing, closes).

| Option | Default | Wire effect |
|---|---|---|
| `path` | `/restless` | WebSocket upgrade pathname; bootstrap defaults to `<path>/bootstrap` |
| `resumeBufferSize` | 1000 frames | resume replay window |
| `sessionTtlMs` | 600000 | how long a disconnected session can resume |
| `idempotencyCacheSize` | 1000 entries | dedupe window (in-memory) |
| `maxSubscriptionsPerHello` | 100 | piggyback/bootstrap cap; excess get per-subscription errors |
| `batchWindowMs` / `maxBatchWindowMs` | 4 / 50 | coalescing window; negative server value disables batching |
| `maxBatchFrames` / `maxBatchBytes` | 100 / 256 KiB | early batch flush; the byte count is an estimate (queued JSON lengths), so flush points are approximate |
| `compressionThresholdBytes` | 1024 | `compressed`-frame and HTTP bootstrap/edge encoding threshold; `Infinity`/negative disables |
| `bulkSnapshotRatio` / `bulkSnapshotMinBytes` | 0.85 / 512 | diff→snapshot substitution (frame JSON lengths compared) |
| `backpressureBytes` / `hardBackpressureBytes` / `coalesceMaxMs` | 1 MiB / 16 MiB / 1000 | diff coalescing and 1013 close |
| `maxBootstrapBodyBytes` | 64 KiB | bootstrap 413 cap |
| `bootstrapCorsOrigin` | `*` | bootstrap CORS (`false` = none) |
| `edgeHistorySize` | 100 per variant | `bootSeq` diff-catchup window |

There is no limit on plain `subscribe` count, action rate,
frame size (beyond `ws` defaults), or id/name/key length in the
reference server.

## Companion packages

The core protocol above is `@geltraxgt/restless-protocol` + `@geltraxgt/restless-client` +
`@geltraxgt/restless-server`. The rest of the monorepo builds on the same ideas:

- **`@geltraxgt/restless-edge`** — public live queries published as signed,
  content-addressed snapshot/diff chunks (sha256 of canonical JSON, the
  Git idea) served over HTTP with `ETag`, `Cache-Control: public,
  max-age=…, stale-while-revalidate=…`, 304 handling, and HMAC-SHA256
  signatures (`.verify(chunk)`). For read-mostly public data that CDNs
  should cache. The served body is the envelope `{hash, chunk,
  signature}` where `chunk` is `{kind: "snapshot", query, args,
  data, version?, seq?}` or `{kind: "diff", query, args, base,
  patch, version?, seq?}` (`base` = hash of the snapshot chunk
  the patch applies to; canonical JSON = recursively sorted
  keys, no whitespace, non-JSON values rejected). `GET`/`HEAD`
  only (405 otherwise, any mount prefix before the base path is
  allowed); content negotiation offers `br`/`gzip`/`identity`
  with q-values, a per-encoding strong `ETag` (`"<hash>"`,
  `"<hash>-gzip"`, `"<hash>-br"`), `Vary: Accept-Encoding`, and
  406 when nothing offered is acceptable. Errors are the flat
  `{error: "<code>", message}` shape (`not_found` 404 with
  `no-store` so caches don't pin a miss, `bad_request` 400,
  `method_not_allowed` 405, `not_acceptable` 406).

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
  HTTP wire (base path default `/blobs`, any mount prefix allowed):
  `POST /blobs/uploads` (JSON `{size?, name?}`, 64 KiB cap) → 201
  upload status `{uploadId, name?, size?, offset, received,
  complete, hash?, ref?}` with `Location`; `PUT|PATCH
  /blobs/uploads/:id/chunks?offset=N` (raw body, default 64 MiB
  chunk cap) → 200 status, where `offset` is the next contiguous
  byte to send and out-of-order ranges are accepted;
  `GET /blobs/uploads/:id` → status; `POST
  /blobs/uploads/:id/complete` → `{ref, hash, size, deduped}`;
  `GET|HEAD /blobs/<hash>` (also `/blobs/sha256:<hash>`) → bytes
  with `ETag: "<hash>"`, `Cache-Control: public,
  max-age=31536000, immutable`, `Accept-Ranges: bytes`, 304 on
  `If-None-Match`, single-range `Range` → 206/`Content-Range`
  (malformed or multi-range headers are ignored with a full 200;
  unsatisfiable single ranges get 416). Errors are
  `{error: "<code>", message}` with codes `not_found` (404),
  `bad_request` (400), `conflict` (409), `too_large` (413),
  `method_not_allowed` (405, with `Allow`), `internal` (500) —
  note this flat shape differs from the bridge's nested one.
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
  action stubs via explicit mapping. HTTP wire: `GET
  /queries/:name?args=<json>` (without `args`, remaining query
  params become a string-valued args object) and `POST
  /actions/:name` (JSON body is the args; empty body = `{}`;
  `Idempotency-Key` header dedupes through the server) both
  answer `{data}`; `POST /webhooks/:name` answers `{ok: true,
  deduped, data}` (`x-idempotent-replay: true` on a deduped
  replay; a non-JSON body is delivered as `{raw: "<text>"}`);
  `GET /healthz` → `{ok: true}` with no auth; the OpenAPI JSON
  is at `GET /openapi.json` (alias `/docs.json`). API keys ride
  `x-api-key`, scopes are `query:<name>`/`action:<name>`/
  `webhook:<name>` with `*` wildcards, `x-session-id` sets the
  handler ctx session id, every response carries `x-request-id`
  (echoed or generated), rate limiting answers 429 with
  `Retry-After`, and bodies are capped at 1 MiB by default
  (413 `payload_too_large`).
- **`@geltraxgt/restless-cli`** — `restless init|dev|doctor|inspect|replay` plus
  `query|action|tail`, curl for a running server: one-shot live query /
  action and a subscribing tail with pretty diffs
  (`~ tasks[0].done = true`), over the wire protocol by default or
  HTTP against the bridge / dev debug endpoint. `--log` exports frames
  as JSONL (`{ts,dir,frame}`, hello tokens redacted) for
  `inspect`/`replay --token …`. The server's HTTP debug endpoint
  (`/__restless/debug`: index, query, action, frame-log export) is
  **off by default**, warns loudly when enabled, and is dev-only.
  Its wire: `GET /__restless/debug` → `{ok, debug, protocol,
  uptimeMs, sessions, live, actions, frameLogEntries, routes}`;
  `GET …/queries/:name?args=<json>` → `{data}`; `POST
  …/actions/:name` with `{args, idempotencyKey?}` or bare args
  (1 MiB cap) → `{data}`; `GET …/frames` → the frame log as
  JSONL (`application/x-ndjson`, one `{ts, dir, sessionId?,
  frame}` per line, `hello.token` and `resumeToken` redacted).
  Errors are `{error: {code, message, status}}` with the
  protocol code mapped to HTTP status; wrong methods get 405.
  When a debug token is configured it must arrive as
  `x-restless-debug-token` or `Authorization: Bearer …`
  (constant-time compared, 401 otherwise). The endpoint does
  **not** run `auth()` — handlers run with `ctx.user` = the
  configured debug user (default `null`) and `sessionId:
  "debug"`; `authorize` still runs. Enabling debug (or
  `frameLog`) records a bounded frame log (default 1000
  entries); compressed/batch frames are logged as their logical
  uncompressed form.

## Versioning

`hello.protocol` gates compatibility: it must be the number `1`
exactly — there is no version list/range negotiation. A server
that cannot speak the client's version answers `error` with
code `version` and closes 4406. Additive changes (new optional
fields, which both peers ignore when unknown) do not bump the
version; changing the meaning of an existing field does. New
frame *types* are not silently ignorable in both directions:
the reference server answers an unknown client frame type with
`bad_request`, while the reference client ignores unknown
server frame types — so a new server→client frame is additive,
a new client→server frame needs negotiation (capabilities) or
a version bump.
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
