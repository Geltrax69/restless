# Restless Protocol in your language

> **Restless Protocol by GeltraxGT.** Not affiliated with ReadMe's Restless (restless.ai).

Restless Protocol v1 is JSON frames over one WebSocket ([SPEC.md](../../SPEC.md)).
That is deliberate: any language with a WebSocket client and a JSON parser
can speak it today, SDK or no SDK. This directory shows how, per language,
with an honest line between **what exists today** and **what is roadmap**.

## Status, honestly

| Language | Today | Roadmap (not available yet) |
|---|---|---|
| [Node / TypeScript](node-typescript.md) | Real packages `@geltraxgt/restless-{protocol,client,server,edge,blob,bridge,cli}` in this repo. **Not on npm yet** — publish-ready, first publish is the owner's step ([RELEASING.md](../../RELEASING.md), issue #29). Vendor or git-depend until then. | npm install once published |
| [Python](python.md) | SDK: [GeltraxGT/restless-python](https://github.com/GeltraxGT/restless-python) (stdlib only, zero dependencies), E2E-proven vs reference server; install from git (`pip install git+https://github.com/GeltraxGT/restless-python`). Raw frames also documented. | `restless-client` on PyPI — **not published yet** |
| [Go](go.md) | SDK: [GeltraxGT/restless-go](https://github.com/GeltraxGT/restless-go) (coder/websocket), E2E-proven vs reference server; raw frames also documented. | `go get github.com/GeltraxGT/restless-go` |
| [Rust](rust.md) | Raw frames over `tokio-tungstenite` + `serde_json`. | `restless-client` crate on crates.io — proposed name, **not published** |
| [Java](java.md) | Raw frames over `java.net.http.WebSocket` (JDK 11+ stdlib) + Jackson for JSON. | `dev.geltraxgt:restless-client` on Maven Central — proposed coordinates, **not published** |
| [C / C++](c-cpp.md) | Raw frames over IXWebSocket + nlohmann/json (or libwebsockets in C). | CMake/vcpkg `restless` package — **not published** |

Do not add any roadmap coordinate to a build file expecting it to resolve.
When an SDK lands, its doc here gets rewritten and this table changes.

Two related pieces of work are landing in parallel and are **not on `main`
yet** as of this writing: a spec audit (PR #34) and language-agnostic
conformance vectors (PR #35, planned as `conformance/run.mjs` plus vectors
JSON). Where these docs mention conformance vectors, they describe how to
use them once merged; until then, the per-language test snippets here are
the runnable substitute.

## The wire in 60 seconds

Client → server (one JSON object per WebSocket text message):

```jsonc
{ "type": "hello", "protocol": 1, "token": "…", "capabilities": {} }
{ "type": "subscribe", "id": "s1", "query": "tasks", "args": {} }
{ "type": "unsubscribe", "id": "s1" }
{ "type": "action", "id": "a1", "name": "create",
  "args": { "title": "Ship it" }, "idempotencyKey": "9f1c…" }
{ "type": "ping", "t": 1734000000000 }
```

Server → client:

```jsonc
{ "type": "welcome", "sessionId": "…", "seq": 0, "resumed": false,
  "resumeToken": "…", "capabilities": { /* negotiated */ } }
{ "type": "snapshot", "id": "s1", "query": "tasks", "args": {}, "data": {…}, "seq": 1 }
{ "type": "diff", "id": "s1", "seq": 2, "patch": [ /* PatchOp[] */ ] }
{ "type": "ack", "id": "a1", "result": {…}, "seq": 3 }
{ "type": "error", "id": "a1", "code": "forbidden", "message": "…" }
{ "type": "pong", "t": 1734000000000 }
```

Rules that matter for a raw client:

- **`hello` must be the first frame.** `token` is optional and opaque;
  the server's `auth(token)` decides. Bad token → `error` frame with code
  `unauthorized`, then the socket closes.
- **Send `"capabilities": {}`** (as every raw snippet here does). That makes
  it an *extended* hello, so `welcome` carries a `resumeToken` — but it
  opts into nothing: no `batch` frames, no `compressed` frames, no
  bulk-snapshot substitution. The frame shapes above are then the whole
  protocol you must handle. Opt into capabilities only when you implement
  them (see SPEC.md, "Transport and framing").
- **Every server data frame carries `seq`**, monotonically increasing per
  session. Track the highest `seq` you have *applied* and present it as
  `lastSeq` on reconnect, with the previous `sessionId` (and
  `resumeToken`). If the server's replay buffer (default 1000 frames)
  still covers it, `welcome.resumed` is `true` and the missed frames
  replay **right after the welcome frame**, in `seq` order — subscriptions
  survive, no new snapshots. If `resumed` is `false`, re-subscribe and
  accept fresh snapshots. Do not advance `lastSeq` to `welcome.seq` on a
  resumed session before applying the replay: `welcome.seq` is not proof
  the replay landed.
- **A `diff` is a patch against the last value sent for that
  subscription.** Ops are `set` / `delete` / `splice` with a `path` array
  of object keys (strings) and array indices (numbers); empty path is the
  document root. Apply ops in order, atomically. A `snapshot` for an
  existing subscription may arrive at any time and replaces the replica
  wholesale.
- **Ordering between an `ack` and the diffs its action caused is by
  `seq` only** — in practice the diff often arrives *before* the ack. Do
  not assume the ack is last.
- **`idempotencyKey` is required on every action** and must be stable
  across retries of the same logical action. That is what makes an
  offline outbox safe: queue the whole action frame while disconnected,
  flush it unchanged on reconnect, and a duplicate send returns the
  original `ack` without re-running the handler. Reusing a key for a
  *different* action returns the first action's result — generate one key
  per logical action (UUID/random hex).
- **Subscription ids and action ids share one namespace** per connection;
  keep them unique among in-flight requests.
- Error codes: `unauthorized`, `forbidden`, `not_found`, `bad_request`,
  `conflict`, `version`, `internal` (SPEC.md has the table). `error`
  frames carry no `seq` and do not consume one.
- Run over `wss://` outside localhost; the token and `resumeToken` are
  bearer secrets.

## One end-to-end example, every language

The same task-board flow appears in each language doc. The server is the
one from [node-typescript.md](node-typescript.md) (live query `tasks`
returning `{ tasks, count, open }`, actions `create {title}` and
`toggle {id}`, token `demo`, listening on `ws://127.0.0.1:4731/restless`).
The repo demo (`npm run demo`, same port and token) speaks the same
`tasks`/`create`/`toggle` shapes, so the client snippets run against it
too.

The flow:

1. Connect, send `hello` with token `demo` and `capabilities: {}` →
   `welcome` with `sessionId`, `resumeToken`, `resumed: false`.
2. `subscribe` id `s1`, query `tasks`, args `{}` → `snapshot` with the
   board. That is your replica.
3. `action` `create {title: "Ship it"}` with a fresh idempotency key →
   a `diff` (a `splice` appending the task, plus `set` ops for
   `count`/`open`) and an `ack` with `{task}`. Apply the patch; the
   replica now has the new task. No refetch.
4. Disconnect. Queue `action` `toggle {id: "t2"}` in a local outbox
   (frame + idempotency key generated now, sent later).
5. Reconnect with `hello` carrying the old `sessionId`, `lastSeq`, and
   `resumeToken` → `welcome.resumed: true`, any missed frames replay,
   then flush the outbox unchanged → `diff` + `ack`, `t2.done` is `true`
   in the replica.

In TypeScript, with the real client (vendored today, npm pending):

```ts
import { RestlessClient } from '@geltraxgt/restless-client';

const client = new RestlessClient('ws://127.0.0.1:4731/restless', { token: 'demo' });
client.live('tasks', {}, (board) => render(board));   // snapshot, then diffs
await client.connect();
await client.call('create', { title: 'Ship it' });    // queues offline, deduped
```

In Python, with the SDK ([restless-python](https://github.com/GeltraxGT/restless-python),
stdlib only; executed example with real output in [python.md](python.md)):

```python
from restless_client import RestlessClient

client = RestlessClient("ws://127.0.0.1:4731/restless", token="demo")
client.live("tasks", {}, render)         # snapshot, then diffs; piggybacked
client.connect()                         # hello/auth -> welcome
client.call("create", {"title": "Ship it"}, timeout=5)
client.disconnect()
fut = client.call("toggle", {"id": "t2"}, wait=False)  # offline outbox
client.connect()                         # resume replay + flush, key unchanged
fut.result(timeout=5)
```

In Go, raw frames over gorilla/websocket (full client in [go.md](go.md)):

```go
c := newClient("ws://127.0.0.1:4731/restless", "demo")
c.connect()                                       // hello/auth -> welcome
c.subscribe("s1", "tasks", frame{})
c.pump()                                          // snapshot -> c.replicas["s1"]
id, _ := c.call("create", frame{"title": "Ship it"})
for c.results[id] == nil { c.pump() }             // diff + ack
c.disconnect()
queued, _ := c.call("toggle", frame{"id": "t2"})  // offline -> outbox
c.connect()                                       // resume + flush
for c.results[queued] == nil { c.pump() }
```

Rust, Java, and C++ follow the identical shape — `connect` (hello),
`subscribe`, a pump/read loop applying `snapshot`/`diff` to a replica,
`call` with an outbox, reconnect with `sessionId`/`lastSeq`/`resumeToken`.
See [rust.md](rust.md), [java.md](java.md), [c-cpp.md](c-cpp.md).

## Testing your client

Today, without an SDK:

1. **Patch unit tests** — `apply_patch` is pure and language-local; test
   `set`/`delete`/`splice`, root replacement, and array-index paths
   against hand-written cases. Each language doc has an example.
2. **Scripted E2E against a real server** — run the task-board server (or
   `npm run demo`) and drive the five-step flow above, asserting on the
   replica after each step, on `resumed: true`, and on idempotency
   (send the same action frame twice with one key; the board gains one
   task and both acks carry the same result).
3. **Conformance vectors (landing, PR #35)** — once merged,
   `conformance/` will hold vectors JSON plus a reference runner
   (`conformance/run.mjs`). Point your patch implementation and frame
   parser at the vectors: they are the cross-language contract for frame
   shapes and patch semantics, so a green run there is what "speaks
   Restless v1" means for a new client. The vector file format is defined
   by that PR; adapt your loader to it rather than assuming a schema from
   these docs.

## Snippet verification status

Stated plainly, per snippet, as of this writing:

- **Executed end-to-end against a live server** (the task-board server
  above, built from this repo): the TypeScript client snippet, the raw
  Node frames snippet, the Python standard-library client (including
  offline queue, resume replay, idempotency dedupe, and bad-token
  rejection), and the Go gorilla/websocket client (`go vet` clean).
- **Illustrative, not compiled or run** (no toolchain in the authoring
  environment): the Rust, Java, and C++ snippets. They are written
  against the documented APIs of tokio-tungstenite/serde_json,
  `java.net.http.WebSocket`/Jackson, and IXWebSocket/nlohmann-json
  respectively, and against the wire frames above — but treat them as
  starting points to compile-check in your own project, not as verified
  code. Each doc repeats this label where it applies.
- **Planned SDK blocks** in the Rust, Java, and C/C++ docs are syntax
  sketches for SDKs that do not exist yet. They are labelled as such
  and will not compile or resolve today. (The Go and Python SDKs are
  real: [restless-go](https://github.com/GeltraxGT/restless-go) and
  [restless-python](https://github.com/GeltraxGT/restless-python), each
  E2E-proven against the reference server; the Python example in
  [python.md](python.md) was executed with its real output pasted.)
