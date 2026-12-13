# Restless — binding build contract

Real usable software, not a simulation. Monorepo, npm workspaces, TypeScript,
Node >= 20, ESM, `node:test`. Minimal deps: `ws`, `typescript`, `@types/*`.
React is an optional peer for the hook; core client must not require it.
Borrowed ideas credited (Git content-addressing, tus resumable uploads,
CRDT diffs); all code from scratch. MIT. No credentials anywhere.

## Protocol (packages/protocol)

JSON frames over WebSocket, protocol version 1. Every server data frame
carries a monotonically increasing per-session `seq`.

Client -> server:
- `{type:"hello", protocol:1, token?, sessionId?, lastSeq?}`
- `{type:"subscribe", id, query, args}`
- `{type:"unsubscribe", id}`
- `{type:"action", id, name, args, idempotencyKey}`
- `{type:"ping", t}`

Server -> client:
- `{type:"welcome", sessionId, seq, resumed:boolean}`
- `{type:"snapshot", id, query, args, data, seq}`
- `{type:"diff", id, seq, patch: PatchOp[]}`
- `{type:"ack", id, result, seq}`
- `{type:"error", id?, code, message}` codes: `unauthorized|forbidden|not_found|bad_request|conflict|internal|version`
- `{type:"pong", t}`

PatchOp (own JSON-patch-like diff, in protocol pkg, exported + tested):
- `{op:"set", path:(string|number)[], value}`
- `{op:"delete", path}`
- `{op:"splice", path, index, deleteCount, items}`
Exports: `diff(a,b):PatchOp[]`, `applyPatch(doc,patch):doc` (pure, no mutation
of input), frame types, `PROTOCOL_VERSION=1`, `RestlessError`.

Semantics:
- Subscribe -> snapshot at current seq. Any state change affecting a
  subscription -> diff with next seq. Server recomputes live queries after
  actions and on `publish()`.
- Resume: hello with sessionId+lastSeq -> server replays buffered frames
  with seq > lastSeq (ring buffer, default 1000), `resumed:true`; if buffer
  no longer covers lastSeq -> `resumed:false`, client re-subscribes and gets
  fresh snapshots.
- Idempotency: action idempotencyKey deduped server-side (bounded cache);
  duplicate returns original ack without re-running handler.
- Auth: `auth(token) -> ctx | null`; per-handler `authorize(ctx,args)`.
- Backpressure basics: server checks `bufferedAmount`, coalesces diffs for
  slow sockets (latest state wins), never unbounded queue. Document honestly.

## packages/client (@geltraxgt/restless-client)

`new RestlessClient(url, {token?, WebSocketImpl?, storage?, reconnect?})`
- `.connect()`, `.close()`, `.live(query,args,cb) -> {unsubscribe,get()}`,
  `.call(name,args,{optimistic?}) -> Promise<result>`, `.doIt` alias.
- Local replica per subscription; applies snapshot+diffs via protocol pkg.
- Offline outbox: actions while disconnected queue (memory + optional
  localStorage-compatible storage adapter), flush on reconnect with same
  idempotency keys. Pending call promises resolve on ack.
- Auto-reconnect with backoff; resume with sessionId+lastSeq.
- Optimistic: optional callback mutating a named live replica; rolled back
  on error ack / replaced by server diff. Keep simple, document limits.
- `src/react.ts`: `useLive(client,query,args)` hook (react optional peer,
  loose typing so build needs no react types... if needed add @types/react
  devDep only in client pkg).

## packages/server (@geltraxgt/restless-server)

`createRestlessServer({auth?})` -> `.live(name,fn,opts?)`,
`.action(name,fn,opts?)`, `.publish(query?)`, `.attach(httpServer,path?)`,
`.listen(port) -> {port, close()}`, `.close()`.
Handler ctx: `{user, sessionId}`. Live fn returns JSON-serialisable state.
After each successful action, recompute affected subscriptions, send diffs.
Also export `expressAdapter`/`fastifyAdapter` thin wrappers + test with
plain `node:http` at minimum (no express/fastify deps).

## packages/edge (@geltraxgt/restless-edge)

Public live query -> signed content-addressed snapshot+diff chunks.
- `createEdge({secret, store?})`: `.publish(query,args,data) -> {hash,url}`,
  `.publishDiff(...)`, `.handler()` node:http handler serving
  `/edge/:hash` with `ETag`, `Cache-Control: public, max-age=..., stale-while-revalidate=...`,
  304 on If-None-Match. HMAC-SHA256 signature over chunk, `.verify(chunk)`.
  Content addressing = sha256 of canonical JSON (credit Git idea).

## packages/blob (@geltraxgt/restless-blob)

Chunked resumable upload/download, sha256 content addressing, dedupe.
- `createBlobStore({dir})`: `.createUpload({size?,name?}) -> uploadId`,
  `.writeChunk(uploadId,offset,Buffer)`, `.uploadStatus(uploadId)`,
  `.completeUpload(uploadId) -> {ref:"blob:sha256:...",hash,size,deduped}`,
  `.get(hash) -> Buffer`, `.exists(hash)`, `.handler()` http:
  POST /blobs/uploads, PUT /blobs/uploads/:id/chunks?offset=,
  POST /blobs/uploads/:id/complete, GET /blobs/:hash (Range support).
  Credit tus idea. Resume = status tells client next offset.

## packages/bridge (@geltraxgt/restless-bridge)

- `createBridge(restlessServer, {apiKeys:{key:{scopes:[]}}, rateLimit?})`
  `.handler()` http: `GET /queries/:name?args=<json>`,
  `POST /actions/:name` (JSON body args), header `x-api-key`, scope check
  (`query:<name>`/`action:<name>`/`*`), simple token-bucket rate limit 429.
- Webhook inbox: `POST /webhooks/:name` with `Idempotency-Key` header,
  deduped, invokes registered `onWebhook(name, handler)`; handler may
  mutate state then server.publish() -> diffs to live clients.
- `importOpenAPI(spec, mapping)` minimal: paths -> action stubs that call
  the upstream via fetch; mapping config explicit; honest scope in README.
  Test with a local upstream http server, no external network.

## packages/cli (@geltraxgt/restless-cli)

Bin `restless` (shebang, exec bit): `init [dir]` scaffolds example app,
`dev` runs demo/example server if present else prints guidance + starts a
built-in echo live server, `doctor` checks node version/port/deps,
`inspect <logfile>` pretty-prints JSONL frames, `replay <logfile> <ws-url>`
re-sends client frames. All must actually run; test init/doctor/inspect.

## apps/demo + bench + docs (slice D)

- Demo: task board server (live "tasks", actions create/toggle/delete,
  auth token demo), web UI served by same server: two-panel simulated
  clients OR instructions for two tabs, offline queue visible, kill/heal
  connection button, inspector panel listing frames/diffs. Screenshots+GIF
  via headless Chromium (playwright-core ~/workspace/brush-work/node_modules,
  ~/.cache/ms-playwright/chromium-1248/chrome-linux64/chrome,
  --enable-unsafe-swiftshader --no-sandbox, unique port; ffmpeg GIF).
- bench/bench.mjs: real benchmark vs (1) REST polling, (2) REST+WS
  full-payload JSON baseline implemented in bench/. Metrics: bytes,
  update latency, stale time, reconnect recovery, app-code lines.
  Writes bench/results.json. Publish losses honestly in README.
- SPEC.md full protocol, README 5-min quickstart (real commands),
  docs/migrate-from-rest.md, docs/architecture.md, docs/site Pages page
  (static explanation + screenshots; live demo needs server, say so).

## Tests / CI

Unit + integration (real WS client<->server), conformance (frame shapes,
resume, idempotency), chaos (disconnect mid-action, duplicate action,
resume replay, slow client coalescing if feasible), edge/blob/bridge tests.
CI node 20+22: npm install, build, test. PRs merge only on green CI.

## Workflow

Slice A core (protocol+client+server), B edge+blob, C bridge+cli,
D demo+bench+docs. Separate clones ~/workspace/restless-a/-b/-c/-d,
branches slice-a-core etc. Push via
~/workspace/ci-healer-tools/api_push.py <clone> <branch> restless.
Author GeltraxGT <88043201+GeltraxGT@users.noreply.github.com>.
Integration: fresh clone install/build/test, demo smoke, bench reproduces,
Pages 200, exec bits.
