# @geltraxgt/restless-server

Live queries + actions over one WebSocket. No REST, no polling:
clients subscribe to state, the server pushes diffs.

```ts
import { createRestlessServer } from "@geltraxgt/restless-server";

const server = createRestlessServer({
  auth: (token) => users[token] ?? null, // null = unauthorized
});
server.live("tasks", (args, ctx) => db.tasksFor(ctx.user));
server.action("createTask", (args, ctx) => db.create(ctx.user, args));
server.action("wipe", handler, { authorize: (ctx) => ctx.user.role === "admin" });

const { port, close } = await server.listen(8080); // ws://…/restless
// or: server.attach(existingHttpServer, "/restless");
// or: app.use(expressAdapter(server));  fastify.register(fastifyAdapter(server));
```

After every successful action (and on `server.publish(query?, args?)`)
live queries are recomputed and only the diff is sent; diffs go out
before the action's ack, so the actor's replica is current when its
call resolves.

Built in:

- **Cold start** — hello may piggyback subscriptions + a resume
  token; snapshots ride the first `welcome` frame. Optional HTTP
  bootstrap at `POST /restless/bootstrap` (served by `listen()`;
  with `attach()` route `server.handleBootstrap(req, res)` first)
  returns rev-stamped snapshots a client can render while the
  socket connects. Options: `bootstrapPath`, `bootstrapCorsOrigin`,
  `maxBootstrapBodyBytes`, `maxSubscriptionsPerHello`.
- **Bulk** — negotiated sessions coalesce diffs over
  `batchWindowMs` (default 4) into one `batch` frame, zlib-compress
  payloads at/above `compressionThresholdBytes` (default 1024), and
  replace near-document diffs (`bulkSnapshotRatio` default 0.85)
  with snapshots. Old clients get the original frame shapes.

- **Resume** — sessions survive disconnects (default 10 min). A hello
  with `sessionId`+`lastSeq` replays missed frames from a bounded
  ring buffer (default 1000, `resumeBufferSize`); if it no longer
  covers `lastSeq`, `resumed:false` and the client re-subscribes.
- **Idempotency** — action keys deduped in a bounded cache (default
  1000). Duplicates return the original result without re-running
  the handler; in-flight duplicates wait for the original. Scope is
  user-id + action + key (per-session when anonymous). Failures are
  not cached, so a retry may succeed.
- **Backpressure** — when a socket's `bufferedAmount` passes
  `backpressureBytes` (default 1 MiB), diffs coalesce: only the
  latest state per subscription is kept and one diff is sent on
  drain (or after `coalesceMaxMs`, default 1 s). Past
  `hardBackpressureBytes` (default 16 MiB) the socket is closed
  (1013) and the session retained for resume. No unbounded queues.
- **Programmatic access** (for bridges): `server.query(name, args, ctx)`,
  `server.runAction(name, args, ctx, idempotencyKey?)` (publishes
  diffs), `hasLive/hasAction/liveNames/actionNames`, and
  `registry()` (names + optional handler
  `description`/`inputSchema`/`outputSchema`, for bridge OpenAPI
  generation). Authorize is still enforced. Handler ctx is
  `{ user, sessionId }`.
- **Dev debug endpoint (off by default)** — `debug: true | { token?, user?, path? }`
  mounts `/__restless/debug` in `listen()` (with `attach()`, mount
  `server.debugHandler()` yourself): index of live/actions, HTTP
  query/action, and frame-log export (`GET …/frames`, JSONL).
  Enabling it logs a loud warning; never enable it in production.
  Frame recording (bounded ring, hello tokens redacted) is on with
  `debug`, or alone via `frameLog: true | capacity`;
  `frameLog()` / `exportFrameLog()` / `clearFrameLog()` read it.
  Pairs with `restless query|action|tail|inspect|replay`.

Multi-node (opt-in): pass shared `stores` — session, idempotency
and pubsub interfaces in `@geltraxgt/restless-server/stores`, in-memory
implementations via `createMemoryStores()`, Redis via
`createRedisStores()` in `@geltraxgt/restless-server/redis` (ioredis is an
optional peer, dynamically imported). Publish fan-out, cross-node
action dedupe and cross-node session resume then work behind a
load balancer; see `docs/multi-node.md`. Without stores, behaviour
is the single-process original, unchanged.

Limits, honestly: every action recomputes every subscription
(fine for small state, not a query planner); live handlers that
throw keep their last state until the next publish; app state is
not replicated between nodes (handlers must share a database);
the Redis adapter is unit-tested against a mocked client —
UNVERIFIED against a live Redis.
