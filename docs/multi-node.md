# Multi-node deployment (pluggable stores + Redis)

Restless is single-process by default: sessions, the idempotency
cache and `publish()` fan-out live in one Node process, and nothing
below changes that unless you opt in. To run several nodes behind a
load balancer, give every node the same three **stores**:

| Store | What it shares | Without it |
|---|---|---|
| `pubsub` | Publish notices: a mutation/`publish()` on one node makes every other node recompute its local subscriptions and push diffs to its own sockets | `publish()` only reaches clients on the node that received the change |
| `idempotency` | Action dedupe: a retry landing on another node returns the original result instead of re-running the handler | Dedupe is per-node; a cross-node retry can double-apply |
| `session` | Resumable sessions (seq, replay ring buffer, subscriptions): a client reconnecting to another node resumes instead of re-subscribing | Resume only works on the node that created the session (sticky sessions) |

Any subset may be supplied; omitted stores keep the in-memory
single-node behaviour. Interfaces live in
`packages/server/src/stores.ts` (`@geltraxgt/restless-server/stores`), with
in-memory implementations (`createMemoryStores()`) that are also
how you test a multi-node setup in one process.

## With Redis

`ioredis` is an **optional peer dependency** — it is loaded via
dynamic import only when you ask for Redis stores without supplying
a client, so single-node installs never pull it in.

```bash
npm install ioredis
```

```ts
import { createRestlessServer } from "@geltraxgt/restless-server";
import { createRedisStores } from "@geltraxgt/restless-server/redis";

const stores = await createRedisStores({ url: process.env.REDIS_URL });
const server = createRestlessServer({
  auth: (token) => verifyToken(token),
  stores,
  // nodeId: "web-3",                 // default: random UUID
  // pubsubChannel: "restless:publish",
  onStoreError: (err, op) => log.warn({ err, op }, "restless store"),
});
server.live("tasks", (args, ctx) => db.tasksFor(ctx.user));
server.action("create", (args, ctx) => db.create(ctx.user, args));
await server.listen(4731); // awaits the pub/sub subscription first
```

Bringing your own clients (pooling, TLS, Sentinel, tests) works
too — anything with the ioredis-shaped methods in
`RedisLikeClient`. Pub/sub needs a dedicated subscriber
connection; if `subscriberClient` is omitted, `client.duplicate()`
is used:

```ts
const stores = await createRedisStores({ client, subscriberClient, prefix: "myapp:" });
```

Key layout (prefix default `restless:`): `restless:session:<id>`
and `restless:idem:<scope>` as JSON with PX expiry, publish
notices on the `restless:publish` channel. Give each app /
environment its own `prefix` (and `pubsubChannel`) if they share
one Redis. The server never closes stores you pass in; call
`stores.close()` yourself at shutdown (it only closes connections
the factory created/duplicated).

> **UNVERIFIED live Redis.** The adapter is unit-tested against a
> mocked ioredis-shaped client (`packages/server/test/redis.test.ts`)
> and the multi-node behaviour is tested end-to-end with the
> in-memory stores (`packages/server/test/stores.test.ts`). No live
> Redis server was available in CI or the dev environment for this
> change, so the first real deployment is the live verification
> step — wire `onStoreError` to your logs and watch it.

## Semantics and limits, honestly

- **App state is not replicated.** Pub/sub carries only a small
  "recompute query X" notice. Handlers on every node must read and
  write a shared source of truth (your database); if each node has
  its own in-memory state, fan-out faithfully recomputes divergent
  state.
- **Fan-out is recompute, not diff shipping.** Each node recomputes
  its own subscriptions (per-user args, authorize, backpressure
  coalescing all stay local and correct). Cost per mutation is
  O(subscriptions for that query across all nodes) live-handler
  runs — the same recompute cost model as single-node, multiplied
  by nodes holding subscribers.
- **Idempotency claims are atomic** (`SET … NX PX` on Redis): one
  node wins, duplicates wait for and return its result, a failed
  handler releases the claim so a retry can succeed. Set
  `idempotencyPendingTtlMs` (default 30 s) above your longest
  handler runtime — if it lapses mid-run, another node may claim
  and re-run. Settled results live for `idempotencyTtlMs`
  (default 1 h). A duplicate that waits past the pending window
  gets a `conflict` error rather than running the handler.
  Claim/read store failures fail the action closed (no silent
  double-apply); failures recording a settled result, persisting a
  session, or broadcasting go to `onStoreError` and do not fail the
  request that already succeeded.
- **Session persistence is debounced** (bursts of diffs become one
  write; flushed on disconnect, `flushStores()` and `close()`).
  The stored record holds the replay buffer and each
  subscription's last-sent state, so it can be as large as your
  live documents × subscriptions — size Redis memory and
  `resumeBufferSize` accordingly. If the record lags a client's
  `lastSeq` (node crashed inside the debounce window), resume is
  refused and the client re-subscribes for fresh snapshots: the
  existing safe fallback, never a corrupt replay. `auth`'s return
  value is persisted with the session, so keep it JSON-shaped.
- **No session fencing.** If a client resumes the same session on
  two nodes at once, last writer wins; the protocol's existing
  "resumed elsewhere" socket close only applies within a node.
  Sticky sessions are still a fine choice — with stores shared
  they become an optimisation, not a correctness requirement.
- **Redis pub/sub is fire-and-forget.** A node that is down or
  unsubscribed during a mutation misses the notice; its clients
  converge on the next publish/action for that query, or on
  reconnect/resume. There is no replay log for notices.
- **Edge publisher seq and server `rev` are per-node clocks.**
  With shared stores, sessions persist their `resumeToken` too, so a
  hello carrying sessionId + resumeToken resumes across nodes. But
  edge auto-publish from several nodes is uncoordinated (each node
  has its own seq counter/history; last writer wins at the edge),
  and bootstrap `rev` reconciliation is only meaningful against the
  node that issued it. Run edge publishing from one node, or accept
  last-writer-wins.
- Ordering: notices carry no sequence; two mutations racing on
  different nodes can recompute in either order on a third node,
  but every recompute reads current shared state, so replicas
  converge to the latest state (intermediate diffs may coalesce).

## Testing your deployment

`createMemoryStores()` shared between two server objects in one
process exercises the same code paths (fan-out, cross-node
idempotency, cross-node resume) without Redis — see
`packages/server/test/stores.test.ts` for the pattern. For a real
two-process check: start two nodes against one Redis, subscribe a
client to each, mutate through one, and confirm the other's diff;
then kill the node a client is attached to and confirm resume (or
clean re-subscribe) on the survivor.
