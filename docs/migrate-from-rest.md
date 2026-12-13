# Migrating from REST to Restless

You do not have to rewrite your app, and you should not migrate everything
at once. Restless replaces the parts of REST that hurt — polling, cache
invalidation, "refetch after mutation" — while the bridge package keeps an
HTTP door open for everything that still needs one.

## The mapping

| REST habit | Restless equivalent |
|---|---|
| `GET /boards/:id` (+ poll / refetch) | `live('board', ({id}, ctx) => …)` + `client.live('board', {id}, cb)` |
| `POST /boards/:id/tasks` | `action('createTask', …)` + `client.call('createTask', {…})` |
| `PATCH /tasks/:id` | `action('updateTask', …)` — partial fields in `args` |
| `DELETE /tasks/:id` | `action('deleteTask', …)` |
| Query params (`?filter=open&page=2`) | Live-query `args`; changing args = new subscription |
| `ETag` / `Cache-Control` / CDN | `@geltraxgt/restless-edge` for public, read-mostly queries |
| Multipart upload + retry-from-zero | `@geltraxgt/restless-blob` chunked resumable uploads |
| Webhooks from third parties | `@geltraxgt/restless-bridge` webhook inbox → mutate + `publish()` |
| API keys for partners/scripts | `@geltraxgt/restless-bridge` `GET /queries/:name`, `POST /actions/:name` |
| `401` / `403` | `error` frames: `unauthorized` / `forbidden` |
| `Idempotency-Key` header (if you had one) | Built in: every action carries `idempotencyKey` |
| Optimistic UI + rollback code | `client.call(…, { optimistic })` |
| WebSocket "something changed, refetch" pings | Gone — the diff *is* the update |

## Step by step

### 1. Pick one screen, not the whole API

Choose a view that polls today, or refetches after every mutation, or has
a hand-rolled WebSocket invalidation channel. That screen's read becomes a
live query; its writes become actions. Everything else stays REST.

### 2. Turn the GET handler into a live query

Your existing handler already computes the response JSON. That function
*is* the live query — the difference is the server re-runs it after
relevant actions and diffs the result instead of waiting to be asked.

```ts
// before: app.get('/boards/:id', async (req, res) => { … res.json(board) })
restless.live('board', async ({ id }, ctx) => {
  return loadBoard(id, ctx.user);   // same code, returns instead of sends
}, { authorize: (ctx, { id }) => canSeeBoard(ctx.user, id) });
```

Return the whole view model the screen needs. Diffs make big documents
cheap to *update*; the initial snapshot is the same size as your old GET
response, paid once per subscription instead of once per poll.

### 3. Turn mutations into actions

```ts
restless.action('createTask', async ({ boardId, title }, ctx) => {
  const task = await db.tasks.create({ boardId, title, by: ctx.user.id });
  return { task };               // ack result; subscribers get a diff
});
```

Delete the client's refetch-after-mutation code. Delete the cache
invalidation keys. The diff arrives on its own, for the actor and for
every other viewer of that board.

### 4. Swap the client data layer

```ts
const client = new RestlessClient('wss://example.com/restless', { token });
await client.connect();
const sub = client.live('board', { id }, (board) => render(board));
await client.call('createTask', { boardId: id, title });
```

In React, `useLive(client, 'board', { id })` from `@geltraxgt/restless-client`
wraps the same subscription. Loading state = "no snapshot yet"; error
state = the `error` frame's code/message. There is no stale-while-
revalidate dance because there is no cache to be stale.

### 5. Keep HTTP where HTTP is right

- **Public/marketing data, SEO, CDN caching** → publish the query through
  `@geltraxgt/restless-edge` and let caches hold signed, content-addressed chunks.
- **Partners, scripts, cron, curl** → `@geltraxgt/restless-bridge` exposes the same
  queries/actions over HTTP with API keys, scopes and rate limits.
- **Incoming webhooks** (payments, GitHub, …) → bridge webhook inbox;
  the handler mutates state and calls `publish()`, so live clients update
  without polling your webhook table.
- **File uploads/downloads** → `@geltraxgt/restless-blob`; store the returned
  `blob:sha256:…` ref in your documents like any other field.
- **An upstream REST API you consume** → `importOpenAPI` in the bridge
  turns mapped endpoints into actions, so your client still speaks one
  protocol.

## Things that change shape

- **Pagination.** Infinite scroll becomes subscription args
  (`{ cursor, limit }`) and a new subscription when the window moves, or
  one live query returning the full list if it is genuinely small. Do not
  live-subscribe an unbounded table and hope; diffs are small but
  snapshots are not.
- **Auth.** The token moves from an `Authorization` header per request to
  the `hello` frame per connection. Token expiry now means "reconnect
  with a fresh token" — handle the `unauthorized` error by refreshing and
  reconnecting; subscriptions and the outbox survive in the client.
- **Errors.** HTTP status codes become the seven protocol codes
  (`unauthorized|forbidden|not_found|bad_request|conflict|internal|
  version`). Map your domain errors onto them in the handler; keep
  messages user-safe.
- **Rate limiting.** Per-request middleware becomes per-action checks in
  handlers (and the bridge's token bucket for HTTP callers). A live
  subscription is long-lived, so also cap subscriptions per session.
- **Testing.** Handler unit tests stay handler unit tests. Integration
  tests connect a real `RestlessClient` to a real server on an ephemeral
  port — no HTTP mocking layer needed. `restless inspect`/`replay` help
  debug recorded frame logs.
- **Observability.** Log actions (name, user, idempotency key, duration)
  and subscription counts, not requests. A frame log (JSONL) replaces the
  access log for debugging sync issues.

## What not to migrate

- One-shot, cacheable, public GETs with no live audience — plain HTTP (or
  the edge package) is simpler and CDNs already solved it.
- Request/response RPC with no shared state — an action works, but if
  nothing subscribes to the result, you have built RPC over WebSocket for
  no benefit. Keep the endpoint, or use the bridge.
- Event streams where every intermediate event must be delivered exactly
  once (payments, audit). Live queries are *state*: slow clients coalesce
  and may skip intermediate values. Model must-not-drop events as data
  inside the state, or keep a real queue.
- Multi-writer offline merging (two users editing the same document
  offline and merging). Restless is server-authoritative; that problem
  wants a CRDT, and pretending otherwise will hurt.

## A sane order

1. One polling screen → live query + actions. Measure bytes and staleness
   before/after (`npm run bench` is the template).
2. Its mutations → actions; delete refetch/invalidation code.
3. Webhooks touching that screen → bridge inbox + `publish()`.
4. Uploads on that screen → blob refs.
5. Public read paths → edge. Partner access → bridge HTTP.
6. Repeat per screen. REST endpoints retire when their last client does.
