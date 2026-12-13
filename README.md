# Restless

**No REST, no cache, no polling.** Subscribe to state; the server pushes
diffs. One WebSocket, named live queries, named actions with idempotency
keys, offline outbox, resume-after-disconnect — and companion packages for
the edges REST was actually good at (CDN caching, file uploads, webhooks,
partner HTTP access).

![Restless demo: two clients, one board, diff frames in the inspector](docs/site/assets/demo.gif)

## Five-minute quickstart

```bash
git clone https://github.com/GeltraxGT/restless.git
cd restless
npm install
npm run build
npm run demo          # http://localhost:4731
```

Open the demo in two tabs (or use its two built-in panels). Add/toggle/
delete tasks in either panel and watch the other update via diff frames in
the inspector — no refetch, no polling. Then hit **Kill connection** on
one panel, keep editing in both, and **Heal** it: queued actions flush
with their original idempotency keys and missed frames replay.

Run the benchmark (Restless vs REST polling vs REST+WS full-payload):

```bash
npm run bench         # writes bench/results.json
npm test              # build + unit/integration/conformance tests
```

## The whole API, basically

Server:

```ts
import { createRestlessServer } from '@restless/server';

const restless = createRestlessServer({
  auth: (token) => verifyToken(token),          // -> user ctx | null
});

restless.live('tasks', (args, ctx) => loadTasks(ctx.user));
restless.action('create', ({ title }, ctx) => createTask(ctx.user, title));
restless.action('toggle', ({ id }, ctx) => toggleTask(ctx.user, id));

await restless.listen(4731);                    // or .attach(httpServer, '/restless')
```

Client:

```ts
import { RestlessClient } from '@restless/client';

const client = new RestlessClient('wss://example.com/restless', { token });
await client.connect();
client.live('tasks', {}, (tasks) => render(tasks));   // snapshot, then diffs
await client.call('create', { title: 'Ship it' });    // queues offline, deduped
```

That is the demo app (`apps/demo/server.ts` + page) with the names filled
in. React users get `useLive(client, query, args)` from `@restless/client`.

## Packages

| Package | What it is |
|---|---|
| `@restless/protocol` | Frames, `diff`/`applyPatch`, error codes, `PROTOCOL_VERSION` |
| `@restless/client` | Live replicas, offline outbox, reconnect+resume, optimistic calls, React hook |
| `@restless/server` | Sessions, subscriptions, action dispatch, idempotency, backpressure coalescing |
| `@restless/edge` | Public queries as signed content-addressed chunks for CDNs (ETag, SWR, HMAC) |
| `@restless/blob` | Chunked resumable uploads/downloads, sha256 refs, dedupe, Range |
| `@restless/bridge` | HTTP queries/actions with API keys+scopes+rate limit, webhook inbox, OpenAPI import |
| `@restless/cli` | `restless init / dev / doctor / inspect / replay` |

Protocol details: [SPEC.md](SPEC.md). Design and failure modes:
[docs/architecture.md](docs/architecture.md).

## Benchmark

Same 100-task board, 5 readers, 60 small mutations, then bulk rewrites,
idle time, and a reconnect — implemented three ways in `bench/`
(loopback, payload bytes only; headers excluded, which favours REST).
Full numbers in [bench/results.json](bench/results.json); regenerate with
`npm run bench`.

<!-- bench-table:start -->
| Transport | Bytes / mutation / reader | Median update latency | Bulk bytes / mutation | Idle bytes / s / reader | Reconnect recovery |
|---|---|---|---|---|---|
| Restless (diffs) | **145** | 5 ms | 10,874 | **0** | 290 ms (820 B replayed) |
| REST polling (500 ms) | 1,209 | 260 ms | **1,299** | 25,970 | ~1 ms (13 KB full refetch) |
| REST + WS full payload | 12,118 | **3 ms** | 13,009 | **0** | ~1 ms (13 KB full snapshot) |
<!-- bench-table:end -->

Honest losses and caveats:

- **Bulk changes:** when a mutation rewrites most of the document, a diff
  is the document plus patch overhead — full-payload broadcast wins on
  bytes. Diffs pay off when changes are small relative to state, which is
  most interactive apps, but not all.
- **Polling batches:** at 25 mutations/second, 500 ms polling amortises
  to fewer bytes per mutation than naive math suggests — it pays instead
  in latency (median 260 ms stale) and idle cost (26 KB/s/reader doing
  nothing). Poll slower and bytes drop further while staleness grows;
  that trade-off is the thing Restless removes, not a number it always
  beats.
- **Reconnect:** Restless recovery took 290 ms — reconnect backoff, not
  replay — vs ~1 ms for an immediate REST refetch/snapshot. The replay
  itself was 820 B vs ~13 KB refetched. If your clients flap constantly
  and documents are small, refetch is simpler and faster to recover;
  resume wins on bytes when missed diffs are smaller than a snapshot,
  and the server falls back to a snapshot when the buffer no longer
  covers the gap.
- **Latency vs full-payload:** diffing costs a few ms (5 vs 3 ms median
  on loopback). Irrelevant next to WAN RTT, real if you are chasing
  sub-5 ms local updates.
- **App-code lines are a wash** (71 Restless / 77 polling / 69 full-WS
  in `bench/`): the win is deleted invalidation/refetch logic in a real
  app, not line count in a benchmark harness.
- Loopback only: no TLS, WAN RTT, or compression. Compression would
  shrink full-payload numbers more than diff numbers. Treat this as a
  relative comparison of shapes, not a production capacity plan.

## Migrating from REST (summary)

Pick one polling screen. Its GET handler becomes a `live` query (same
code, returns instead of sends), its mutations become `action`s, and the
client deletes refetch/cache-invalidation code. Keep HTTP where it is
right: public cacheable reads → `@restless/edge`, partners/scripts →
`@restless/bridge`, webhooks → bridge inbox + `publish()`, uploads →
`@restless/blob`. Full guide with mapping table and pitfalls:
[docs/migrate-from-rest.md](docs/migrate-from-rest.md).

## Limits

- **Single process.** Sessions, subscriptions, replay buffers and the
  idempotency cache are in-memory. No cross-instance fan-out yet; sticky
  sessions only, and `publish()` reaches clients on that instance.
- **Recompute is O(document)** per affected subscription per action. No
  incremental view maintenance; keep live functions cheap or cached.
- **State, not events.** Slow clients coalesce diffs and may skip
  intermediate values. Must-not-drop events belong inside the state or in
  a real queue.
- **Server-authoritative.** No offline multi-writer merge — that is a
  CRDT's job. Optimistic updates are a latency cosmetic; server wins.
- **Idempotency is retry protection**, bounded-cache sized, not an
  exactly-once ledger across eviction or restarts.
- Live values must be JSON-serialisable; large binaries go through
  `@restless/blob` refs, not diffs.
- The demo's auth token (`demo`) and in-memory board are a demo.

## Roadmap

- Shared pub/sub so `publish()` fans out across instances; externalised
  session/idempotency storage.
- Per-subscription recompute scheduling and result sharing for identical
  query+args across sessions.
- Binary frame option and built-in compression negotiation.
- Presence/awareness primitives on top of live queries.
- More bridge importers and a hosted frame-log inspector.

## Credits

Ideas borrowed with thanks: content addressing from **Git**, resumable
chunked uploads from **tus**, and diff/replica thinking from **CRDT**
research. All code in this repo is written from scratch. MIT licensed —
see [LICENSE](LICENSE).
