# @geltraxgt/restless-edge

Public live queries as signed, content-addressed snapshot/diff chunks that
any CDN or browser cache can hold. Content addressing (address = hash of
content) is borrowed from Git; all code here is from scratch. Node stdlib
only, no runtime dependencies.

## Use

```ts
import { createServer } from 'node:http';
import { createEdge } from '@geltraxgt/restless-edge';

const edge = createEdge({ secret: process.env.EDGE_SECRET! });

// Publish a public query result. Identical query+args+data always
// republishes to the identical hash — there is no timestamp in the chunk.
const snap = edge.publish('tasks', { board: 7 }, { items: ['a', 'b'] });
snap.hash; // sha256 of the canonical JSON chunk
snap.url;  // "/edge/<hash>"

// Later, publish a diff against that snapshot instead of a full copy.
// Patch ops are structurally identical to @geltraxgt/restless-protocol's PatchOp.
const diff = edge.publishDiff({
  query: 'tasks',
  args: { board: 7 },
  base: snap.hash,
  patch: [{ op: 'splice', path: ['items'], index: 2, deleteCount: 0, items: ['c'] }],
});

// Serve chunks. ETag + Cache-Control (max-age, stale-while-revalidate)
// + 304 on If-None-Match are handled for you.
createServer(edge.handler()).listen(8080);

// A client (or another server) that fetched a chunk can check it really
// came from you and was not tampered with in a cache:
const body = await (await fetch(`http://localhost:8080${snap.url}`)).json();
edge.verify(body); // true; any change to chunk, hash or signature -> false
```

## API

- `createEdge({ secret, store?, maxAge?, staleWhileRevalidate?, basePath? })`
  - `secret` (string | Buffer, required): HMAC-SHA256 key. Never served.
  - `store`: synchronous `{ get(hash), set(hash, signed), has?(hash) }`;
    a `Map` works. Default in-memory `Map` — chunks do not survive a
    restart unless you supply a persistent store.
  - `maxAge` default 31536000, `staleWhileRevalidate` default 86400,
    `basePath` default `/edge`.
- `.publish(query, args, data, { version? }) -> { hash, url, etag, signature, chunk, signed }`
- `.publishDiff({ query, args, base, patch, version? })` (or positional
  `publishDiff(query, args, base, patch)`) -> same result shape. `base`
  must be a snapshot chunk hash.
- `.verify(signed)` / `.verify(chunk, signature) -> boolean` — constant-time
  comparison; recomputes both the content hash and the HMAC.
- `.get(hash)`, `.has(hash)`
- `.handler({ maxAge?, staleWhileRevalidate?, basePath? })` — node:http
  handler for `GET|HEAD <basePath>/:hash`. May be mounted under a prefix.
  Unknown hashes 404 with `Cache-Control: no-store` so caches never pin a
  miss; writes get 405.
- `canonicalJSON(value)`, `sha256Hex(input)` helpers are exported.

Publishing is synchronous; `await edge.publish(...)` also works.

## Honest limits

- Canonical JSON accepts only plain JSON values. `undefined`, functions,
  `Date`/class instances, non-finite numbers and cycles throw instead of
  being silently coerced — silent coercion would let distinct inputs
  collide on one address. Convert values before publishing.
- The signature proves origin and integrity, not freshness: an old chunk
  is still validly signed. Freshness comes from publishing a new chunk and
  pointing clients at its hash (e.g. via a live query or a short-lived
  manifest), plus the cache headers.
- No eviction/GC in the default in-memory store; it grows with every
  distinct chunk published. Supply your own store for persistence or
  bounded retention.
- Diff chunks reference their base by hash but this package does not apply
  patches — use `applyPatch` from `@geltraxgt/restless-protocol` on the client.
