/**
 * @restless/edge — public live queries as signed, content-addressed chunks.
 *
 * A snapshot (or diff against an earlier snapshot) of a public query is
 * serialised as canonical JSON, addressed by its sha256 (the content-
 * addressing idea is borrowed from Git; this code is from scratch), and
 * signed with HMAC-SHA256. Because the address is derived from the content,
 * chunks are immutable and safe to cache aggressively on a CDN / at the
 * edge: the handler serves strong ETags, `Cache-Control` with
 * stale-while-revalidate, and 304s on If-None-Match.
 *
 * Publishing is synchronous and store-backed (in-memory by default), so
 * `edge.publish(...)` returns its result directly; `await` on it also works.
 *
 * Fix 4 (auto-publish + snapshot boot): snapshot chunks may carry a
 * publisher `seq`. The edge tracks the latest snapshot per query+args
 * and serves it at `<basePath>/latest/<query>?args=<json>` — a mutable
 * pointer with revalidation cache headers (ETag + max-age=0 + SWR),
 * while the content-addressed chunk URL it points at stays immutable
 * and aggressively cacheable. `createEdgeAutoPublisher` adapts an edge
 * to the hook `@restless/server` calls on every public-query change,
 * and advertises the snapshot URL template for the welcome frame.
 */
import { createHash, createHmac, timingSafeEqual } from 'node:crypto';
import type { IncomingMessage, ServerResponse } from 'node:http';

/**
 * Patch operations carried by diff chunks. Structurally identical to the
 * `PatchOp` type in @restless/protocol, so patches produced there can be
 * published here without conversion. Declared locally so this package has
 * no runtime dependency on the protocol package.
 */
export type PatchOp =
  | { op: 'set'; path: (string | number)[]; value: unknown }
  | { op: 'delete'; path: (string | number)[] }
  | {
      op: 'splice';
      path: (string | number)[];
      index: number;
      deleteCount: number;
      items: unknown[];
    };

export interface SnapshotChunk {
  kind: 'snapshot';
  query: string;
  args: unknown;
  data: unknown;
  /** Optional caller-supplied version, part of the hashed content. */
  version?: string | number;
  /**
   * Optional publisher sequence (fix 4): monotonically increasing per
   * publisher across public-query changes. Part of the hashed content.
   * A client that booted from this snapshot sends it back as
   * `subscribe.bootSeq` so the server can diff-catch-up instead of
   * resending a full snapshot.
   */
  seq?: number;
}

export interface DiffChunk {
  kind: 'diff';
  query: string;
  args: unknown;
  /** Hash of the snapshot chunk this diff applies to. */
  base: string;
  patch: PatchOp[];
  version?: string | number;
  /** Publisher sequence this diff brings the base snapshot to. */
  seq?: number;
}

export type EdgeChunk = SnapshotChunk | DiffChunk;

/** A chunk plus its content address and HMAC signature. This is what the
 * HTTP handler serves and what {@link Edge.verify} checks. */
export interface SignedChunk {
  hash: string;
  chunk: EdgeChunk;
  signature: string;
}

export interface PublishResult {
  hash: string;
  /** Path the handler serves this chunk at, e.g. `/edge/<hash>`. */
  url: string;
  /** Strong ETag value, e.g. `"<hash>"` (quotes included). */
  etag: string;
  signature: string;
  chunk: EdgeChunk;
  signed: SignedChunk;
}

/** Synchronous chunk store. A plain `Map<string, SignedChunk>` satisfies
 * this interface. */
export interface EdgeStore {
  get(hash: string): SignedChunk | undefined;
  set(hash: string, signed: SignedChunk): void;
  has?(hash: string): boolean;
}

export interface EdgeOptions {
  /** HMAC secret. Required, non-empty. Never served to clients. */
  secret: string | Buffer;
  store?: EdgeStore;
  /** Cache-Control max-age in seconds. Default 31536000 (1 year; chunks
   * are immutable because they are content-addressed). */
  maxAge?: number;
  /** Cache-Control stale-while-revalidate in seconds. Default 86400. */
  staleWhileRevalidate?: number;
  /** URL prefix chunks are served under. Default `/edge`. */
  basePath?: string;
  /** Cache-Control max-age for the mutable latest pointer. Default 0
   * (always revalidate; ETag makes that a cheap 304). */
  latestMaxAge?: number;
  /** stale-while-revalidate for the latest pointer. Default 30. */
  latestStaleWhileRevalidate?: number;
}

export interface EdgeHandlerOptions {
  maxAge?: number;
  staleWhileRevalidate?: number;
  basePath?: string;
  latestMaxAge?: number;
  latestStaleWhileRevalidate?: number;
}

export interface PublishDiffInput {
  query: string;
  args: unknown;
  /** Hash of the snapshot chunk this diff applies to. */
  base: string;
  patch: PatchOp[];
  version?: string | number;
  /** Publisher sequence this diff brings the base snapshot to. */
  seq?: number;
}

const HASH_RE = /^[a-f0-9]{64}$/;

/**
 * Canonical JSON: object keys sorted recursively, no whitespace. Two
 * values that are deep-equal as JSON produce the identical string,
 * regardless of key insertion order — that is what makes the sha256 of
 * this string a stable content address.
 *
 * Only JSON values are accepted. `undefined`, functions, symbols, bigints,
 * non-finite numbers, class instances (including Date) and circular
 * structures throw a TypeError instead of being silently dropped or
 * coerced the way JSON.stringify would, because silent coercion would let
 * distinct inputs collide on one address.
 */
export function canonicalJSON(value: unknown): string {
  return encode(value, new Set());
}

function encode(value: unknown, seen: Set<object>): string {
  if (value === null) return 'null';
  switch (typeof value) {
    case 'string':
      return JSON.stringify(value);
    case 'boolean':
      return value ? 'true' : 'false';
    case 'number':
      if (!Number.isFinite(value)) {
        throw new TypeError(`canonicalJSON: non-finite number ${value} is not JSON`);
      }
      return JSON.stringify(value);
    case 'object': {
      if (seen.has(value)) {
        throw new TypeError('canonicalJSON: circular structure is not JSON');
      }
      seen.add(value);
      try {
        if (Array.isArray(value)) {
          return `[${value.map((item) => encode(item, seen)).join(',')}]`;
        }
        const proto = Object.getPrototypeOf(value);
        if (proto !== Object.prototype && proto !== null) {
          throw new TypeError(
            'canonicalJSON: only plain objects are JSON; convert class instances first',
          );
        }
        const keys = Object.keys(value as Record<string, unknown>).sort();
        const parts = keys.map(
          (key) =>
            `${JSON.stringify(key)}:${encode((value as Record<string, unknown>)[key], seen)}`,
        );
        return `{${parts.join(',')}}`;
      } finally {
        seen.delete(value);
      }
    }
    default:
      throw new TypeError(`canonicalJSON: ${typeof value} is not JSON`);
  }
}

/** sha256 hex digest of a string (UTF-8) or Buffer. */
export function sha256Hex(input: string | Buffer): string {
  return createHash('sha256').update(input).digest('hex');
}

function normaliseBasePath(basePath: string): string {
  const trimmed = basePath.replace(/\/+$/, '');
  if (!trimmed.startsWith('/')) {
    throw new TypeError(`basePath must start with "/", got ${JSON.stringify(basePath)}`);
  }
  return trimmed;
}

function etagMatches(ifNoneMatch: string, etag: string): boolean {
  // If-None-Match is a comma-separated list of entity tags, or "*".
  // Comparison for GET/HEAD is weak, so a W/ prefix still matches.
  return ifNoneMatch.split(',').some((candidate) => {
    const tag = candidate.trim().replace(/^W\//, '');
    return tag === '*' || tag === etag;
  });
}

export interface Edge {
  publish(
    query: string,
    args: unknown,
    data: unknown,
    opts?: { version?: string | number; seq?: number },
  ): PublishResult;
  publishDiff(input: PublishDiffInput): PublishResult;
  publishDiff(
    query: string,
    args: unknown,
    base: string,
    patch: PatchOp[],
    opts?: { version?: string | number; seq?: number },
  ): PublishResult;
  /** Check a served envelope: hash must match the chunk content and the
   * HMAC signature must match this edge's secret. Any tampering with the
   * chunk, hash or signature returns false. */
  verify(signed: SignedChunk): boolean;
  verify(chunk: EdgeChunk, signature: string): boolean;
  get(hash: string): SignedChunk | undefined;
  has(hash: string): boolean;
  /** Latest snapshot published for query+args, if any. A publish with a
   * lower `seq` than the current latest never moves the pointer back. */
  latest(query: string, args?: unknown): PublishResult | undefined;
  /** Mutable latest-pointer path for query+args, e.g.
   * `/edge/latest/tasks?args=%7B%7D`. Served with revalidation headers. */
  snapshotUrl(query: string, args?: unknown): string;
  /** Template advertised to clients (welcome.edgeSnapshotUrl):
   * `<basePath>/latest/{query}?args={args}`. */
  snapshotUrlTemplate(): string;
  handler(
    opts?: EdgeHandlerOptions,
  ): (req: IncomingMessage, res: ServerResponse) => void;
}

export function createEdge(options: EdgeOptions): Edge {
  if (!options || typeof options !== 'object') {
    throw new TypeError('createEdge: options object with a secret is required');
  }
  const { secret } = options;
  if (
    (typeof secret !== 'string' && !Buffer.isBuffer(secret)) ||
    secret.length === 0
  ) {
    throw new TypeError('createEdge: secret must be a non-empty string or Buffer');
  }
  const store: EdgeStore = options.store ?? new Map<string, SignedChunk>();
  const defaultMaxAge = options.maxAge ?? 31536000;
  const defaultSwr = options.staleWhileRevalidate ?? 86400;
  const defaultBasePath = normaliseBasePath(options.basePath ?? '/edge');
  const defaultLatestMaxAge = options.latestMaxAge ?? 0;
  const defaultLatestSwr = options.latestStaleWhileRevalidate ?? 30;
  // Latest snapshot pointer per query+args (canonical-JSON key).
  const latestByKey = new Map<string, PublishResult>();

  function latestKey(query: string, args: unknown): string {
    return canonicalJSON({ query, args: args ?? {} });
  }
  function checkSeq(seq: number | undefined): void {
    if (seq !== undefined && (!Number.isInteger(seq) || seq < 0)) {
      throw new TypeError(`publish: seq must be a non-negative integer, got ${seq}`);
    }
  }

  function sign(canonical: string): string {
    return createHmac('sha256', secret).update(canonical).digest('hex');
  }

  function publishChunk(chunk: EdgeChunk): PublishResult {
    if (typeof chunk.query !== 'string' || chunk.query.length === 0) {
      throw new TypeError('publish: query must be a non-empty string');
    }
    // No timestamp is mixed into the chunk: identical query+args+data must
    // republish to the identical hash, or content addressing (and every
    // cache holding the old URL) is pointless. Callers who need distinct
    // generations pass `version`.
    const canonical = canonicalJSON(chunk);
    const hash = sha256Hex(canonical);
    const signed: SignedChunk = { hash, chunk, signature: sign(canonical) };
    store.set(hash, signed);
    const result: PublishResult = {
      hash,
      url: `${defaultBasePath}/${hash}`,
      etag: `"${hash}"`,
      signature: signed.signature,
      chunk,
      signed,
    };
    if (chunk.kind === 'snapshot') {
      const key = latestKey(chunk.query, chunk.args);
      const current = latestByKey.get(key);
      const currentSeq = current?.chunk.kind === 'snapshot' ? current.chunk.seq : undefined;
      // Never move the pointer backwards to an older publisher seq.
      if (currentSeq === undefined || chunk.seq === undefined || chunk.seq >= currentSeq) {
        latestByKey.set(key, result);
      }
    }
    return result;
  }

  function verifyChunk(chunk: unknown, signature: unknown): boolean {
    if (typeof signature !== 'string' || !HASH_RE.test(signature)) return false;
    if (!chunk || typeof chunk !== 'object') return false;
    const c = chunk as Partial<EdgeChunk>;
    if (c.kind !== 'snapshot' && c.kind !== 'diff') return false;
    if (typeof c.query !== 'string') return false;
    let expected: string;
    try {
      expected = sign(canonicalJSON(chunk));
    } catch {
      return false; // not JSON any more => tampered or malformed
    }
    return timingSafeEqual(Buffer.from(expected, 'hex'), Buffer.from(signature, 'hex'));
  }

  const edge: Edge = {
    publish(query, args, data, opts) {
      checkSeq(opts?.seq);
      const chunk: SnapshotChunk = { kind: 'snapshot', query, args: args ?? {}, data };
      if (opts?.version !== undefined) chunk.version = opts.version;
      if (opts?.seq !== undefined) chunk.seq = opts.seq;
      return publishChunk(chunk);
    },

    publishDiff(
      inputOrQuery: PublishDiffInput | string,
      args?: unknown,
      base?: string,
      patch?: PatchOp[],
      opts?: { version?: string | number; seq?: number },
    ): PublishResult {
      const input: PublishDiffInput =
        typeof inputOrQuery === 'string'
          ? {
              query: inputOrQuery,
              args,
              base: base as string,
              patch: patch as PatchOp[],
              version: opts?.version,
              seq: opts?.seq,
            }
          : inputOrQuery;
      if (typeof input.base !== 'string' || !HASH_RE.test(input.base)) {
        throw new TypeError('publishDiff: base must be the sha256 hash of a snapshot chunk');
      }
      if (!Array.isArray(input.patch)) {
        throw new TypeError('publishDiff: patch must be an array of PatchOp');
      }
      checkSeq(input.seq);
      const chunk: DiffChunk = {
        kind: 'diff',
        query: input.query,
        args: input.args,
        base: input.base,
        patch: input.patch,
      };
      if (input.version !== undefined) chunk.version = input.version;
      if (input.seq !== undefined) chunk.seq = input.seq;
      return publishChunk(chunk);
    },

    verify(signedOrChunk: SignedChunk | EdgeChunk, signature?: string): boolean {
      if (signature !== undefined) {
        return verifyChunk(signedOrChunk, signature);
      }
      const signed = signedOrChunk as SignedChunk;
      if (!signed || typeof signed !== 'object') return false;
      if (typeof signed.hash !== 'string' || !HASH_RE.test(signed.hash)) return false;
      let actualHash: string;
      try {
        actualHash = sha256Hex(canonicalJSON(signed.chunk));
      } catch {
        return false;
      }
      if (
        !timingSafeEqual(Buffer.from(actualHash, 'hex'), Buffer.from(signed.hash, 'hex'))
      ) {
        return false;
      }
      return verifyChunk(signed.chunk, signed.signature);
    },

    get(hash) {
      return HASH_RE.test(hash) ? store.get(hash) : undefined;
    },

    has(hash) {
      if (!HASH_RE.test(hash)) return false;
      return store.has ? store.has(hash) : store.get(hash) !== undefined;
    },

    latest(query, args) {
      try {
        return latestByKey.get(latestKey(query, args));
      } catch {
        return undefined;
      }
    },

    snapshotUrl(query, args) {
      const encodedArgs = encodeURIComponent(canonicalJSON(args ?? {}));
      return `${defaultBasePath}/latest/${encodeURIComponent(query)}?args=${encodedArgs}`;
    },

    snapshotUrlTemplate() {
      return `${defaultBasePath}/latest/{query}?args={args}`;
    },

    handler(opts) {
      const maxAge = opts?.maxAge ?? defaultMaxAge;
      const swr = opts?.staleWhileRevalidate ?? defaultSwr;
      const basePath = normaliseBasePath(opts?.basePath ?? defaultBasePath);
      const cacheControl = `public, max-age=${maxAge}, stale-while-revalidate=${swr}`;
      const latestMaxAge = opts?.latestMaxAge ?? defaultLatestMaxAge;
      const latestSwr = opts?.latestStaleWhileRevalidate ?? defaultLatestSwr;
      // The latest pointer is mutable: revalidate every time (ETag ->
      // 304 when unchanged), but allow serving stale briefly while a
      // CDN refreshes in the background.
      const latestCacheControl =
        `public, max-age=${latestMaxAge}, stale-while-revalidate=${latestSwr}`;
      // Allow mounting under a prefix (app.use('/cdn', handler)): the path
      // may carry any prefix before the basePath segment.
      const escapedBase = basePath.replace(/[.*+?^${}()|[\]\\]/g, '\\$&');
      const route = new RegExp(`(?:^|.*)${escapedBase}/([a-f0-9]{64})$`);
      const latestRoute = new RegExp(`(?:^|.*)${escapedBase}/latest/([^/]+)$`);

      return (req, res) => {
        const sendJson = (
          status: number,
          body: unknown,
          headers: Record<string, string> = {},
        ) => {
          const payload = JSON.stringify(body);
          res.writeHead(status, {
            'Content-Type': 'application/json',
            'Content-Length': Buffer.byteLength(payload),
            ...headers,
          });
          res.end(req.method === 'HEAD' ? undefined : payload);
        };

        let pathname: string;
        let searchParams: URLSearchParams;
        try {
          const parsed = new URL(req.url ?? '/', 'http://edge.invalid');
          pathname = parsed.pathname;
          searchParams = parsed.searchParams;
        } catch {
          sendJson(400, { error: 'bad_request', message: 'unparseable URL' });
          return;
        }
        const latestMatch = latestRoute.exec(pathname);
        if (latestMatch) {
          if (req.method !== 'GET' && req.method !== 'HEAD') {
            sendJson(
              405,
              { error: 'method_not_allowed', message: 'edge chunks are read-only' },
              { Allow: 'GET, HEAD', 'Cache-Control': 'no-store' },
            );
            return;
          }
          let query: string;
          let args: unknown = {};
          try {
            query = decodeURIComponent(latestMatch[1]);
            const rawArgs = searchParams.get('args');
            if (rawArgs !== null) args = JSON.parse(rawArgs);
          } catch {
            sendJson(
              400,
              { error: 'bad_request', message: 'latest needs a query and JSON args' },
              { 'Cache-Control': 'no-store' },
            );
            return;
          }
          const result = edge.latest(query, args);
          if (!result) {
            sendJson(
              404,
              { error: 'not_found', message: `no edge snapshot for ${query}` },
              { 'Cache-Control': 'no-store' },
            );
            return;
          }
          const headers = {
            'Content-Type': 'application/json',
            ETag: result.etag,
            'Cache-Control': latestCacheControl,
            // Where the immutable copy lives, for clients/CDNs that
            // want to pin this exact generation.
            'Content-Location': result.url,
          };
          const inm = req.headers['if-none-match'];
          if (typeof inm === 'string' && etagMatches(inm, result.etag)) {
            res.writeHead(304, headers);
            res.end();
            return;
          }
          const payload = JSON.stringify(result.signed);
          res.writeHead(200, {
            ...headers,
            'Content-Length': Buffer.byteLength(payload),
          });
          res.end(req.method === 'HEAD' ? undefined : payload);
          return;
        }
        const match = route.exec(pathname);
        if (!match) {
          sendJson(
            404,
            { error: 'not_found', message: `no edge chunk at ${pathname}` },
            { 'Cache-Control': 'no-store' },
          );
          return;
        }
        if (req.method !== 'GET' && req.method !== 'HEAD') {
          sendJson(
            405,
            { error: 'method_not_allowed', message: 'edge chunks are read-only' },
            { Allow: 'GET, HEAD', 'Cache-Control': 'no-store' },
          );
          return;
        }
        const hash = match[1];
        const signed = store.get(hash);
        if (!signed) {
          // Do not let caches pin a miss: the chunk may be published later
          // under exactly this hash.
          sendJson(
            404,
            { error: 'not_found', message: `unknown chunk ${hash}` },
            { 'Cache-Control': 'no-store' },
          );
          return;
        }
        const etag = `"${hash}"`;
        const headers = {
          'Content-Type': 'application/json',
          ETag: etag,
          'Cache-Control': cacheControl,
        };
        const ifNoneMatch = req.headers['if-none-match'];
        if (typeof ifNoneMatch === 'string' && etagMatches(ifNoneMatch, etag)) {
          res.writeHead(304, headers);
          res.end();
          return;
        }
        const payload = JSON.stringify(signed);
        res.writeHead(200, {
          ...headers,
          'Content-Length': Buffer.byteLength(payload),
        });
        res.end(req.method === 'HEAD' ? undefined : payload);
      };
    },
  };

  return edge;
}

/* ------------------------------------------------------------------ */
/* Auto-publish adapter (fix 4)                                        */
/* ------------------------------------------------------------------ */

/**
 * The hook `@restless/server` calls for public queries. Declared
 * structurally here (and again in the server package) so neither
 * package needs a runtime dependency on the other.
 */
export interface EdgeAutoPublisher {
  /** Publish one public-query state at publisher seq. */
  publish(
    query: string,
    args: unknown,
    data: unknown,
    opts: { seq: number },
  ): PublishResult;
  /** Concrete latest-pointer URL for query+args (absolute when
   * `baseUrl` was given, otherwise a path). */
  snapshotUrl(query: string, args?: unknown): string;
  /** Template the server advertises in `welcome.edgeSnapshotUrl`. */
  snapshotUrlTemplate: string;
  latest(query: string, args?: unknown): PublishResult | undefined;
  readonly edge: Edge;
}

export interface EdgeAutoPublisherOptions {
  /**
   * Public origin the edge handler is reachable at, e.g.
   * `https://cdn.example.com`. Omit for path-only URLs (same-origin
   * handler; clients resolve against their HTTP origin — see the
   * client package's edgeBoot docs for the exact rules).
   */
  baseUrl?: string;
}

/**
 * Adapt an {@link Edge} to the server's auto-publish hook:
 *
 *   const edge = createEdge({ secret });
 *   const server = createRestlessServer({
 *     edge: createEdgeAutoPublisher(edge, { baseUrl: 'https://cdn.example.com' }),
 *   });
 *   server.live('board', fn, { public: true, publicArgs: [{}] });
 *   // mount edge.handler() on your http server / CDN origin
 *
 * Every change to a public query then republishes a signed,
 * content-addressed snapshot chunk, the latest pointer moves, and
 * the welcome frame advertises `snapshotUrlTemplate` so clients can
 * boot from the edge and diff-catch-up by seq.
 */
export function createEdgeAutoPublisher(
  edge: Edge,
  options: EdgeAutoPublisherOptions = {},
): EdgeAutoPublisher {
  const base = (options.baseUrl ?? '').replace(/\/+$/, '');
  return {
    edge,
    publish(query, args, data, opts) {
      return edge.publish(query, args ?? {}, data, { seq: opts.seq });
    },
    snapshotUrl(query, args) {
      return `${base}${edge.snapshotUrl(query, args)}`;
    },
    snapshotUrlTemplate: `${base}${edge.snapshotUrlTemplate()}`,
    latest(query, args) {
      return edge.latest(query, args);
    },
  };
}
