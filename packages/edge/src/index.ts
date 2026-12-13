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
}

export interface DiffChunk {
  kind: 'diff';
  query: string;
  args: unknown;
  /** Hash of the snapshot chunk this diff applies to. */
  base: string;
  patch: PatchOp[];
  version?: string | number;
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
}

export interface EdgeHandlerOptions {
  maxAge?: number;
  staleWhileRevalidate?: number;
  basePath?: string;
}

export interface PublishDiffInput {
  query: string;
  args: unknown;
  /** Hash of the snapshot chunk this diff applies to. */
  base: string;
  patch: PatchOp[];
  version?: string | number;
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
    opts?: { version?: string | number },
  ): PublishResult;
  publishDiff(input: PublishDiffInput): PublishResult;
  publishDiff(
    query: string,
    args: unknown,
    base: string,
    patch: PatchOp[],
    opts?: { version?: string | number },
  ): PublishResult;
  /** Check a served envelope: hash must match the chunk content and the
   * HMAC signature must match this edge's secret. Any tampering with the
   * chunk, hash or signature returns false. */
  verify(signed: SignedChunk): boolean;
  verify(chunk: EdgeChunk, signature: string): boolean;
  get(hash: string): SignedChunk | undefined;
  has(hash: string): boolean;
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
    return {
      hash,
      url: `${defaultBasePath}/${hash}`,
      etag: `"${hash}"`,
      signature: signed.signature,
      chunk,
      signed,
    };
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
      const chunk: SnapshotChunk = { kind: 'snapshot', query, args, data };
      if (opts?.version !== undefined) chunk.version = opts.version;
      return publishChunk(chunk);
    },

    publishDiff(
      inputOrQuery: PublishDiffInput | string,
      args?: unknown,
      base?: string,
      patch?: PatchOp[],
      opts?: { version?: string | number },
    ): PublishResult {
      const input: PublishDiffInput =
        typeof inputOrQuery === 'string'
          ? {
              query: inputOrQuery,
              args,
              base: base as string,
              patch: patch as PatchOp[],
              version: opts?.version,
            }
          : inputOrQuery;
      if (typeof input.base !== 'string' || !HASH_RE.test(input.base)) {
        throw new TypeError('publishDiff: base must be the sha256 hash of a snapshot chunk');
      }
      if (!Array.isArray(input.patch)) {
        throw new TypeError('publishDiff: patch must be an array of PatchOp');
      }
      const chunk: DiffChunk = {
        kind: 'diff',
        query: input.query,
        args: input.args,
        base: input.base,
        patch: input.patch,
      };
      if (input.version !== undefined) chunk.version = input.version;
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

    handler(opts) {
      const maxAge = opts?.maxAge ?? defaultMaxAge;
      const swr = opts?.staleWhileRevalidate ?? defaultSwr;
      const basePath = normaliseBasePath(opts?.basePath ?? defaultBasePath);
      const cacheControl = `public, max-age=${maxAge}, stale-while-revalidate=${swr}`;
      // Allow mounting under a prefix (app.use('/cdn', handler)): the path
      // may carry any prefix before the basePath segment.
      const route = new RegExp(
        `(?:^|.*)${basePath.replace(/[.*+?^${}()|[\]\\]/g, '\\$&')}/([a-f0-9]{64})$`,
      );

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
        try {
          pathname = new URL(req.url ?? '/', 'http://edge.invalid').pathname;
        } catch {
          sendJson(400, { error: 'bad_request', message: 'unparseable URL' });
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
