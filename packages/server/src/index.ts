/**
 * @geltraxgt/restless-server — live queries + actions over one WebSocket.
 *
 *   const server = createRestlessServer({ auth: (token) => users[token] ?? null });
 *   server.live("tasks", (args, ctx) => db.tasksFor(ctx.user));
 *   server.action("createTask", (args, ctx) => { ...; return task; });
 *   const { port, close } = await server.listen(8080);
 *
 * Semantics (see CONTRACT.md / protocol pkg):
 * - subscribe -> snapshot; after every successful action and on
 *   publish(), live queries are recomputed and only the diff is sent.
 * - Per-session monotonically increasing `seq` on welcome/snapshot/
 *   diff/ack. Sessions survive disconnects: hello with
 *   sessionId+lastSeq replays buffered frames from a bounded ring
 *   buffer (default 1000), or reports resumed:false so the client
 *   re-subscribes for fresh snapshots.
 * - Action idempotency keys are deduped (bounded cache, default
 *   1000): a duplicate returns the original result without re-running
 *   the handler. Scope is user-id (when auth provides one) + action
 *   name + key, so a resend after a lost session still dedupes for
 *   authenticated users; anonymous dedupe is per-session.
 * - Cold start (issue #15): `hello` may piggyback auth +
 *   subscriptions + a resume token; snapshots ride inside the first
 *   `welcome` frame, so first render is one round trip after the
 *   socket opens. An optional HTTP snapshot bootstrap
 *   (POST <path>/bootstrap, served by listen() or handleBootstrap())
 *   can race the socket; snapshots carry a server-wide `rev` and
 *   the client reconciles by rev so stale state never wins.
 * - Bulk (issue #16): negotiated sessions coalesce diffs over a
 *   short window into one `batch` frame (latest state per
 *   subscription wins inside the window), large payloads are
 *   zlib-compressed above a threshold, and a diff that is nearly
 *   as large as the document is replaced by a (compressed)
 *   snapshot. All negotiated in hello.capabilities; old clients
 *   get the original frame shapes, unbatched and uncompressed.
 * - Multi-node (opt-in): pass shared `stores` (session /
 *   idempotency / pubsub — see ./stores.ts and
 *   `@geltraxgt/restless-server/redis`) and every node fans publish notices
 *   out to the others, dedupes actions across nodes, and can resume
 *   sessions created elsewhere. Without stores, behaviour is the
 *   single-process in-memory original, unchanged.
 * - Backpressure: if a socket's bufferedAmount exceeds the threshold
 *   (default 1 MiB), diffs for that socket are coalesced — only the
 *   latest state per subscription is kept, and one diff (from the
 *   last state actually sent) goes out when the socket drains or
 *   after `coalesceMaxMs`. Never an unbounded queue. Sockets past
 *   the hard cap (default 16 MiB) are closed (1013); the session is
 *   retained so the client can resume.
 * - Edge auto-publish (fix 4): live queries registered
 *   `{ public: true }` are republished to the configured edge hook on
 *   every change (action, publish(), subscribe, publishEdge()), each
 *   with a server-global publisher `seq`. The welcome frame advertises
 *   the edge snapshot URL template (`edgeSnapshotUrl`, additive), and
 *   a subscribe carrying `bootSeq` is answered with a diff from the
 *   booted snapshot state when the server still holds it, instead of
 *   a full snapshot. Public data is computed with
 *   `ctx = { user: null, sessionId: "edge" }`: a public query must
 *   return the same value for everyone — never mark per-user data
 *   public. If `authorize` rejects the anonymous ctx, nothing is
 *   published to the edge for that variant.
 */

import { createServer, type IncomingMessage, type Server as HttpServer, type ServerResponse } from "node:http";
import { randomUUID, timingSafeEqual } from "node:crypto";
import { brotliCompressSync, constants as zlibConstants, deflateSync, gzipSync } from "node:zlib";
import { WebSocketServer, WebSocket } from "ws";
import {
  PROTOCOL_VERSION,
  RestlessError,
  clone,
  deepEqual,
  diff,
  encodeBase64,
  parseClientFrame,
  type AckFrame,
  type BatchFrame,
  type BootstrapResponse,
  type ClientCapabilities,
  type ClientFrame,
  type CompressedFrame,
  type DiffFrame,
  type ErrorFrame,
  type NegotiatedCapabilities,
  type PiggybackSubscription,
  type ServerFrame,
  type SnapshotFrame,
  type WelcomeFrame,
} from "@geltraxgt/restless-protocol";

export { RestlessError } from "@geltraxgt/restless-protocol";
export type { RestlessErrorCode } from "@geltraxgt/restless-protocol";
export {
  MemoryIdempotencyStore,
  MemoryPubSub,
  MemorySessionStore,
  createMemoryStores,
} from "./stores.js";
export type {
  IdempotencyRecord,
  IdempotencyStore,
  PubSubHandler,
  PubSubStore,
  RestlessStores,
  SessionStore,
  StoredSession,
  StoredSubscription,
} from "./stores.js";
import type { RestlessStores, StoredSession } from "./stores.js";

/**
 * Pick a content encoding from `Accept-Encoding` (issue #28). Same
 * semantics as @geltraxgt/restless-edge's negotiateContentEncoding, duplicated
 * because neither package depends on the other: q-values honoured,
 * `*` covers unlisted codings, identity acceptable unless refused
 * (`identity;q=0`, or `*;q=0` with no explicit identity entry), ties
 * prefer br. No header -> identity. Null -> nothing acceptable (406).
 */
function negotiateContentEncoding(
  header: string | string[] | undefined,
): "br" | "gzip" | "identity" | null {
  if (header === undefined) return "identity";
  const value = Array.isArray(header) ? header.join(",") : header;
  const q = new Map<string, number>();
  for (const part of value.split(",")) {
    const [rawName, ...params] = part.split(";");
    const name = rawName.trim().toLowerCase();
    if (!name) continue;
    let quality = 1;
    for (const param of params) {
      const eq = param.indexOf("=");
      if (eq === -1) continue;
      if (param.slice(0, eq).trim().toLowerCase() === "q") {
        const parsed = Number(param.slice(eq + 1).trim());
        quality = Number.isFinite(parsed) ? Math.min(1, Math.max(0, parsed)) : 0;
      }
    }
    q.set(name, quality);
  }
  const qualityOf = (name: string): number => {
    const explicit = q.get(name);
    if (explicit !== undefined) return explicit;
    const wildcard = q.get("*");
    if (name === "identity") return wildcard === 0 ? 0 : 1;
    return wildcard ?? 0;
  };
  const compressed = (["br", "gzip"] as const)
    .map((name) => ({ name, quality: qualityOf(name) }))
    .filter((c) => c.quality > 0)
    .sort((a, b) => b.quality - a.quality);
  if (compressed.length > 0) return compressed[0].name;
  return qualityOf("identity") > 0 ? "identity" : null;
}

export interface HandlerContext {
  /** Whatever `auth(token)` returned (null when no auth configured). */
  user: unknown;
  sessionId: string;
}

export type AuthorizeFn = (
  ctx: HandlerContext,
  args: unknown,
) => boolean | Promise<boolean>;

export interface HandlerOptions {
  authorize?: AuthorizeFn;
  /**
   * Public query (fix 4): auto-publish every change to the edge hook
   * (see RestlessServerOptions.edge) as a signed snapshot chunk, and
   * allow clients to boot from that snapshot + diff-catch-up by seq.
   * The value must be identical for every viewer; it is computed with
   * an anonymous ctx for the edge. Never set this on per-user data.
   */
  public?: boolean;
  /** Args variants to seed/track for edge publishing before any
   * subscriber arrives, e.g. `[{}]` or `[{ board: 1 }, { board: 2 }]`.
   * Variants are also learned from subscriptions and publishEdge(). */
  publicArgs?: unknown[];
  /** Human description, surfaced by registry() / bridge OpenAPI generation. */
  description?: string;
  /** JSON Schema for args (opaque here; used by bridge OpenAPI generation). */
  inputSchema?: Record<string, unknown>;
  /** JSON Schema for the result/data (opaque here; bridge OpenAPI). */
  outputSchema?: Record<string, unknown>;
}

/**
 * Edge auto-publish hook (structural; `@geltraxgt/restless-edge`'s
 * `createEdgeAutoPublisher(edge, { baseUrl })` satisfies it, so the
 * server needs no runtime dependency on the edge package).
 */
export interface EdgePublishHook {
  publish(
    query: string,
    args: unknown,
    data: unknown,
    opts: { seq: number },
  ): { hash: string; url: string } | Promise<{ hash: string; url: string }>;
  /** Snapshot URL template advertised in welcome.edgeSnapshotUrl,
   * e.g. "https://cdn.example/edge/latest/{query}?args={args}". */
  snapshotUrlTemplate?: string;
}

/** Current edge state of one public query+args variant. */
export interface EdgeSnapshotInfo {
  query: string;
  args: unknown;
  /** Publisher seq of the latest published state. */
  seq: number;
  hash?: string;
  url?: string;
  data: unknown;
}

/** One registered live query / action, as exposed by `server.registry()`. */
export interface RegistryEntryInfo {
  name: string;
  description?: string;
  inputSchema?: Record<string, unknown>;
  outputSchema?: Record<string, unknown>;
}

export interface DebugOptions {
  /** Mount path. Default "/__restless/debug". */
  path?: string;
  /**
   * When set, every debug request must send it as
   * `x-restless-debug-token: <token>` (or `Authorization: Bearer <token>`).
   * Strongly recommended even in dev if the port is reachable by others.
   */
  token?: string;
  /** `ctx.user` for debug query/action calls. Default null. */
  user?: unknown;
}

/** One recorded frame. `hello.token` is redacted before recording. */
export interface FrameLogEntry {
  ts: number;
  dir: "in" | "out";
  sessionId?: string;
  frame: Record<string, unknown>;
}

export type LiveFn = (args: never, ctx: HandlerContext) => unknown;
export type ActionFn = (args: never, ctx: HandlerContext) => unknown;

export interface RestlessServerOptions {
  /** Return the user/context for a token, or null/undefined to reject. */
  auth?: (token: string | undefined) => unknown | Promise<unknown>;
  /** Frames kept per session for resume replay. Default 1000. */
  resumeBufferSize?: number;
  /** Idempotency results kept. Default 1000. */
  idempotencyCacheSize?: number;
  /** How long a disconnected session is kept for resume. Default 10 min. */
  sessionTtlMs?: number;
  /**
   * Allow resuming with `sessionId` alone (no `resumeToken`). Default
   * false: a sessionId is not a secret (apps often expose it), so
   * id-only resume lets anyone who learns it take the session over.
   * Enable only for trusted legacy clients that never send a token.
   */
  allowLegacyIdResume?: boolean;
  /** bufferedAmount above which diffs coalesce. Default 1 MiB. */
  backpressureBytes?: number;
  /** bufferedAmount above which the socket is closed (1013). Default 16 MiB. */
  hardBackpressureBytes?: number;
  /** Longest a coalesced diff may wait for drain. Default 1000 ms. */
  coalesceMaxMs?: number;
  /** Default upgrade path for attach()/listen(). Default "/restless". */
  path?: string;
  /**
   * Diff-coalescing window for negotiated batch sessions, ms.
   * Default 4. 0 = coalesce only within the same turn; negative
   * disables batching server-side. Clients may request a window in
   * hello.capabilities.batchWindowMs, clamped to maxBatchWindowMs.
   */
  batchWindowMs?: number;
  /** Cap for client-requested batch windows. Default 50. */
  maxBatchWindowMs?: number;
  /** Flush a batch early at this many queued frames. Default 100. */
  maxBatchFrames?: number;
  /** Flush a batch early at ~this many queued bytes. Default 256 KiB. */
  maxBatchBytes?: number;
  /**
   * Compress outbound data frames at/above this many bytes for
   * sessions that negotiated zlib (only when smaller). Default
   * 1024. Infinity/negative disables compression. Also the br/gzip
   * threshold for HTTP bootstrap responses.
   */
  compressionThresholdBytes?: number;
  /**
   * Replace a diff with a snapshot when the diff frame is at least
   * this fraction of the snapshot frame's size (negotiated
   * bulkSnapshot sessions only). Default 0.85. <=0 or Infinity
   * disables the substitution.
   */
  bulkSnapshotRatio?: number;
  /** Minimum diff-frame bytes before bulk substitution. Default 512. */
  bulkSnapshotMinBytes?: number;
  /** HTTP bootstrap path. Default "<path>/bootstrap". */
  bootstrapPath?: string;
  /** CORS origin for bootstrap responses, or false. Default "*". */
  bootstrapCorsOrigin?: string | false;
  /** Max bootstrap request body bytes. Default 64 KiB. */
  maxBootstrapBodyBytes?: number;
  /** Max piggybacked/bootstrap subscriptions per request. Default 100. */
  maxSubscriptionsPerHello?: number;
  /** Edge auto-publish hook for `{ public: true }` live queries. */
  edge?: EdgePublishHook;
  /** Override the snapshot URL template advertised in the welcome
   * frame (defaults to the hook's snapshotUrlTemplate). */
  edgeSnapshotUrl?: string;
  /** Boot states kept per public variant for diff catchup. Default 100. */
  edgeHistorySize?: number;
  /**
   * Shared stores for multi-node deployments. Any subset may be
   * supplied; omitted stores keep the single-node in-memory
   * behaviour. See docs/multi-node.md. The server never closes
   * stores it was given — their lifecycle is the caller's.
   */
  stores?: RestlessStores;
  /** Identity of this node in pub/sub notices and store records.
   *  Default: a random UUID per server instance. */
  nodeId?: string;
  /** Pub/sub channel for publish fan-out. Default "restless:publish". */
  pubsubChannel?: string;
  /** How long a settled idempotency result is kept in a shared
   *  store. Default 1 hour. (Built-in cache: `idempotencyCacheSize`.) */
  idempotencyTtlMs?: number;
  /** How long a shared-store idempotency claim may stay pending
   *  before another node may take it over. Must exceed your longest
   *  handler runtime. Default 30 s. */
  idempotencyPendingTtlMs?: number;
  /** Poll interval while waiting on another node's pending
   *  idempotency claim. Default 15 ms. */
  idempotencyPollMs?: number;
  /** Called when a store operation fails in a place where the
   *  request itself can still succeed (session persistence, pub/sub
   *  broadcast, recording a settled result). Default: swallowed.
   *  Idempotency claim/read failures are NOT swallowed — the action
   *  fails closed rather than risk running twice. */
  onStoreError?: (error: unknown, operation: string) => void;
  /**
   * DEV-ONLY HTTP debug endpoint (off by default — never enable in
   * production: it runs queries/actions over plain HTTP and exports the
   * frame log). `true` mounts it at `/__restless/debug` in listen();
   * with attach(), mount `server.debugHandler()` on your http server.
   * Enabling it logs a loud warning and turns on frame recording.
   */
  debug?: boolean | DebugOptions;
  /**
   * Record frames (bounded ring, hello tokens redacted) for
   * frameLog()/exportFrameLog() without the debug endpoint.
   * `true` = 1000 entries, or pass a capacity. Default off unless
   * `debug` is enabled.
   */
  frameLog?: boolean | number;
}

interface Subscription {
  id: string;
  query: string;
  args: unknown;
  /** Latest computed state (may not have been sent yet if coalescing). */
  latest: unknown;
  hasLatest: boolean;
  /** Latest state the client is known to have (snapshot or sent diff). */
  lastSent: unknown;
  hasSent: boolean;
  /** Coalesced state waiting for the socket to drain. */
  pending: unknown;
  hasPending: boolean;
  pendingSince: number;
  /** Serialises recomputes so a slow live fn can't deliver stale diffs. */
  chain: Promise<void>;
}

type BatchEntry =
  | { kind: "sub"; id: string; bytes: number }
  | { kind: "frame"; frame: SnapshotFrame | AckFrame; bytes: number };

interface Session {
  id: string;
  resumeToken: string;
  user: unknown;
  seq: number;
  buffer: ServerFrame[]; // data frames with seq, oldest first
  subscriptions: Map<string, Subscription>;
  socket: WebSocket | null;
  coalesceTimer: ReturnType<typeof setTimeout> | null;
  expiryTimer: ReturnType<typeof setTimeout> | null;
  /** Negotiated features for the current connection; null = old client. */
  negotiated: NegotiatedCapabilities | null;
  batchQueue: BatchEntry[];
  batchBytes: number;
  batchTimer: ReturnType<typeof setTimeout> | null;
  batchScheduled: boolean;
  persistTimer: ReturnType<typeof setTimeout> | null;
}

interface Handler {
  fn: (args: unknown, ctx: HandlerContext) => unknown;
  authorize?: AuthorizeFn;
  public?: boolean;
  description?: string;
  inputSchema?: Record<string, unknown>;
  outputSchema?: Record<string, unknown>;
}

interface PublicVariant {
  query: string;
  args: unknown;
  /** Latest published state; undefined until first publish. */
  data: unknown;
  hasData: boolean;
  seq: number;
  hash?: string;
  url?: string;
  /** seq -> state, bounded, for bootSeq diff catchup. */
  history: Map<number, unknown>;
  /** Serialises refreshes of this variant. */
  chain: Promise<unknown>;
}

/** Stable key for query+args (sorted object keys, JSON values only). */
function variantKey(query: string, args: unknown): string {
  const encode = (v: unknown): string => {
    if (v === null || typeof v !== "object") return JSON.stringify(v) ?? "null";
    if (Array.isArray(v)) return `[${v.map(encode).join(",")}]`;
    const keys = Object.keys(v as Record<string, unknown>).sort();
    return `{${keys.map((k) => `${JSON.stringify(k)}:${encode((v as Record<string, unknown>)[k])}`).join(",")}}`;
  };
  return `${query}\n${encode(args ?? {})}`;
}

interface IdempotencyEntry {
  promise: Promise<unknown>;
  settled: boolean;
  result?: unknown;
}

const DEFAULT_PATH = "/restless";

export class RestlessServer {
  private liveHandlers = new Map<string, Handler>();
  private actionHandlers = new Map<string, Handler>();
  private sessions = new Map<string, Session>();
  private sessionsByToken = new Map<string, Session>();
  /** Server-wide monotonic revision for bootstrap reconciliation. */
  private revision = 0;
  private idempotency = new Map<string, IdempotencyEntry>();
  private wss: WebSocketServer | null = null;
  private httpServer: HttpServer | null = null;
  private attachedTo = new WeakSet<HttpServer>();
  private closed = false;

  private readonly authFn?: RestlessServerOptions["auth"];
  private readonly resumeBufferSize: number;
  private readonly idempotencyCacheSize: number;
  private readonly sessionTtlMs: number;
  private readonly allowLegacyIdResume: boolean;
  private readonly backpressureBytes: number;
  private readonly hardBackpressureBytes: number;
  private readonly coalesceMaxMs: number;
  private readonly defaultPath: string;
  private readonly batchWindowMs: number;
  private readonly maxBatchWindowMs: number;
  private readonly maxBatchFrames: number;
  private readonly maxBatchBytes: number;
  private readonly compressionThresholdBytes: number;
  private readonly bulkSnapshotRatio: number;
  private readonly bulkSnapshotMinBytes: number;
  private readonly bootstrapPath: string;
  private readonly bootstrapCorsOrigin: string | false;
  private readonly maxBootstrapBodyBytes: number;
  private readonly maxSubscriptionsPerHello: number;
  private readonly edgeHook?: EdgePublishHook;
  private readonly edgeSnapshotUrlTemplate?: string;
  private readonly edgeHistorySize: number;
  private publicVariants = new Map<string, PublicVariant>();
  private edgeSeqCounter = 0;
  /** Last auto-publish failure (auto paths never break actions). */
  lastEdgeError: unknown = null;
  private readonly stores: RestlessStores;
  private readonly nodeId: string;
  private readonly pubsubChannel: string;
  private readonly idempotencyTtlMs: number;
  private readonly idempotencyPendingTtlMs: number;
  private readonly idempotencyPollMs: number;
  private readonly onStoreError?: RestlessServerOptions["onStoreError"];
  private pubsubReady: Promise<void> | null = null;
  private pubsubUnsubscribe: (() => Promise<void>) | null = null;
  private pendingPersists = new Set<Promise<void>>();
  private readonly debugOpts: DebugOptions | null;
  private readonly frameLogCapacity: number;
  private frameLogEntries: FrameLogEntry[] = [];
  private readonly startedAt = Date.now();

  constructor(options: RestlessServerOptions = {}) {
    this.authFn = options.auth;
    this.resumeBufferSize = options.resumeBufferSize ?? 1000;
    this.idempotencyCacheSize = options.idempotencyCacheSize ?? 1000;
    this.sessionTtlMs = options.sessionTtlMs ?? 10 * 60 * 1000;
    this.allowLegacyIdResume = options.allowLegacyIdResume ?? false;
    this.backpressureBytes = options.backpressureBytes ?? 1024 * 1024;
    this.hardBackpressureBytes = options.hardBackpressureBytes ?? 16 * 1024 * 1024;
    this.coalesceMaxMs = options.coalesceMaxMs ?? 1000;
    this.defaultPath = options.path ?? DEFAULT_PATH;
    this.batchWindowMs = options.batchWindowMs ?? 4;
    this.maxBatchWindowMs = options.maxBatchWindowMs ?? 50;
    this.maxBatchFrames = Math.max(1, options.maxBatchFrames ?? 100);
    this.maxBatchBytes = Math.max(1, options.maxBatchBytes ?? 256 * 1024);
    this.compressionThresholdBytes = options.compressionThresholdBytes ?? 1024;
    this.bulkSnapshotRatio = options.bulkSnapshotRatio ?? 0.85;
    this.bulkSnapshotMinBytes = options.bulkSnapshotMinBytes ?? 512;
    this.bootstrapPath = options.bootstrapPath ?? `${this.defaultPath}/bootstrap`;
    this.bootstrapCorsOrigin = options.bootstrapCorsOrigin ?? "*";
    this.maxBootstrapBodyBytes = options.maxBootstrapBodyBytes ?? 64 * 1024;
    this.maxSubscriptionsPerHello = Math.max(1, options.maxSubscriptionsPerHello ?? 100);
    this.edgeHook = options.edge;
    this.edgeSnapshotUrlTemplate =
      options.edgeSnapshotUrl ?? options.edge?.snapshotUrlTemplate;
    this.edgeHistorySize = options.edgeHistorySize ?? 100;
    this.stores = options.stores ?? {};
    this.nodeId = options.nodeId ?? randomUUID();
    this.pubsubChannel = options.pubsubChannel ?? "restless:publish";
    this.idempotencyTtlMs = options.idempotencyTtlMs ?? 60 * 60 * 1000;
    this.idempotencyPendingTtlMs = options.idempotencyPendingTtlMs ?? 30 * 1000;
    this.idempotencyPollMs = options.idempotencyPollMs ?? 15;
    this.onStoreError = options.onStoreError;
    if (this.stores.pubsub) {
      // Subscribe eagerly so notices are not missed between
      // construction and listen(); listen() and ready() await this.
      const pubsub = this.stores.pubsub;
      this.pubsubReady = pubsub
        .subscribe(this.pubsubChannel, (message) => this.onRemotePublish(message))
        .then((unsubscribe) => {
          this.pubsubUnsubscribe = unsubscribe;
        });
      // Avoid an unhandled rejection if nobody awaits ready();
      // awaiters of pubsubReady still see the failure.
      this.pubsubReady.catch(() => { /* surfaced via ready()/listen() */ });
    }
    this.debugOpts = options.debug
      ? (options.debug === true ? {} : options.debug)
      : null;
    this.frameLogCapacity =
      typeof options.frameLog === "number" ? Math.max(0, options.frameLog)
      : options.frameLog === true || this.debugOpts ? 1000
      : 0;
    if (this.debugOpts) {
      const path = this.debugOpts.path ?? "/__restless/debug";
      // Loud on purpose: this endpoint bypasses the WS auth handshake
      // shape (authorize still runs, with ctx.user = debug user/null).
      console.warn(
        `\n⚠⚠⚠ RESTLESS DEBUG ENDPOINT ENABLED at ${path} ⚠⚠⚠\n` +
        "⚠ DEV ONLY: queries/actions run over plain HTTP and the frame log\n" +
        "⚠ is exportable. NEVER enable this in production" +
        (this.debugOpts.token ? " (token required).\n" : " — and no debug token is set!\n"),
      );
    }
  }

  private nextRev(): number {
    return ++this.revision;
  }

  private negotiate(caps: ClientCapabilities | undefined): NegotiatedCapabilities | null {
    if (!caps) return null;
    const batch = caps.batch === true && this.batchWindowMs >= 0;
    const requested = caps.batchWindowMs ?? this.batchWindowMs;
    const compressionEnabled =
      Number.isFinite(this.compressionThresholdBytes) && this.compressionThresholdBytes >= 0;
    return {
      piggyback: caps.piggyback === true,
      batch,
      compression:
        compressionEnabled && (caps.compression === true || caps.compression === "zlib")
          ? "zlib"
          : null,
      bulkSnapshot:
        caps.bulkSnapshot === true &&
        this.bulkSnapshotRatio > 0 &&
        Number.isFinite(this.bulkSnapshotRatio),
      batchWindowMs: batch ? Math.min(Math.max(0, requested), this.maxBatchWindowMs) : 0,
      compressionThresholdBytes: this.compressionThresholdBytes,
      bulkSnapshotRatio: this.bulkSnapshotRatio,
    };
  }

  /** Resolves once the pub/sub subscription (if any) is live, so
   *  this node cannot miss another node's publish notices.
   *  `listen()` already awaits it; call it yourself when using
   *  `attach()` or programmatic-only access. */
  async ready(): Promise<void> {
    if (this.pubsubReady) await this.pubsubReady;
  }

  /** Flush pending session-store writes. Useful before shutdown
   *  and in tests; `close()` calls it too. */
  async flushStores(): Promise<void> {
    for (const session of this.sessions.values()) {
      if (session.persistTimer) {
        clearTimeout(session.persistTimer);
        session.persistTimer = null;
        this.persistSessionNow(session);
      }
    }
    await Promise.all([...this.pendingPersists]);
  }

  private storeError(error: unknown, operation: string): void {
    try {
      this.onStoreError?.(error, operation);
    } catch { /* a broken error handler must not break the server */ }
  }

  /* ---------------- registration ---------------- */

  live<A = never>(name: string, fn: (args: A, ctx: HandlerContext) => unknown, opts: HandlerOptions = {}): this {
    if (this.liveHandlers.has(name)) throw new Error(`live query "${name}" already registered`);
    this.liveHandlers.set(name, {
      fn: fn as Handler["fn"],
      authorize: opts.authorize,
      public: opts.public === true,
      description: opts.description,
      inputSchema: opts.inputSchema,
      outputSchema: opts.outputSchema,
    });
    if (opts.public && opts.publicArgs) {
      for (const args of opts.publicArgs) {
        // Seed the edge before any subscriber arrives. Fire-and-forget
        // here (registration is sync); publishEdge() is the awaitable,
        // error-surfacing form.
        void this.refreshPublicVariant(name, args ?? {}).catch((e) => {
          this.lastEdgeError = e;
        });
      }
    }
    return this;
  }

  action<A = never>(name: string, fn: (args: A, ctx: HandlerContext) => unknown, opts: HandlerOptions = {}): this {
    if (this.actionHandlers.has(name)) throw new Error(`action "${name}" already registered`);
    this.actionHandlers.set(name, { fn: fn as Handler["fn"], authorize: opts.authorize, description: opts.description, inputSchema: opts.inputSchema, outputSchema: opts.outputSchema });
    return this;
  }

  hasLive(name: string): boolean {
    return this.liveHandlers.has(name);
  }
  hasAction(name: string): boolean {
    return this.actionHandlers.has(name);
  }
  liveNames(): string[] {
    return [...this.liveHandlers.keys()];
  }
  actionNames(): string[] {
    return [...this.actionHandlers.keys()];
  }

  /** Live/action registry with optional schemas — feeds bridge OpenAPI generation. */
  registry(): { live: RegistryEntryInfo[]; actions: RegistryEntryInfo[] } {
    const info = (handlers: Map<string, Handler>): RegistryEntryInfo[] =>
      [...handlers.entries()].map(([name, h]) => ({
        name,
        ...(h.description !== undefined ? { description: h.description } : {}),
        ...(h.inputSchema !== undefined ? { inputSchema: h.inputSchema } : {}),
        ...(h.outputSchema !== undefined ? { outputSchema: h.outputSchema } : {}),
      }));
    return { live: info(this.liveHandlers), actions: info(this.actionHandlers) };
  }

  /* ---------------- frame log (dev) ---------------- */

  /** Recorded frames, oldest first. Empty unless debug/frameLog enabled. */
  frameLog(): FrameLogEntry[] {
    return clone(this.frameLogEntries);
  }

  /** Frame log as JSONL (one `{ts,dir,sessionId?,frame}` per line) — replayable by `restless replay`. */
  exportFrameLog(): string {
    return this.frameLogEntries.map((e) => JSON.stringify(e)).join("\n") +
      (this.frameLogEntries.length ? "\n" : "");
  }

  clearFrameLog(): void {
    this.frameLogEntries = [];
  }

  private recordFrame(dir: "in" | "out", frame: unknown, sessionId?: string): void {
    if (this.frameLogCapacity <= 0) return;
    const copy = clone(frame) as Record<string, unknown>;
    if (copy && typeof copy === "object" && "token" in copy) copy.token = "[redacted]";
    if (copy && typeof copy === "object" && "resumeToken" in copy) copy.resumeToken = "[redacted]";
    this.frameLogEntries.push({ ts: Date.now(), dir, ...(sessionId ? { sessionId } : {}), frame: copy });
    while (this.frameLogEntries.length > this.frameLogCapacity) this.frameLogEntries.shift();
  }

  /* ---------------- debug HTTP endpoint (dev only) ---------------- */

  /**
   * HTTP handler for the debug endpoint, for use with attach():
   * `if (await server.debugHandler()(req, res)) return;` — returns true
   * when the request was a debug route. Always false (404s nothing)
   * when debug is not enabled. listen() mounts it automatically.
   */
  debugHandler(): (req: IncomingMessage, res: ServerResponse) => Promise<boolean> {
    return async (req, res) => {
      if (!this.debugOpts) return false;
      const base = (this.debugOpts.path ?? "/__restless/debug").replace(/\/$/, "");
      let url: URL;
      try { url = new URL(req.url ?? "/", "http://localhost"); } catch { return false; }
      if (url.pathname !== base && !url.pathname.startsWith(base + "/")) return false;
      await this.handleDebug(req, res, url, base);
      return true;
    };
  }

  private async handleDebug(req: IncomingMessage, res: ServerResponse, url: URL, base: string): Promise<void> {
    const send = (status: number, body: unknown, type = "application/json") => {
      res.writeHead(status, { "content-type": type, "cache-control": "no-store" });
      res.end(type === "application/json" ? JSON.stringify(body) : String(body));
    };
    const fail = (status: number, code: string, message: string) =>
      send(status, { error: { code, message, status } });
    try {
      const token = this.debugOpts?.token;
      if (token) {
        const presented = req.headers["x-restless-debug-token"] ??
          (typeof req.headers.authorization === "string" && req.headers.authorization.startsWith("Bearer ")
            ? req.headers.authorization.slice(7) : undefined);
        const ok = typeof presented === "string" &&
          Buffer.from(presented).length === Buffer.from(token).length &&
          timingSafeEqual(Buffer.from(presented), Buffer.from(token));
        if (!ok) return fail(401, "unauthorized", "missing or invalid debug token");
      }
      const rest = url.pathname.slice(base.length).split("/").filter(Boolean).map(decodeURIComponent);
      const method = req.method ?? "GET";
      const ctx: HandlerContext = { user: this.debugOpts?.user ?? null, sessionId: "debug" };

      if (rest.length === 0 && method === "GET") {
        const reg = this.registry();
        return send(200, {
          ok: true, debug: true, protocol: PROTOCOL_VERSION,
          uptimeMs: Date.now() - this.startedAt,
          sessions: this.sessions.size,
          live: reg.live, actions: reg.actions,
          frameLogEntries: this.frameLogEntries.length,
          routes: [
            `GET ${base}`, `GET ${base}/queries/:name?args=<json>`,
            `POST ${base}/actions/:name`, `GET ${base}/frames`,
          ],
        });
      }
      if (rest.length === 1 && rest[0] === "frames" && method === "GET") {
        return send(200, this.exportFrameLog(), "application/x-ndjson");
      }
      if (rest.length === 2 && rest[0] === "queries") {
        if (method !== "GET") return fail(405, "method_not_allowed", "queries require GET");
        let args: unknown = {};
        const raw = url.searchParams.get("args");
        if (raw !== null) {
          try { args = JSON.parse(raw); } catch { return fail(400, "bad_request", "?args= must be valid JSON"); }
        }
        return send(200, { data: await this.query(rest[1], args, ctx) });
      }
      if (rest.length === 2 && rest[0] === "actions") {
        if (method !== "POST") return fail(405, "method_not_allowed", "actions require POST");
        const chunks: Buffer[] = [];
        let total = 0;
        for await (const chunk of req) {
          total += (chunk as Buffer).length;
          if (total > 1024 * 1024) return fail(413, "payload_too_large", "body exceeds 1 MiB");
          chunks.push(chunk as Buffer);
        }
        let body: unknown = {};
        const text = Buffer.concat(chunks).toString("utf8");
        if (text) {
          try { body = JSON.parse(text); } catch { return fail(400, "bad_request", "body is not valid JSON"); }
        }
        // Accept {args, idempotencyKey} or bare args.
        const wrapped = body && typeof body === "object" && "args" in (body as object);
        const args = wrapped ? (body as { args: unknown }).args : body;
        const idem = wrapped ? (body as { idempotencyKey?: string }).idempotencyKey : undefined;
        return send(200, { data: await this.act(rest[1], args ?? {}, ctx, idem) });
      }
      return fail(404, "not_found", `no such debug route: ${method} ${url.pathname}`);
    } catch (e) {
      if (e instanceof RestlessError) {
        const status = { unauthorized: 401, forbidden: 403, not_found: 404, bad_request: 400, conflict: 409, version: 400, internal: 500 }[e.code] ?? 500;
        return fail(status, e.code, e.message);
      }
      return fail(500, "internal", e instanceof Error ? e.message : "internal error");
    }
  }

  /* ---------------- programmatic access (bridge etc.) ---------------- */

  /** Run a live query directly (authorize still enforced). */
  async query(name: string, args: unknown = {}, ctx: HandlerContext = { user: null, sessionId: "programmatic" }): Promise<unknown> {
    const handler = this.liveHandlers.get(name);
    if (!handler) throw new RestlessError("not_found", `unknown live query "${name}"`);
    await this.checkAuthorize(handler, ctx, args);
    return clone((await handler.fn(clone(args), ctx)) ?? null);
  }

  /**
   * Run an action directly (authorize + optional idempotency dedupe
   * enforced), then publish diffs to live subscribers.
   */
  async runAction(
    name: string,
    args: unknown = {},
    ctx: HandlerContext = { user: null, sessionId: "programmatic" },
    idempotencyKey?: string,
  ): Promise<unknown> {
    const result = await this.executeAction(name, args, ctx, idempotencyKey);
    await this.publish();
    return result;
  }

  /** Alias matching the @geltraxgt/restless-bridge BridgeServer interface. */
  async act(
    name: string,
    args: unknown = {},
    ctx: HandlerContext = { user: null, sessionId: "programmatic" },
    idempotencyKey?: string,
  ): Promise<unknown> {
    return this.runAction(name, args, ctx, idempotencyKey);
  }

  /* ---------------- publish ---------------- */

  /**
   * Recompute live subscriptions and send diffs where state changed.
   * With no argument, all queries; with a query name, only that one;
   * with args, only subscriptions whose args deep-equal them.
   */
  async publish(query?: string, args?: unknown): Promise<void> {
    await this.publishLocal(query, args);
    await this.broadcastPublish(query, args);
  }

  /** Recompute only this node's subscriptions (no fan-out). */
  private async publishLocal(query?: string, args?: unknown): Promise<void> {
    const jobs: Promise<void>[] = [];
    for (const session of this.sessions.values()) {
      for (const sub of session.subscriptions.values()) {
        if (query !== undefined && sub.query !== query) continue;
        if (args !== undefined && !deepEqual(sub.args, args)) continue;
        jobs.push(this.recompute(session, sub));
      }
    }
    // Edge auto-publish (fix 4): known public variants refresh even
    // with zero subscribers, so the CDN copy never goes stale behind
    // an action/publish. Failures are recorded, never thrown into
    // the action path.
    const edgeJobs: Promise<unknown>[] = [];
    if (query !== undefined && args !== undefined && this.liveHandlers.get(query)?.public) {
      edgeJobs.push(this.refreshPublicVariant(query, args));
    } else {
      for (const variant of this.publicVariants.values()) {
        if (query !== undefined && variant.query !== query) continue;
        if (args !== undefined && !deepEqual(variant.args, args)) continue;
        edgeJobs.push(this.refreshPublicVariant(variant.query, variant.args));
      }
    }
    await Promise.all([
      ...jobs,
      ...edgeJobs.map((j) =>
        j.catch((e) => {
          this.lastEdgeError = e;
        }),
      ),
    ]);
  }

  /* ---------------- edge auto-publish (fix 4) ---------------- */

  /**
   * Publish one public variant to the edge now (registering it if
   * new) and return its snapshot info. Unlike the automatic paths,
   * errors surface to the caller. Returns undefined when the query
   * is not public or anonymous authorize rejects it.
   */
  async publishEdge(query: string, args: unknown = {}): Promise<EdgeSnapshotInfo | undefined> {
    return this.refreshPublicVariant(query, args ?? {});
  }

  /** Latest edge snapshot info for a variant, if published. */
  edgeSnapshot(query: string, args: unknown = {}): EdgeSnapshotInfo | undefined {
    const variant = this.publicVariants.get(variantKey(query, args ?? {}));
    if (!variant || !variant.hasData) return undefined;
    return {
      query: variant.query,
      args: clone(variant.args),
      seq: variant.seq,
      ...(variant.hash !== undefined ? { hash: variant.hash } : {}),
      ...(variant.url !== undefined ? { url: variant.url } : {}),
      data: clone(variant.data),
    };
  }

  private refreshPublicVariant(
    query: string,
    args: unknown,
  ): Promise<EdgeSnapshotInfo | undefined> {
    const handler = this.liveHandlers.get(query);
    if (!handler?.public) return Promise.resolve(undefined);
    const key = variantKey(query, args ?? {});
    let variant = this.publicVariants.get(key);
    if (!variant) {
      variant = {
        query,
        args: clone(args ?? {}),
        data: undefined,
        hasData: false,
        seq: 0,
        history: new Map(),
        chain: Promise.resolve(),
      };
      this.publicVariants.set(key, variant);
    }
    const run = async (): Promise<EdgeSnapshotInfo | undefined> => {
      const ctx: HandlerContext = { user: null, sessionId: "edge" };
      if (handler.authorize) {
        let ok = false;
        try {
          ok = await handler.authorize(ctx, clone(variant.args));
        } catch {
          ok = false;
        }
        if (!ok) return undefined; // not actually public; publish nothing
      }
      const data = clone((await handler.fn(clone(variant.args), ctx)) ?? null);
      if (variant.hasData && deepEqual(variant.data, data)) {
        return this.edgeSnapshot(query, variant.args);
      }
      const seq = ++this.edgeSeqCounter;
      let hash: string | undefined;
      let url: string | undefined;
      if (this.edgeHook) {
        const published = await this.edgeHook.publish(query, clone(variant.args), clone(data), { seq });
        hash = published.hash;
        url = published.url;
      }
      variant.data = data;
      variant.hasData = true;
      variant.seq = seq;
      variant.hash = hash;
      variant.url = url;
      variant.history.set(seq, clone(data));
      while (variant.history.size > this.edgeHistorySize) {
        const oldest = variant.history.keys().next().value as number;
        variant.history.delete(oldest);
      }
      return this.edgeSnapshot(query, variant.args);
    };
    const result = variant.chain.then(run, run);
    // Keep the chain alive without leaking rejections into it.
    variant.chain = result.catch(() => undefined);
    return result;
  }

  /** Tell other nodes to recompute. Fire-and-report: a pub/sub
   *  failure must not fail the action that already ran locally, so
   *  it goes to onStoreError instead of throwing. */
  private async broadcastPublish(query?: string, args?: unknown): Promise<void> {
    if (!this.stores.pubsub) return;
    try {
      await this.stores.pubsub.publish(
        this.pubsubChannel,
        JSON.stringify({
          v: 1,
          origin: this.nodeId,
          ...(query !== undefined ? { query } : {}),
          ...(args !== undefined ? { args } : {}),
        }),
      );
    } catch (e) {
      this.storeError(e, "pubsub.publish");
    }
  }

  private onRemotePublish(message: string): void {
    let notice: { origin?: unknown; query?: unknown; args?: unknown };
    try {
      notice = JSON.parse(message) as typeof notice;
    } catch {
      return; // foreign/malformed traffic on the channel: ignore
    }
    if (!notice || typeof notice !== "object") return;
    if (notice.origin === this.nodeId) return; // our own echo
    const query = typeof notice.query === "string" ? notice.query : undefined;
    // Notices without a query mean "everything"; args only ever
    // accompany a query (see publish()).
    void this.publishLocal(query, query === undefined ? undefined : notice.args)
      .catch((e) => this.storeError(e, "pubsub.recompute"));
  }

  private recompute(session: Session, sub: Subscription): Promise<void> {
    sub.chain = sub.chain.then(() => this.recomputeNow(session, sub));
    return sub.chain;
  }

  private async recomputeNow(session: Session, sub: Subscription): Promise<void> {
    const handler = this.liveHandlers.get(sub.query);
    if (!handler) return;
    let data: unknown;
    try {
      data = clone((await handler.fn(clone(sub.args), { user: session.user, sessionId: session.id })) ?? null);
    } catch {
      // A failing live query keeps its last state; the next publish
      // or action retries. Never take down the publisher.
      return;
    }
    // Subscription may have been removed while awaiting.
    if (session.subscriptions.get(sub.id) !== sub) return;
    sub.latest = data;
    sub.hasLatest = true;
    this.deliverDiff(session, sub);
  }

  /** Send (or coalesce / buffer) the diff from lastSent to latest. */
  private deliverDiff(session: Session, sub: Subscription): void {
    if (!sub.hasLatest) return;
    if (sub.hasSent && deepEqual(sub.lastSent, sub.latest)) {
      sub.hasPending = false;
      return;
    }
    const socket = session.socket;
    if (socket && socket.readyState === WebSocket.OPEN) {
      if (socket.bufferedAmount > this.hardBackpressureBytes) {
        // Hopelessly behind: drop the socket, keep the session.
        // The diff is buffered below via the disconnected path on
        // the next recompute; mark pending so resume replay covers
        // it by recomputing against lastSent at hello time.
        sub.pending = sub.latest;
        sub.hasPending = true;
        sub.pendingSince = Date.now();
        try { socket.close(1013, "backpressure"); } catch { /* ignore */ }
        return;
      }
      if (socket.bufferedAmount > this.backpressureBytes) {
        if (!sub.hasPending) sub.pendingSince = Date.now();
        sub.pending = sub.latest;
        sub.hasPending = true;
        this.scheduleCoalesceFlush(session);
        return;
      }
    }
    if (session.negotiated?.batch && socket && socket.readyState === WebSocket.OPEN) {
      this.enqueueSub(session, sub);
      return;
    }
    this.sendDiffNow(session, sub);
  }

  /** Assign seq (and rev on negotiated sessions) to a data frame. */
  private stamp<T extends SnapshotFrame | DiffFrame | AckFrame>(session: Session, frame: T): T {
    frame.seq = ++session.seq;
    if (session.negotiated) frame.rev = this.nextRev();
    else this.nextRev(); // keep rev a true server-wide clock
    return frame;
  }

  /**
   * Build the frame that brings the client from lastSent to the
   * subscription's latest state: normally a diff, but a snapshot
   * when the diff is bulk (nearly document-sized) and the session
   * negotiated bulkSnapshot — the snapshot is no larger, cheaper
   * to apply, and compresses at least as well. Returns null when
   * the client is already current. Updates lastSent.
   */
  private buildSubFrame(session: Session, sub: Subscription): SnapshotFrame | DiffFrame | null {
    const target = sub.hasLatest ? sub.latest : sub.pending;
    sub.hasPending = false;
    if (sub.hasSent && deepEqual(sub.lastSent, target)) return null;
    let frame: SnapshotFrame | DiffFrame;
    if (!sub.hasSent) {
      frame = {
        type: "snapshot", id: sub.id, query: sub.query,
        args: clone(sub.args), data: clone(target), seq: 0,
      };
    } else {
      const patch = diff(sub.lastSent, target);
      const diffFrame: DiffFrame = { type: "diff", id: sub.id, seq: 0, patch };
      frame = diffFrame;
      if (session.negotiated?.bulkSnapshot) {
        const diffBytes = JSON.stringify(diffFrame).length;
        if (diffBytes >= this.bulkSnapshotMinBytes) {
          const snapshotFrame: SnapshotFrame = {
            type: "snapshot", id: sub.id, query: sub.query,
            args: clone(sub.args), data: clone(target), seq: 0,
          };
          const snapshotBytes = JSON.stringify(snapshotFrame).length;
          if (diffBytes >= this.bulkSnapshotRatio * snapshotBytes) frame = snapshotFrame;
        }
      }
    }
    sub.lastSent = clone(target);
    sub.hasSent = true;
    return this.stamp(session, frame);
  }

  private sendDiffNow(session: Session, sub: Subscription): void {
    // Queued batch entries are older; they must land first or the
    // patch base for this diff would not match the client replica.
    this.flushBatch(session);
    const frame = this.buildSubFrame(session, sub);
    if (!frame) return;
    this.bufferFrame(session, frame);
    this.sendRaw(session, frame);
  }

  /* ---------------- batching (issue #16) ---------------- */

  private enqueueSub(session: Session, sub: Subscription): void {
    // Coalesce inside the window: one entry per subscription, and
    // the frame is built at flush time from lastSent to the then-
    // latest state, so intermediate states cost zero bytes.
    if (!session.batchQueue.some((e) => e.kind === "sub" && e.id === sub.id)) {
      const bytes = JSON.stringify(sub.latest ?? null).length;
      session.batchQueue.push({ kind: "sub", id: sub.id, bytes });
      session.batchBytes += bytes;
    }
    this.afterEnqueue(session);
  }

  /** Queue a snapshot/ack frame, or send it now if not batching. */
  private enqueueFrame(session: Session, frame: SnapshotFrame | AckFrame): void {
    const socket = session.socket;
    if (session.negotiated?.batch && socket && socket.readyState === WebSocket.OPEN) {
      const bytes = JSON.stringify(frame).length;
      session.batchQueue.push({ kind: "frame", frame, bytes });
      session.batchBytes += bytes;
      this.afterEnqueue(session);
      return;
    }
    this.flushBatch(session);
    this.stamp(session, frame);
    this.bufferFrame(session, frame);
    this.sendRaw(session, frame);
  }

  private afterEnqueue(session: Session): void {
    if (
      session.batchQueue.length >= this.maxBatchFrames ||
      session.batchBytes >= this.maxBatchBytes
    ) {
      this.flushBatch(session);
      return;
    }
    if (session.batchScheduled) return;
    session.batchScheduled = true;
    const windowMs = session.negotiated?.batchWindowMs ?? 0;
    if (windowMs <= 0) {
      queueMicrotask(() => {
        session.batchScheduled = false;
        this.flushBatch(session);
      });
    } else {
      session.batchTimer = setTimeout(() => {
        session.batchTimer = null;
        session.batchScheduled = false;
        this.flushBatch(session);
      }, windowMs);
      session.batchTimer.unref?.();
    }
  }

  /**
   * Send everything queued as one batch frame (or a single bare
   * frame when only one is queued — no wrapper overhead). Frames
   * are seq-stamped and buffered for resume at flush time, in
   * queue order. Safe to call when disconnected: frames are built
   * and buffered for replay, just not sent.
   */
  private flushBatch(session: Session): void {
    if (session.batchTimer) {
      clearTimeout(session.batchTimer);
      session.batchTimer = null;
    }
    session.batchScheduled = false;
    if (session.batchQueue.length === 0) return;
    const entries = session.batchQueue;
    session.batchQueue = [];
    session.batchBytes = 0;
    const frames: (SnapshotFrame | DiffFrame | AckFrame)[] = [];
    for (const entry of entries) {
      let frame: SnapshotFrame | DiffFrame | AckFrame | null;
      if (entry.kind === "sub") {
        const sub = session.subscriptions.get(entry.id);
        frame = sub ? this.buildSubFrame(session, sub) : null;
      } else {
        frame = this.stamp(session, entry.frame);
      }
      if (frame) {
        this.bufferFrame(session, frame);
        frames.push(frame);
      }
    }
    if (frames.length === 0) return;
    const payload: ServerFrame =
      frames.length === 1
        ? frames[0]
        : { type: "batch", seq: frames[frames.length - 1].seq, frames } satisfies BatchFrame;
    this.sendPayload(session, payload);
  }

  private scheduleCoalesceFlush(session: Session): void {
    if (session.coalesceTimer) return;
    const tick = () => {
      session.coalesceTimer = null;
      const socket = session.socket;
      if (!socket || socket.readyState !== WebSocket.OPEN) return;
      let stillPending = false;
      for (const sub of session.subscriptions.values()) {
        if (!sub.hasPending) continue;
        const waited = Date.now() - sub.pendingSince;
        if (socket.bufferedAmount <= this.backpressureBytes || waited >= this.coalesceMaxMs) {
          this.sendDiffNow(session, sub);
        } else {
          stillPending = true;
        }
      }
      if (stillPending) {
        session.coalesceTimer = setTimeout(tick, 10);
        session.coalesceTimer.unref?.();
      }
    };
    session.coalesceTimer = setTimeout(tick, 10);
    session.coalesceTimer.unref?.();
  }

  /* ---------------- transport ---------------- */

  /** Attach the WebSocket upgrade handler to an existing http server. */
  attach(httpServer: HttpServer, path: string = this.defaultPath): this {
    if (!this.wss) {
      this.wss = new WebSocketServer({ noServer: true });
      this.wss.on("connection", (socket) => this.onConnection(socket));
    }
    if (this.attachedTo.has(httpServer)) return this;
    this.attachedTo.add(httpServer);
    const wss = this.wss;
    httpServer.on("upgrade", (req: IncomingMessage, socket, head) => {
      let pathname: string;
      try {
        pathname = new URL(req.url ?? "/", "http://localhost").pathname;
      } catch {
        return;
      }
      if (pathname !== path) return; // not ours; leave for other handlers
      wss.handleUpgrade(req, socket, head, (ws) => {
        wss.emit("connection", ws, req);
      });
    });
    return this;
  }

  /** Start a standalone http+WS server. Port 0 picks a free port. */
  async listen(port: number, host?: string): Promise<{ port: number; close: () => Promise<void> }> {
    await this.ready();
    const debug = this.debugHandler();
    const httpServer = createServer((req, res) => {
      void (async () => {
        if (await debug(req, res)) return; // dev-only; no-op when disabled
        if (await this.handleBootstrap(req, res)) return;
        if (!res.headersSent) {
          res.writeHead(404, { "content-type": "text/plain" });
          res.end("restless: websocket endpoint is " + this.defaultPath + "\n");
        }
      })();
    });
    this.httpServer = httpServer;
    this.attach(httpServer);
    await new Promise<void>((resolve, reject) => {
      httpServer.once("error", reject);
      if (host) httpServer.listen(port, host, resolve);
      else httpServer.listen(port, resolve);
    });
    const address = httpServer.address();
    const actualPort = typeof address === "object" && address ? address.port : port;
    return { port: actualPort, close: () => this.close() };
  }

  /**
   * HTTP snapshot bootstrap (issue #15): POST <bootstrapPath> with
   * { token?, subscriptions: [{id, query, args}] } (or a Bearer
   * token). Returns snapshots with server-wide `rev`s so a client
   * can render before the socket finishes connecting and then
   * reconcile by rev. Served automatically by listen(); with
   * attach() call this first in your own request handler (returns
   * false when the path is not the bootstrap path), or use
   * bootstrapHandler() / expressAdapter(), which route it for you.
   * Responses are no-store (private, per-user data) and compressed
   * (br preferred over gzip, q-values honoured) above the
   * compression threshold when the client accepts it.
   */
  async handleBootstrap(req: IncomingMessage, res: ServerResponse): Promise<boolean> {
    let pathname: string;
    try {
      pathname = new URL(req.url ?? "/", "http://localhost").pathname;
    } catch {
      return false;
    }
    if (pathname !== this.bootstrapPath) return false;

    const cors: Record<string, string> =
      this.bootstrapCorsOrigin === false
        ? {}
        : {
            "access-control-allow-origin": this.bootstrapCorsOrigin,
            "access-control-allow-headers": "authorization, content-type",
            "access-control-allow-methods": "POST, OPTIONS",
          };
    const sendJson = (status: number, body: unknown): void => {
      const text = JSON.stringify(body);
      const headers: Record<string, string> = {
        "content-type": "application/json",
        "cache-control": "no-store",
        vary: "authorization, accept-encoding",
        ...cors,
      };
      const encoding = negotiateContentEncoding(req.headers["accept-encoding"]);
      if (encoding === null && status === 200) {
        // Client refused identity and everything we offer. Answer 406
        // (identity body: there is no encoding it would accept).
        const body406 = JSON.stringify({
          error: { code: "bad_request", message: "no acceptable content-encoding (offered: br, gzip, identity)" },
        });
        res.writeHead(406, { ...headers, "content-length": Buffer.byteLength(body406) });
        res.end(body406);
        return;
      }
      if (
        status === 200 &&
        encoding !== null &&
        encoding !== "identity" &&
        Number.isFinite(this.compressionThresholdBytes) &&
        this.compressionThresholdBytes >= 0 &&
        Buffer.byteLength(text) >= this.compressionThresholdBytes
      ) {
        const compressed =
          encoding === "br"
            ? brotliCompressSync(text, {
                params: { [zlibConstants.BROTLI_PARAM_QUALITY]: 5 },
              })
            : gzipSync(text, { level: 6 });
        if (compressed.length < Buffer.byteLength(text)) {
          res.writeHead(status, {
            ...headers,
            "content-encoding": encoding,
            "content-length": compressed.length,
          });
          res.end(compressed);
          return;
        }
      }
      res.writeHead(status, { ...headers, "content-length": Buffer.byteLength(text) });
      res.end(text);
    };

    if (req.method === "OPTIONS") {
      res.writeHead(204, cors);
      res.end();
      return true;
    }
    if (req.method !== "POST") {
      sendJson(405, { error: { code: "bad_request", message: "bootstrap requires POST" } });
      return true;
    }

    const chunks: Buffer[] = [];
    let bodyBytes = 0;
    let tooBig = false;
    for await (const chunk of req) {
      const buf = chunk as Buffer;
      bodyBytes += buf.length;
      if (bodyBytes > this.maxBootstrapBodyBytes) {
        tooBig = true;
        break;
      }
      chunks.push(buf);
    }
    const raw = Buffer.concat(chunks).toString("utf8");
    if (tooBig) {
      sendJson(413, { error: { code: "bad_request", message: "bootstrap body too large" } });
      return true;
    }
    let body: { token?: unknown; subscriptions?: unknown };
    try {
      body = JSON.parse(raw || "{}") as typeof body;
    } catch {
      sendJson(400, { error: { code: "bad_request", message: "bootstrap body must be JSON" } });
      return true;
    }
    if (!Array.isArray(body.subscriptions)) {
      sendJson(400, { error: { code: "bad_request", message: "bootstrap needs subscriptions[]" } });
      return true;
    }
    const bearer = /^Bearer\s+(.+)$/i.exec(String(req.headers.authorization ?? ""))?.[1];
    const token = bearer ?? (typeof body.token === "string" ? body.token : undefined);

    let user: unknown = null;
    if (this.authFn) {
      try {
        user = await this.authFn(token);
      } catch {
        user = null;
      }
      if (user === null || user === undefined || user === false) {
        sendJson(401, { error: { code: "unauthorized", message: "invalid or missing token" } });
        return true;
      }
    }

    const response: BootstrapResponse = { type: "bootstrap", rev: 0, snapshots: [], errors: [] };
    const subs = body.subscriptions as PiggybackSubscription[];
    for (const [index, sub] of subs.entries()) {
      if (!sub || typeof sub.id !== "string" || typeof sub.query !== "string") {
        response.errors.push({ type: "error", code: "bad_request", message: "subscription needs string id and query" });
        continue;
      }
      if (index >= this.maxSubscriptionsPerHello) {
        response.errors.push({ type: "error", id: sub.id, code: "bad_request", message: "too many subscriptions" });
        continue;
      }
      try {
        const data = await this.evaluateLive(sub.query, sub.args ?? {}, { user, sessionId: "bootstrap" });
        const rev = this.nextRev();
        response.snapshots.push({ id: sub.id, query: sub.query, args: clone(sub.args ?? {}), data, rev });
        response.rev = Math.max(response.rev, rev);
      } catch (e) {
        response.errors.push(this.toErrorFrame(sub.id, e));
      }
    }
    sendJson(200, response);
    return true;
  }

  /** Standalone http handler for the bootstrap endpoint (404 elsewhere). */
  bootstrapHandler(): (req: IncomingMessage, res: ServerResponse) => void {
    return (req, res) => {
      void this.handleBootstrap(req, res).then((handled) => {
        if (!handled && !res.headersSent) {
          res.writeHead(404, { "content-type": "text/plain" });
          res.end("not found\n");
        }
      });
    };
  }

  /** Authorize + evaluate a live query; throws RestlessError. */
  private async evaluateLive(query: string, args: unknown, ctx: HandlerContext): Promise<unknown> {
    const handler = this.liveHandlers.get(query);
    if (!handler) throw new RestlessError("not_found", `unknown live query "${query}"`);
    await this.checkAuthorize(handler, ctx, args);
    return clone((await handler.fn(clone(args ?? {}), ctx)) ?? null);
  }

  private toErrorFrame(id: string | undefined, e: unknown): ErrorFrame {
    return e instanceof RestlessError
      ? { type: "error", ...(id !== undefined ? { id } : {}), code: e.code, message: e.message }
      : { type: "error", ...(id !== undefined ? { id } : {}), code: "internal", message: e instanceof Error ? e.message : "internal error" };
  }

  async close(): Promise<void> {
    if (this.closed) return;
    this.closed = true;
    // Persist sessions so another node (or a restarted this node)
    // can resume them. Stores themselves are caller-owned and are
    // deliberately NOT closed here.
    await this.flushStores().catch((e) => this.storeError(e, "session.flush"));
    if (this.pubsubUnsubscribe) {
      const unsubscribe = this.pubsubUnsubscribe;
      this.pubsubUnsubscribe = null;
      await unsubscribe().catch((e) => this.storeError(e, "pubsub.unsubscribe"));
    }
    for (const session of this.sessions.values()) {
      if (session.coalesceTimer) clearTimeout(session.coalesceTimer);
      if (session.batchTimer) clearTimeout(session.batchTimer);
      if (session.expiryTimer) clearTimeout(session.expiryTimer);
      if (session.persistTimer) clearTimeout(session.persistTimer);
      try { session.socket?.close(1001, "server closing"); } catch { /* ignore */ }
    }
    this.sessions.clear();
    this.sessionsByToken.clear();
    if (this.wss) {
      const wss = this.wss;
      this.wss = null;
      await new Promise<void>((resolve) => wss.close(() => resolve()));
    }
    if (this.httpServer) {
      const hs = this.httpServer;
      this.httpServer = null;
      await new Promise<void>((resolve) => hs.close(() => resolve()));
    }
  }

  /* ---------------- connection handling ---------------- */

  private onConnection(socket: WebSocket): void {
    let session: Session | null = null;
    let helloDone = false;
    // Frames on one connection are handled strictly in arrival order,
    // so pipelined actions cannot overtake each other.
    let chain: Promise<void> = Promise.resolve();

    socket.on("message", (raw) => {
      chain = chain.then(async () => {
        let frame: ClientFrame;
        try {
          frame = parseClientFrame(JSON.parse(raw.toString()));
          this.recordFrame("in", frame, session?.id);
        } catch (e) {
          this.sendSocketError(socket, undefined, e);
          return;
        }
        try {
          if (frame.type === "hello") {
            if (helloDone) throw new RestlessError("bad_request", "duplicate hello");
            session = await this.handleHello(socket, frame);
            helloDone = session !== null;
            return;
          }
          if (!helloDone || !session) {
            throw new RestlessError("bad_request", "hello required before other frames");
          }
          await this.handleFrame(session, frame);
        } catch (e) {
          const id = "id" in frame ? frame.id : undefined;
          if (session) this.sendError(session, id, e);
          else this.sendSocketError(socket, id, e);
        }
      });
    });

    socket.on("close", () => {
      if (session && session.socket === socket) {
        session.socket = null;
        // Queued batch frames become replay-buffer frames so a
        // resume delivers them in seq order.
        this.flushBatch(session);
        this.persistSessionNow(session);
        this.scheduleExpiry(session);
      }
    });
    socket.on("error", () => { /* close follows */ });
  }

  private async handleHello(
    socket: WebSocket,
    frame: Extract<ClientFrame, { type: "hello" }>,
  ): Promise<Session | null> {
    if (frame.protocol !== PROTOCOL_VERSION) {
      this.sendSocketError(
        socket,
        undefined,
        new RestlessError("version", `unsupported protocol ${frame.protocol}, server speaks ${PROTOCOL_VERSION}`),
      );
      try { socket.close(4406, "protocol version"); } catch { /* ignore */ }
      return null;
    }

    let user: unknown = null;
    if (this.authFn) {
      try {
        user = await this.authFn(frame.token);
      } catch {
        user = null;
      }
      if (user === null || user === undefined || user === false) {
        this.sendSocketError(socket, undefined, new RestlessError("unauthorized", "invalid or missing token"));
        try { socket.close(4401, "unauthorized"); } catch { /* ignore */ }
        return null;
      }
    }

    // Resume? sessionId and/or the opaque resumeToken identify the
    // previous session; if both are sent they must agree.
    let existing: Session | undefined;
    if (frame.resumeToken) existing = this.sessionsByToken.get(frame.resumeToken);
    if (frame.sessionId) {
      const byId = this.sessions.get(frame.sessionId);
      if (existing && byId && existing !== byId) {
        this.sendSocketError(socket, undefined, new RestlessError("bad_request", "sessionId and resumeToken disagree"));
        try { socket.close(4400, "bad hello"); } catch { /* ignore */ }
        return null;
      }
      existing = existing ?? byId;
    }
    let session: Session | undefined;
    let resumed = false;
    if (!existing && frame.sessionId && this.stores.session) {
      // Created on another node (or before a restart): restore
      // seq + replay buffer + subscriptions from the shared store.
      try {
        const stored = await this.stores.session.get(frame.sessionId);
        if (stored) {
          if (
            frame.resumeToken && stored.resumeToken &&
            frame.resumeToken !== stored.resumeToken
          ) {
            this.sendSocketError(socket, undefined, new RestlessError("bad_request", "sessionId and resumeToken disagree"));
            try { socket.close(4400, "bad hello"); } catch { /* ignore */ }
            return null;
          }
          existing = this.materializeSession(stored);
        }
      } catch (e) {
        this.storeError(e, "session.get");
      }
    }
    // Security: a resume must prove it owns the session (resumeToken,
    // compared in constant time) and must be the same user. Otherwise
    // it silently becomes a fresh session — the old session is left
    // untouched (its socket is not closed, its buffer is not replayed).
    if (existing && !this.mayResume(existing, frame.resumeToken, user)) existing = undefined;
    if (existing && typeof frame.lastSeq === "number" && frame.lastSeq <= existing.seq) {
      const oldest = existing.buffer.length > 0 ? (existing.buffer[0] as { seq: number }).seq : existing.seq + 1;
      if (frame.lastSeq >= oldest - 1) {
        session = existing;
        resumed = true;
        this.sessions.set(session.id, session);
        this.sessionsByToken.set(session.resumeToken, session);
      }
    }

    if (!session) {
      // Fresh session (also when resume was impossible: client
      // re-subscribes and gets fresh snapshots).
      session = {
        id: randomUUID(),
        resumeToken: randomUUID(),
        user,
        seq: 0,
        buffer: [],
        subscriptions: new Map(),
        socket: null,
        coalesceTimer: null,
        expiryTimer: null,
        negotiated: null,
        batchQueue: [],
        batchBytes: 0,
        batchTimer: null,
        batchScheduled: false,
        persistTimer: null,
      };
      this.sessions.set(session.id, session);
      this.sessionsByToken.set(session.resumeToken, session);
    }

    if (session.expiryTimer) {
      clearTimeout(session.expiryTimer);
      session.expiryTimer = null;
    }
    if (session.socket && session.socket !== socket && session.socket.readyState === WebSocket.OPEN) {
      try { session.socket.close(4409, "session resumed elsewhere"); } catch { /* ignore */ }
    }
    session.user = user;
    // Flush anything queued/coalesced under the previous connection
    // into the ring buffer first (socket not yet attached, so frames
    // are buffered, not sent): welcome.seq covers them and replay
    // includes them in order, before any piggyback snapshots.
    session.socket = null;
    this.flushBatch(session);
    if (resumed) {
      for (const sub of session.subscriptions.values()) {
        if (sub.hasPending) this.sendDiffNow(session, sub);
      }
    }
    session.negotiated = this.negotiate(frame.capabilities);

    // Piggybacked subscriptions (issue #15): establish them during
    // hello so their snapshots ride inside the first server frame.
    // On a resumed session, an unchanged existing subscription
    // needs no snapshot — replay covers it. Failures are reported
    // per-subscription in the welcome, never failing the hello.
    const snapshots: SnapshotFrame[] = [];
    const diffs: DiffFrame[] = [];
    const subscriptionErrors: ErrorFrame[] = [];
    const snapshottedIds = new Set<string>();
    if (frame.subscriptions) {
      const deduped = new Map<string, PiggybackSubscription>();
      for (const sub of frame.subscriptions) deduped.set(sub.id, sub); // last wins
      let index = 0;
      for (const piggy of deduped.values()) {
        index++;
        if (index > this.maxSubscriptionsPerHello) {
          subscriptionErrors.push({
            type: "error", id: piggy.id, code: "bad_request",
            message: "too many piggybacked subscriptions",
          });
          continue;
        }
        const current = session.subscriptions.get(piggy.id);
        if (
          resumed && current && piggy.bootSeq === undefined &&
          current.query === piggy.query &&
          deepEqual(current.args, piggy.args ?? {})
        ) {
          continue;
        }
        try {
          const data = await this.evaluateLive(piggy.query, piggy.args ?? {}, {
            user: session.user, sessionId: session.id,
          });
          // Fix 4: a public piggybacked subscription learns/refreshes
          // its edge variant, same as subscribe. Failure never
          // blocks the hello.
          const handler = this.liveHandlers.get(piggy.query);
          if (handler?.public) {
            try {
              await this.refreshPublicVariant(piggy.query, piggy.args ?? {});
            } catch (e) {
              this.lastEdgeError = e;
            }
          }
          const sub: Subscription = {
            id: piggy.id,
            query: piggy.query,
            args: clone(piggy.args ?? {}),
            latest: data,
            hasLatest: true,
            lastSent: clone(data),
            hasSent: true,
            pending: undefined,
            hasPending: false,
            pendingSince: 0,
            chain: Promise.resolve(),
          };
          session.subscriptions.set(piggy.id, sub);
          // Fix 4 boot catchup inside welcome: client already holds
          // the edge snapshot at bootSeq; answer with the exact diff
          // when that state is still in history.
          const variant =
            handler?.public && piggy.bootSeq !== undefined
              ? this.publicVariants.get(variantKey(piggy.query, piggy.args ?? {}))
              : undefined;
          if (variant && piggy.bootSeq !== undefined && variant.history.has(piggy.bootSeq)) {
            const diffFrame: DiffFrame = {
              type: "diff",
              id: piggy.id,
              seq: 0, // stamped below
              patch: diff(clone(variant.history.get(piggy.bootSeq)), clone(data)),
            };
            this.stamp(session, diffFrame);
            this.bufferFrame(session, diffFrame);
            diffs.push(diffFrame);
            snapshottedIds.add(piggy.id);
            continue;
          }
          const snapshot: SnapshotFrame = {
            type: "snapshot", id: piggy.id, query: piggy.query,
            args: clone(piggy.args ?? {}), data: clone(data), seq: 0,
          };
          this.stamp(session, snapshot);
          this.bufferFrame(session, snapshot);
          snapshots.push(snapshot);
          snapshottedIds.add(piggy.id);
        } catch (e) {
          subscriptionErrors.push(this.toErrorFrame(piggy.id, e));
        }
      }
    }

    session.socket = socket;
    const extended =
      frame.capabilities !== undefined ||
      frame.subscriptions !== undefined ||
      frame.resumeToken !== undefined;
    const welcome: WelcomeFrame = {
      type: "welcome",
      sessionId: session.id,
      seq: session.seq,
      resumed,
      // Old hello -> original exact welcome shape (plus
      // edgeSnapshotUrl when an edge publisher is configured).
      // Extended hello -> resume token, negotiated capabilities,
      // and the piggyback snapshots/diffs/errors in this first frame.
      ...(extended ? { resumeToken: session.resumeToken } : {}),
      ...(session.negotiated ? { capabilities: session.negotiated } : {}),
      ...(frame.subscriptions !== undefined ? { snapshots } : {}),
      ...(diffs.length > 0 ? { diffs } : {}),
      ...(subscriptionErrors.length > 0 ? { subscriptionErrors } : {}),
      ...(session.negotiated && snapshots.length + diffs.length > 0
        ? {
            rev: Math.max(
              ...snapshots.map((snap) => snap.rev ?? 0),
              ...diffs.map((diffFrame) => diffFrame.rev ?? 0),
            ),
          }
        : {}),
      // Additive (fix 4): advertise where public snapshots live.
      ...(this.edgeSnapshotUrlTemplate !== undefined
        ? { edgeSnapshotUrl: this.edgeSnapshotUrlTemplate }
        : {}),
    };
    this.sendPayload(session, welcome);

    if (resumed && typeof frame.lastSeq === "number") {
      // Replay missed frames, except snapshot/diff frames for
      // subscriptions just re-snapshotted in the welcome (their
      // patch base no longer matches the client's replica).
      const replay = session.buffer.filter((buffered) => {
        if ((buffered as { seq: number }).seq <= (frame.lastSeq as number)) return false;
        if (
          (buffered.type === "snapshot" || buffered.type === "diff") &&
          snapshottedIds.has(buffered.id)
        ) return false;
        return true;
      });
      // Replay stays frame-by-frame (each still compressible when
      // large) so clients observe intermediate states in order,
      // exactly as before batching existed.
      for (const buffered of replay) this.sendRaw(session, buffered);
    }
    this.persistSessionNow(session);
    return session;
  }

  /** Rebuild a live Session from its stored form. Socket/timers
   *  start empty; subscription diffs resume from `lastSent`. */
  private materializeSession(stored: StoredSession): Session | undefined {
    if (
      typeof stored.id !== "string" ||
      typeof stored.seq !== "number" ||
      !Array.isArray(stored.buffer) ||
      !Array.isArray(stored.subscriptions)
    ) {
      return undefined; // corrupt/foreign record: fall back to fresh
    }
    const subscriptions = new Map<string, Subscription>();
    for (const sub of stored.subscriptions) {
      if (!sub || typeof sub.id !== "string" || typeof sub.query !== "string") continue;
      subscriptions.set(sub.id, {
        id: sub.id,
        query: sub.query,
        args: clone(sub.args ?? {}),
        latest: clone(sub.lastSent),
        hasLatest: sub.hasSent === true,
        lastSent: clone(sub.lastSent),
        hasSent: sub.hasSent === true,
        pending: undefined,
        hasPending: false,
        pendingSince: 0,
        chain: Promise.resolve(),
      });
    }
    return {
      id: stored.id,
      resumeToken: stored.resumeToken ?? randomUUID(),
      user: stored.user ?? null,
      seq: stored.seq,
      buffer: clone(stored.buffer),
      subscriptions,
      socket: null,
      coalesceTimer: null,
      expiryTimer: null,
      negotiated: null,
      batchQueue: [],
      batchBytes: 0,
      batchTimer: null,
      batchScheduled: false,
      persistTimer: null,
    };
  }

  /* ---------------- session persistence ---------------- */

  /** Debounced persist: a burst of diffs becomes one store write.
   *  The crash window this opens is safe — a store record behind
   *  the client's lastSeq simply fails the resume check and the
   *  client re-subscribes for fresh snapshots. */
  private schedulePersist(session: Session): void {
    if (!this.stores.session || session.persistTimer) return;
    session.persistTimer = setTimeout(() => {
      session.persistTimer = null;
      this.persistSessionNow(session);
    }, 5);
    session.persistTimer.unref?.();
  }

  private persistSessionNow(session: Session): void {
    const store = this.stores.session;
    if (!store) return;
    if (session.persistTimer) {
      clearTimeout(session.persistTimer);
      session.persistTimer = null;
    }
    let record: StoredSession;
    try {
      record = {
        id: session.id,
        resumeToken: session.resumeToken,
        user: clone(session.user ?? null),
        seq: session.seq,
        buffer: clone(session.buffer),
        subscriptions: [...session.subscriptions.values()].map((sub) => ({
          id: sub.id,
          query: sub.query,
          args: clone(sub.args ?? {}),
          lastSent: clone(sub.lastSent),
          hasSent: sub.hasSent,
        })),
        ownerNode: this.nodeId,
        updatedAt: Date.now(),
      };
    } catch (e) {
      // e.g. a non-JSON-serialisable auth user: session stays local.
      this.storeError(e, "session.serialize");
      return;
    }
    const write = store
      .set(record, this.sessionTtlMs)
      .catch((e) => this.storeError(e, "session.set"));
    this.pendingPersists.add(write);
    void write.finally(() => this.pendingPersists.delete(write));
  }

  private async handleFrame(session: Session, frame: ClientFrame): Promise<void> {
    switch (frame.type) {
      case "ping": {
        this.schedulePersist(session);
        this.sendRaw(session, { type: "pong", t: frame.t });
        return;
      }
      case "subscribe": {
        const ctx = { user: session.user, sessionId: session.id };
        const data = await this.evaluateLive(frame.query, frame.args ?? {}, ctx);
        const handler = this.liveHandlers.get(frame.query);
        // Fix 4: a public subscription learns/refreshes its edge
        // variant (so the CDN copy is current and boot history covers
        // this state). Auto-publish failure never blocks subscribing.
        if (handler?.public) {
          try {
            await this.refreshPublicVariant(frame.query, frame.args ?? {});
          } catch (e) {
            this.lastEdgeError = e;
          }
        }
        const sub: Subscription = {
          id: frame.id,
          query: frame.query,
          args: clone(frame.args ?? {}),
          latest: data,
          hasLatest: true,
          lastSent: clone(data),
          hasSent: true,
          pending: undefined,
          hasPending: false,
          pendingSince: 0,
          chain: Promise.resolve(),
        };
        session.subscriptions.set(frame.id, sub);
        // Fix 4 boot catchup: the client already holds the edge
        // snapshot at bootSeq; if that state is still in history,
        // answer with the exact diff to current instead of a full
        // snapshot (empty patch when already current).
        const variant =
          handler?.public && frame.bootSeq !== undefined
            ? this.publicVariants.get(variantKey(frame.query, frame.args ?? {}))
            : undefined;
        if (variant && frame.bootSeq !== undefined && variant.history.has(frame.bootSeq)) {
          const frameOut: DiffFrame = {
            type: "diff",
            id: frame.id,
            seq: 0, // stamped below (seq + rev when negotiated)
            patch: diff(clone(variant.history.get(frame.bootSeq)), clone(data)),
          };
          this.stamp(session, frameOut);
          this.bufferFrame(session, frameOut);
          this.sendRaw(session, frameOut);
          return;
        }
        const snapshot: SnapshotFrame = {
          type: "snapshot",
          id: frame.id,
          query: frame.query,
          args: clone(frame.args ?? {}),
          data: clone(data),
          seq: 0, // stamped at send/flush time
        };
        this.enqueueFrame(session, snapshot);
        return;
      }
      case "unsubscribe": {
        session.subscriptions.delete(frame.id);
        session.batchQueue = session.batchQueue.filter((entry) => {
          const drop =
            (entry.kind === "sub" && entry.id === frame.id) ||
            (entry.kind === "frame" && entry.frame.type === "snapshot" && entry.frame.id === frame.id);
          if (drop) session.batchBytes -= entry.bytes;
          return !drop;
        });
        this.schedulePersist(session);
        return;
      }
      case "action": {
        const ctx = { user: session.user, sessionId: session.id };
        let result: unknown;
        try {
          result = await this.executeAction(frame.name, frame.args ?? {}, ctx, frame.idempotencyKey);
        } catch (e) {
          this.sendError(session, frame.id, e);
          return;
        }
        // Diffs before ack: by the time the actor's promise resolves,
        // its replica already reflects the action.
        await this.publish();
        const ack: AckFrame = { type: "ack", id: frame.id, result: clone(result), seq: 0 };
        // Queued after the diffs publish() enqueued, so a batch
        // preserves diff-before-ack ordering.
        this.enqueueFrame(session, ack);
        return;
      }
      case "hello":
        throw new RestlessError("bad_request", "duplicate hello");
    }
  }

  private async checkAuthorize(handler: Handler, ctx: HandlerContext, args: unknown): Promise<void> {
    if (!handler.authorize) return;
    let ok: boolean;
    try {
      ok = await handler.authorize(ctx, clone(args ?? {}));
    } catch (e) {
      if (e instanceof RestlessError) throw e;
      throw new RestlessError("forbidden", e instanceof Error ? e.message : "forbidden");
    }
    if (!ok) throw new RestlessError("forbidden", "not allowed");
  }

  private idempotencyScope(ctx: HandlerContext, name: string, key: string): string {
    const user = ctx.user as { id?: unknown; sub?: unknown } | null;
    const userId =
      user && typeof user === "object" && (user.id !== undefined || user.sub !== undefined)
        ? String(user.id ?? user.sub)
        : ctx.sessionId;
    return `${userId}\n${name}\n${key}`;
  }

  private async executeAction(
    name: string,
    args: unknown,
    ctx: HandlerContext,
    idempotencyKey?: string,
  ): Promise<unknown> {
    const handler = this.actionHandlers.get(name);
    if (!handler) throw new RestlessError("not_found", `unknown action "${name}"`);
    await this.checkAuthorize(handler, ctx, args);

    const run = async (): Promise<unknown> => {
      try {
        return clone((await handler.fn(clone(args ?? {}), ctx)) ?? null);
      } catch (e) {
        if (e instanceof RestlessError) throw e;
        throw new RestlessError("internal", e instanceof Error ? e.message : "action failed");
      }
    };

    if (!idempotencyKey) return run();

    const scope = this.idempotencyScope(ctx, name, idempotencyKey);
    if (this.stores.idempotency) {
      return this.executeActionShared(scope, run);
    }
    const existing = this.idempotency.get(scope);
    if (existing) {
      // Duplicate (settled or still in flight): original result,
      // handler not re-run.
      return clone(await existing.promise);
    }
    const entry: IdempotencyEntry = { promise: run(), settled: false };
    this.idempotency.set(scope, entry);
    // Bounded cache: evict oldest first.
    while (this.idempotency.size > this.idempotencyCacheSize) {
      const oldest = this.idempotency.keys().next().value as string;
      this.idempotency.delete(oldest);
    }
    try {
      entry.result = await entry.promise;
      entry.settled = true;
      return clone(entry.result);
    } catch (e) {
      // Failures are not cached: a retry with the same key may succeed.
      if (this.idempotency.get(scope) === entry) this.idempotency.delete(scope);
      throw e;
    }
  }

  /**
   * Cross-node idempotency: atomically claim the scope in the
   * shared store, run once, record the result. Duplicates on any
   * node wait for / return the original result; a failed handler
   * releases the claim so a retry may succeed (same semantics as
   * the built-in cache). Claim/read store failures propagate —
   * failing closed beats running a mutation twice.
   */
  private async executeActionShared(
    scope: string,
    run: () => Promise<unknown>,
  ): Promise<unknown> {
    const store = this.stores.idempotency as NonNullable<RestlessStores["idempotency"]>;
    const owner = `${this.nodeId}:${randomUUID()}`;
    // A live owner may legitimately run for the whole pending TTL;
    // allow that plus a full TTL of grace for its claim to expire
    // (crashed owner) before giving up.
    const deadline = Date.now() + this.idempotencyPendingTtlMs * 2 + this.idempotencyPollMs;
    for (;;) {
      if (await store.tryClaim(scope, owner, this.idempotencyPendingTtlMs)) {
        let result: unknown;
        try {
          result = await run();
        } catch (e) {
          await store.release(scope, owner).catch((err) => this.storeError(err, "idempotency.release"));
          throw e;
        }
        await store
          .complete(scope, clone(result), this.idempotencyTtlMs)
          .catch((err) => this.storeError(err, "idempotency.complete"));
        return clone(result);
      }
      const record = await store.get(scope);
      if (record?.state === "done") return clone(record.result);
      if (record === null) continue; // released or expired: retry the claim
      if (Date.now() >= deadline) {
        throw new RestlessError(
          "conflict",
          "an action with this idempotency key is still in progress on another node",
        );
      }
      await new Promise((resolve) => setTimeout(resolve, this.idempotencyPollMs));
    }
  }

  /* ---------------- sending helpers ---------------- */

  private bufferFrame(session: Session, frame: ServerFrame): void {
    session.buffer.push(frame);
    while (session.buffer.length > this.resumeBufferSize) session.buffer.shift();
    this.schedulePersist(session);
  }

  private sendRaw(session: Session, frame: ServerFrame): void {
    if (
      frame.type === "welcome" || frame.type === "snapshot" ||
      frame.type === "diff" || frame.type === "ack" || frame.type === "batch"
    ) {
      this.sendPayload(session, frame); // records the logical frame
      return;
    }
    this.recordFrame("out", frame, session.id);
    const socket = session.socket;
    if (socket && socket.readyState === WebSocket.OPEN) {
      socket.send(JSON.stringify(frame));
    }
    // Disconnected: data frames are already in the ring buffer for
    // resume replay; error/pong are simply dropped.
  }

  /**
   * Send one data frame, zlib-compressing it into a `compressed`
   * frame when the session negotiated compression, the payload is
   * at/above the threshold, and the result is actually smaller.
   */
  private sendPayload(session: Session, frame: ServerFrame): void {
    // Frame log sees the logical frame (batch as one entry with its
    // inner frames; compressed payloads logged uncompressed).
    this.recordFrame("out", frame, session.id);
    const socket = session.socket;
    if (!socket || socket.readyState !== WebSocket.OPEN) return;
    const text = JSON.stringify(frame);
    if (
      session.negotiated?.compression === "zlib" &&
      Buffer.byteLength(text) >= this.compressionThresholdBytes &&
      "seq" in frame
    ) {
      const compressed: CompressedFrame = {
        type: "compressed",
        seq: frame.seq,
        encoding: "zlib",
        data: encodeBase64(deflateSync(text)),
      };
      const compressedText = JSON.stringify(compressed);
      if (compressedText.length < text.length) {
        socket.send(compressedText);
        return;
      }
    }
    socket.send(text);
  }

  private sendError(session: Session, id: string | undefined, e: unknown): void {
    this.flushBatch(session); // errors must not overtake queued data
    this.sendRaw(session, this.toErrorFrame(id, e));
  }

  private sendSocketError(socket: WebSocket, id: string | undefined, e: unknown): void {
    const frame: ErrorFrame =
      e instanceof RestlessError
        ? { type: "error", ...(id !== undefined ? { id } : {}), code: e.code, message: e.message }
        : { type: "error", ...(id !== undefined ? { id } : {}), code: "internal", message: e instanceof Error ? e.message : "internal error" };
    this.recordFrame("out", frame);
    if (socket.readyState === WebSocket.OPEN) socket.send(JSON.stringify(frame));
  }

  private mayResume(existing: Session, token: string | undefined, user: unknown): boolean {
    if (token === undefined) {
      if (!this.allowLegacyIdResume) return false;
    } else {
      const a = Buffer.from(token);
      const b = Buffer.from(existing.resumeToken);
      if (a.length !== b.length || !timingSafeEqual(a, b)) return false;
    }
    return deepEqual(userKey(existing.user), userKey(user));
  }

  private scheduleExpiry(session: Session): void {
    if (session.expiryTimer) clearTimeout(session.expiryTimer);
    session.expiryTimer = setTimeout(() => {
      if (session.socket) return;
      this.sessions.delete(session.id);
      if (this.sessionsByToken.get(session.resumeToken) === session) {
        this.sessionsByToken.delete(session.resumeToken);
      }
      const store = this.stores.session;
      if (!store) return;
      // Only delete the shared record if this node still owns it —
      // another node may have resumed the session in the meantime.
      void store
        .get(session.id)
        .then((stored) => {
          if (stored && (stored.ownerNode === undefined || stored.ownerNode === this.nodeId)) {
            return store.delete(session.id);
          }
          return undefined;
        })
        .catch((e) => this.storeError(e, "session.delete"));
    }, this.sessionTtlMs);
    session.expiryTimer.unref?.();
  }
}

export function createRestlessServer(options: RestlessServerOptions = {}): RestlessServer {
  return new RestlessServer(options);
}

/* ------------------------------------------------------------------ */
/* Framework adapters (thin wrappers, no express/fastify deps)         */
/* ------------------------------------------------------------------ */

type Middleware = (req: IncomingMessage & { socket: { server?: HttpServer } }, res: unknown, next?: () => void) => void;

/**
 * Express: `app.use(expressAdapter(server))` — the middleware lazily
 * attaches the upgrade handler to the underlying http server on the
 * first request, then passes through. (Express middleware cannot see
 * upgrade requests, so attaching to `req.socket.server` is the hook.)
 * If you have the http server yourself, `server.attach(httpServer)`
 * is equivalent and more explicit.
 */
export function expressAdapter(server: RestlessServer, path?: string): Middleware {
  let attached = false;
  return (req, res, next) => {
    // Bootstrap is plain HTTP, so express middleware can serve it.
    const httpRes = res as ServerResponse | undefined;
    if (httpRes && typeof httpRes.writeHead === "function" && typeof httpRes.end === "function") {
      void server.handleBootstrap(req, httpRes).then(
        (handled) => { if (!handled) next?.(); },
        () => next?.(),
      );
      // Still fall through to attach logic below on first request.
    } else {
      next?.();
    }
    const httpServer = (req.socket as { server?: HttpServer } | undefined)?.server;
    if (!attached && httpServer) {
      server.attach(httpServer, path);
      attached = true;
    }
  };
}

type FastifyPlugin = (
  instance: { server: HttpServer },
  opts: unknown,
  done?: (err?: Error) => void,
) => Promise<void> | void;

/**
 * Fastify: `fastify.register(fastifyAdapter(server))` — attaches the
 * upgrade handler to fastify's underlying http server.
 */
export function fastifyAdapter(server: RestlessServer, path?: string): FastifyPlugin {
  return (instance, _opts, done) => {
    server.attach(instance.server, path);
    if (done) {
      done();
      return;
    }
    return Promise.resolve();
  };
}

/** Stable identity of an auth result for resume checks: id, else sub, else the whole value. */
function userKey(user: unknown): unknown {
  if (user && typeof user === "object") {
    const u = user as { id?: unknown; sub?: unknown };
    if (u.id !== undefined) return u.id;
    if (u.sub !== undefined) return u.sub;
  }
  return user ?? null;
}
