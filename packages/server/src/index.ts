/**
 * @restless/server — live queries + actions over one WebSocket.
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
 * - Multi-node (opt-in): pass shared `stores` (session /
 *   idempotency / pubsub — see ./stores.ts and
 *   `@restless/server/redis`) and every node fans publish notices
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
 */

import { createServer, type IncomingMessage, type Server as HttpServer } from "node:http";
import { randomUUID } from "node:crypto";
import { WebSocketServer, WebSocket } from "ws";
import {
  PROTOCOL_VERSION,
  RestlessError,
  clone,
  deepEqual,
  diff,
  parseClientFrame,
  type AckFrame,
  type ClientFrame,
  type DiffFrame,
  type ErrorFrame,
  type ServerFrame,
  type SnapshotFrame,
  type WelcomeFrame,
} from "@restless/protocol";

export { RestlessError } from "@restless/protocol";
export type { RestlessErrorCode } from "@restless/protocol";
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
  /** bufferedAmount above which diffs coalesce. Default 1 MiB. */
  backpressureBytes?: number;
  /** bufferedAmount above which the socket is closed (1013). Default 16 MiB. */
  hardBackpressureBytes?: number;
  /** Longest a coalesced diff may wait for drain. Default 1000 ms. */
  coalesceMaxMs?: number;
  /** Default upgrade path for attach()/listen(). Default "/restless". */
  path?: string;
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

interface Session {
  id: string;
  user: unknown;
  seq: number;
  buffer: ServerFrame[]; // data frames with seq, oldest first
  subscriptions: Map<string, Subscription>;
  socket: WebSocket | null;
  coalesceTimer: ReturnType<typeof setTimeout> | null;
  expiryTimer: ReturnType<typeof setTimeout> | null;
  persistTimer: ReturnType<typeof setTimeout> | null;
}

interface Handler {
  fn: (args: unknown, ctx: HandlerContext) => unknown;
  authorize?: AuthorizeFn;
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
  private idempotency = new Map<string, IdempotencyEntry>();
  private wss: WebSocketServer | null = null;
  private httpServer: HttpServer | null = null;
  private attachedTo = new WeakSet<HttpServer>();
  private closed = false;

  private readonly authFn?: RestlessServerOptions["auth"];
  private readonly resumeBufferSize: number;
  private readonly idempotencyCacheSize: number;
  private readonly sessionTtlMs: number;
  private readonly backpressureBytes: number;
  private readonly hardBackpressureBytes: number;
  private readonly coalesceMaxMs: number;
  private readonly defaultPath: string;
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

  constructor(options: RestlessServerOptions = {}) {
    this.authFn = options.auth;
    this.resumeBufferSize = options.resumeBufferSize ?? 1000;
    this.idempotencyCacheSize = options.idempotencyCacheSize ?? 1000;
    this.sessionTtlMs = options.sessionTtlMs ?? 10 * 60 * 1000;
    this.backpressureBytes = options.backpressureBytes ?? 1024 * 1024;
    this.hardBackpressureBytes = options.hardBackpressureBytes ?? 16 * 1024 * 1024;
    this.coalesceMaxMs = options.coalesceMaxMs ?? 1000;
    this.defaultPath = options.path ?? DEFAULT_PATH;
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
    this.liveHandlers.set(name, { fn: fn as Handler["fn"], authorize: opts.authorize });
    return this;
  }

  action<A = never>(name: string, fn: (args: A, ctx: HandlerContext) => unknown, opts: HandlerOptions = {}): this {
    if (this.actionHandlers.has(name)) throw new Error(`action "${name}" already registered`);
    this.actionHandlers.set(name, { fn: fn as Handler["fn"], authorize: opts.authorize });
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

  /** Alias matching the @restless/bridge BridgeServer interface. */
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
    await Promise.all(jobs);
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
    this.sendDiffNow(session, sub);
  }

  private sendDiffNow(session: Session, sub: Subscription): void {
    const target = sub.hasLatest ? sub.latest : sub.pending;
    sub.hasPending = false;
    if (sub.hasSent && deepEqual(sub.lastSent, target)) return;
    const patch = sub.hasSent ? diff(sub.lastSent, target) : diff(undefined, target);
    const frame: DiffFrame = { type: "diff", id: sub.id, seq: ++session.seq, patch };
    sub.lastSent = clone(target);
    sub.hasSent = true;
    this.bufferFrame(session, frame);
    this.sendRaw(session, frame);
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
    const httpServer = createServer((_req, res) => {
      res.writeHead(404, { "content-type": "text/plain" });
      res.end("restless: websocket endpoint is " + this.defaultPath + "\n");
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
      if (session.expiryTimer) clearTimeout(session.expiryTimer);
      if (session.persistTimer) clearTimeout(session.persistTimer);
      try { session.socket?.close(1001, "server closing"); } catch { /* ignore */ }
    }
    this.sessions.clear();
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

    // Resume?
    let session: Session | undefined;
    let resumed = false;
    if (frame.sessionId && typeof frame.lastSeq === "number") {
      let existing = this.sessions.get(frame.sessionId);
      if (!existing && this.stores.session) {
        // Created on another node (or before a restart): restore
        // seq + replay buffer + subscriptions from the shared store.
        try {
          const stored = await this.stores.session.get(frame.sessionId);
          if (stored) existing = this.materializeSession(stored);
        } catch (e) {
          this.storeError(e, "session.get");
        }
      }
      if (existing && frame.lastSeq <= existing.seq) {
        const oldest = existing.buffer.length > 0 ? (existing.buffer[0] as { seq: number }).seq : existing.seq + 1;
        if (frame.lastSeq >= oldest - 1) {
          session = existing;
          resumed = true;
          this.sessions.set(session.id, session);
        }
      }
    }

    if (!session) {
      // Fresh session (also when resume was impossible: client
      // re-subscribes and gets fresh snapshots).
      session = {
        id: randomUUID(),
        user,
        seq: 0,
        buffer: [],
        subscriptions: new Map(),
        socket: null,
        coalesceTimer: null,
        expiryTimer: null,
        persistTimer: null,
      };
      this.sessions.set(session.id, session);
    }

    if (session.expiryTimer) {
      clearTimeout(session.expiryTimer);
      session.expiryTimer = null;
    }
    if (session.socket && session.socket !== socket && session.socket.readyState === WebSocket.OPEN) {
      try { session.socket.close(4409, "session resumed elsewhere"); } catch { /* ignore */ }
    }
    session.user = user;
    if (resumed) {
      // Flush coalesced-but-unsent diffs into the ring buffer first
      // (socket not yet attached, so they are buffered, not sent),
      // so welcome.seq covers them and replay includes them in order.
      session.socket = null;
      for (const sub of session.subscriptions.values()) {
        if (sub.hasPending) this.sendDiffNow(session, sub);
      }
    }
    session.socket = socket;

    const welcome: WelcomeFrame = {
      type: "welcome",
      sessionId: session.id,
      seq: session.seq,
      resumed,
    };
    socket.send(JSON.stringify(welcome));

    if (resumed && typeof frame.lastSeq === "number") {
      for (const buffered of session.buffer) {
        if ((buffered as { seq: number }).seq > (frame.lastSeq as number)) {
          socket.send(JSON.stringify(buffered));
        }
      }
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
      user: stored.user ?? null,
      seq: stored.seq,
      buffer: clone(stored.buffer),
      subscriptions,
      socket: null,
      coalesceTimer: null,
      expiryTimer: null,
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
        const handler = this.liveHandlers.get(frame.query);
        if (!handler) throw new RestlessError("not_found", `unknown live query "${frame.query}"`);
        const ctx = { user: session.user, sessionId: session.id };
        await this.checkAuthorize(handler, ctx, frame.args);
        const data = clone((await handler.fn(clone(frame.args ?? {}), ctx)) ?? null);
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
        const snapshot: SnapshotFrame = {
          type: "snapshot",
          id: frame.id,
          query: frame.query,
          args: clone(frame.args ?? {}),
          data: clone(data),
          seq: ++session.seq,
        };
        this.bufferFrame(session, snapshot);
        this.sendRaw(session, snapshot);
        return;
      }
      case "unsubscribe": {
        session.subscriptions.delete(frame.id);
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
        const ack: AckFrame = { type: "ack", id: frame.id, result: clone(result), seq: ++session.seq };
        this.bufferFrame(session, ack);
        this.sendRaw(session, ack);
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
    const socket = session.socket;
    if (socket && socket.readyState === WebSocket.OPEN) {
      socket.send(JSON.stringify(frame));
    }
    // Disconnected: data frames are already in the ring buffer for
    // resume replay; error/pong are simply dropped.
  }

  private sendError(session: Session, id: string | undefined, e: unknown): void {
    const frame: ErrorFrame =
      e instanceof RestlessError
        ? { type: "error", ...(id !== undefined ? { id } : {}), code: e.code, message: e.message }
        : { type: "error", ...(id !== undefined ? { id } : {}), code: "internal", message: e instanceof Error ? e.message : "internal error" };
    this.sendRaw(session, frame);
  }

  private sendSocketError(socket: WebSocket, id: string | undefined, e: unknown): void {
    const frame: ErrorFrame =
      e instanceof RestlessError
        ? { type: "error", ...(id !== undefined ? { id } : {}), code: e.code, message: e.message }
        : { type: "error", ...(id !== undefined ? { id } : {}), code: "internal", message: e instanceof Error ? e.message : "internal error" };
    if (socket.readyState === WebSocket.OPEN) socket.send(JSON.stringify(frame));
  }

  private scheduleExpiry(session: Session): void {
    if (session.expiryTimer) clearTimeout(session.expiryTimer);
    session.expiryTimer = setTimeout(() => {
      if (session.socket) return;
      this.sessions.delete(session.id);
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
  return (req, _res, next) => {
    const httpServer = (req.socket as { server?: HttpServer } | undefined)?.server;
    if (!attached && httpServer) {
      server.attach(httpServer, path);
      attached = true;
    }
    next?.();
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
