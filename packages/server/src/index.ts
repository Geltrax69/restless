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
 * - Backpressure: if a socket's bufferedAmount exceeds the threshold
 *   (default 1 MiB), diffs for that socket are coalesced — only the
 *   latest state per subscription is kept, and one diff (from the
 *   last state actually sent) goes out when the socket drains or
 *   after `coalesceMaxMs`. Never an unbounded queue. Sockets past
 *   the hard cap (default 16 MiB) are closed (1013); the session is
 *   retained so the client can resume.
 */

import { createServer, type IncomingMessage, type Server as HttpServer, type ServerResponse } from "node:http";
import { randomUUID, timingSafeEqual } from "node:crypto";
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
  /** Human description, surfaced by registry() / bridge OpenAPI generation. */
  description?: string;
  /** JSON Schema for args (opaque here; used by bridge OpenAPI generation). */
  inputSchema?: Record<string, unknown>;
  /** JSON Schema for the result/data (opaque here; bridge OpenAPI). */
  outputSchema?: Record<string, unknown>;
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
  /** bufferedAmount above which diffs coalesce. Default 1 MiB. */
  backpressureBytes?: number;
  /** bufferedAmount above which the socket is closed (1013). Default 16 MiB. */
  hardBackpressureBytes?: number;
  /** Longest a coalesced diff may wait for drain. Default 1000 ms. */
  coalesceMaxMs?: number;
  /** Default upgrade path for attach()/listen(). Default "/restless". */
  path?: string;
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

interface Session {
  id: string;
  user: unknown;
  seq: number;
  buffer: ServerFrame[]; // data frames with seq, oldest first
  subscriptions: Map<string, Subscription>;
  socket: WebSocket | null;
  coalesceTimer: ReturnType<typeof setTimeout> | null;
  expiryTimer: ReturnType<typeof setTimeout> | null;
}

interface Handler {
  fn: (args: unknown, ctx: HandlerContext) => unknown;
  authorize?: AuthorizeFn;
  description?: string;
  inputSchema?: Record<string, unknown>;
  outputSchema?: Record<string, unknown>;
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
  private readonly debugOpts: DebugOptions | null;
  private readonly frameLogCapacity: number;
  private frameLogEntries: FrameLogEntry[] = [];
  private readonly startedAt = Date.now();

  constructor(options: RestlessServerOptions = {}) {
    this.authFn = options.auth;
    this.resumeBufferSize = options.resumeBufferSize ?? 1000;
    this.idempotencyCacheSize = options.idempotencyCacheSize ?? 1000;
    this.sessionTtlMs = options.sessionTtlMs ?? 10 * 60 * 1000;
    this.backpressureBytes = options.backpressureBytes ?? 1024 * 1024;
    this.hardBackpressureBytes = options.hardBackpressureBytes ?? 16 * 1024 * 1024;
    this.coalesceMaxMs = options.coalesceMaxMs ?? 1000;
    this.defaultPath = options.path ?? DEFAULT_PATH;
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

  /* ---------------- registration ---------------- */

  live<A = never>(name: string, fn: (args: A, ctx: HandlerContext) => unknown, opts: HandlerOptions = {}): this {
    if (this.liveHandlers.has(name)) throw new Error(`live query "${name}" already registered`);
    this.liveHandlers.set(name, { fn: fn as Handler["fn"], authorize: opts.authorize, description: opts.description, inputSchema: opts.inputSchema, outputSchema: opts.outputSchema });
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
    const debug = this.debugHandler();
    const httpServer = createServer(async (req, res) => {
      if (await debug(req, res)) return; // dev-only; no-op when disabled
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
    for (const session of this.sessions.values()) {
      if (session.coalesceTimer) clearTimeout(session.coalesceTimer);
      if (session.expiryTimer) clearTimeout(session.expiryTimer);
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
      const existing = this.sessions.get(frame.sessionId);
      if (existing && frame.lastSeq <= existing.seq) {
        const oldest = existing.buffer.length > 0 ? (existing.buffer[0] as { seq: number }).seq : existing.seq + 1;
        if (frame.lastSeq >= oldest - 1) {
          session = existing;
          resumed = true;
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
    this.recordFrame("out", welcome, session.id);
    socket.send(JSON.stringify(welcome));

    if (resumed && typeof frame.lastSeq === "number") {
      for (const buffered of session.buffer) {
        if ((buffered as { seq: number }).seq > (frame.lastSeq as number)) {
          this.recordFrame("out", buffered, session.id);
          socket.send(JSON.stringify(buffered));
        }
      }
    }
    return session;
  }

  private async handleFrame(session: Session, frame: ClientFrame): Promise<void> {
    switch (frame.type) {
      case "ping": {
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

  /* ---------------- sending helpers ---------------- */

  private bufferFrame(session: Session, frame: ServerFrame): void {
    session.buffer.push(frame);
    while (session.buffer.length > this.resumeBufferSize) session.buffer.shift();
  }

  private sendRaw(session: Session, frame: ServerFrame): void {
    this.recordFrame("out", frame, session.id);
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
    this.recordFrame("out", frame);
    if (socket.readyState === WebSocket.OPEN) socket.send(JSON.stringify(frame));
  }

  private scheduleExpiry(session: Session): void {
    if (session.expiryTimer) clearTimeout(session.expiryTimer);
    session.expiryTimer = setTimeout(() => {
      if (!session.socket) this.sessions.delete(session.id);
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
