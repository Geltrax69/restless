/**
 * @geltraxgt/restless-client — live replica + offline outbox over one WebSocket.
 *
 *   const client = new RestlessClient("ws://localhost:8080/restless", { token });
 *   await client.connect();
 *   const sub = client.live("tasks", {}, (tasks) => render(tasks));
 *   await client.call("createTask", { title: "hi" });   // alias: doIt
 *
 * In Node, pass a WebSocket implementation (`ws`) unless your Node has
 * a global WebSocket; in browsers the global is used automatically:
 *   new RestlessClient(url, { WebSocketImpl: WebSocketFromWs })
 *
 * Behaviour:
 * - Each live() subscription keeps a local replica: snapshot first,
 *   then diffs applied via @geltraxgt/restless-protocol. get() returns the
 *   current replica (undefined until the first snapshot).
 * - call() while disconnected queues in an offline outbox (memory,
 *   plus an optional localStorage-compatible `storage` adapter) and
 *   flushes on reconnect with the *same* idempotency keys, so a
 *   resend after a crash mid-flight is deduped server-side. Pending
 *   call promises resolve on ack, reject on error frame.
 * - Auto-reconnect with exponential backoff; resume sends
 *   sessionId+lastSeq so the server replays missed frames. If the
 *   server cannot resume, subscriptions are re-created and fresh
 *   snapshots replace the replicas.
 * - Cold start (issue #15): hello piggybacks auth + every current
 *   subscription + the resume token, and snapshots arrive inside
 *   the first `welcome` frame — one round trip after socket open,
 *   no subscribe round trip. Against an old server (welcome with
 *   no snapshots) the client falls back to subscribe frames.
 *   Optionally (`bootstrap: true`) an HTTP snapshot bootstrap races
 *   the socket connect: snapshots render as soon as they land and
 *   reconcile against the socket stream by server `rev`, so stale
 *   state from either path never overwrites newer state.
 * - Bulk (issue #16): the client negotiates batch frames (applied
 *   together, one emit per subscription), zlib-compressed frames
 *   (when an inflater is available), and bulk-diff-to-snapshot
 *   substitution. All can be turned off per option; old servers
 *   simply ignore the negotiation.
 * - Edge snapshot boot (fix 4): with `edgeBoot`, a live() replica is
 *   seeded from the public edge snapshot (CDN-cacheable HTTP) and
 *   emitted immediately, then subscribing sends `bootSeq` so the
 *   server answers with a diff catchup instead of a full snapshot.
 *   The snapshot URL comes from `edgeBoot.snapshotUrl` (exact URL,
 *   `{query}`/`{args}` template, or function) or, when omitted, from
 *   the welcome frame's advertised `edgeSnapshotUrl` template. Any
 *   boot failure (network, 404, query/args mismatch, hash mismatch)
 *   silently falls back to the normal snapshot subscribe.
 * - Optimistic updates: call(name, args, { optimistic: { query, args?,
 *   apply } }) applies `apply(draft)` to that live replica immediately.
 *   The authoritative server state is tracked separately underneath;
 *   incoming diffs update it silently while an optimistic overlay is
 *   pending, and on ack the overlay is dropped and the server state
 *   is emitted (no double-apply, no flicker back). On error the
 *   overlay is rolled back the same way. Limit: while an optimistic
 *   action is in flight (including queued offline), other updates to
 *   that one subscription are not emitted until it settles.
 */

import {
  PROTOCOL_VERSION,
  RestlessError,
  applyPatch,
  clone,
  decodeBase64,
  deepEqual,
  parseServerFrame,
  type BootstrapResponse,
  type ClientCapabilities,
  type ClientFrame,
  type ErrorFrame,
  type NegotiatedCapabilities,
  type ServerFrame,
} from "@geltraxgt/restless-protocol";

export { RestlessError } from "@geltraxgt/restless-protocol";
export type { RestlessErrorCode } from "@geltraxgt/restless-protocol";

/** Minimal structural WebSocket interface (browser WebSocket and `ws` both fit). */
export interface WebSocketLike {
  readyState: number;
  send(data: string): void;
  close(code?: number, reason?: string): void;
  addEventListener(type: string, listener: (event: never) => void): void;
  removeEventListener?: (type: string, listener: (event: never) => void) => void;
}

export type WebSocketImpl = new (url: string) => WebSocketLike;

/** localStorage-compatible synchronous storage adapter. */
export interface StorageAdapter {
  getItem(key: string): string | null;
  setItem(key: string, value: string): void;
  removeItem(key: string): void;
}

export interface ReconnectOptions {
  initialDelayMs?: number;
  maxDelayMs?: number;
  /** Give up after this many consecutive failures. Default: never. */
  maxAttempts?: number;
}

export interface BootstrapOptions {
  /** Bootstrap endpoint URL. Default: ws(s) URL with http(s) scheme + "/bootstrap". */
  url?: string;
  /** fetch implementation. Default: global fetch. */
  fetchImpl?: typeof fetch;
  /** Give up on the bootstrap after this long. Default 10000. */
  timeoutMs?: number;
}

export interface EdgeBootOptions {
  /**
   * Where to fetch the boot snapshot for a query: an exact URL
   * (e.g. a pinned `/edge/<hash>` chunk or a latest-pointer URL), a
   * template containing `{query}` and/or `{args}` (substituted
   * URI-encoded; args as JSON), or a function of (query, args).
   * Omit to use the template the server advertises in
   * `welcome.edgeSnapshotUrl`.
   */
  snapshotUrl?: string | ((query: string, args: unknown) => string);
  /** Fetch implementation. Default: global fetch. */
  fetchImpl?: typeof fetch;
  /** Only boot these queries from the edge. Default: all live() queries. */
  queries?: string[];
  /** Give up booting (and subscribe normally) after this long. Default 3000. */
  timeoutMs?: number;
  /** Called when a boot attempt fails and we fall back to snapshot. */
  onBootError?: (error: unknown, query: string, args: unknown) => void;
}

export interface RestlessClientOptions {
  /** Piggyback subscriptions on hello (default true). */
  piggyback?: boolean;
  /** Accept batch frames / diff coalescing (default true). */
  batch?: boolean;
  /** Requested coalescing window in ms (server clamps). */
  batchWindowMs?: number;
  /**
   * Accept zlib-compressed frames (default true when an inflater is
   * available: DecompressionStream or the `decompress` option).
   */
  compression?: boolean;
  /** Custom zlib inflater (RFC 1950 bytes -> JSON bytes). */
  decompress?: (data: Uint8Array) => Promise<Uint8Array> | Uint8Array;
  /** Accept a snapshot in place of a bulk diff (default true). */
  bulkSnapshot?: boolean;
  /**
   * Race an HTTP snapshot bootstrap against connect() for cold
   * start. Opt-in; requires the server bootstrap endpoint
   * (listen() serves it; attach() needs handleBootstrap()).
   */
  bootstrap?: boolean | BootstrapOptions;
  /** Boot live replicas from edge snapshots (fix 4). `true` uses the
   * welcome-advertised snapshot URL template. */
  edgeBoot?: boolean | EdgeBootOptions;
  token?: string;
  WebSocketImpl?: WebSocketImpl;
  storage?: StorageAdapter;
  /** Storage key for the persisted outbox. Default "restless.outbox". */
  storageKey?: string;
  /** true (default), false, or backoff tuning. */
  reconnect?: boolean | ReconnectOptions;
  /** Called for error frames not tied to a pending call (e.g. a forbidden subscription). */
  onError?: (error: RestlessError, frame: ErrorFrame) => void;
  /** Called on connect/disconnect transitions (after welcome / on socket close). */
  onStatus?: (status: "connected" | "disconnected") => void;
}

export interface OptimisticOptions<T = never> {
  /** Live query name whose replica to mutate optimistically. */
  query: string;
  /** Subscription args to match (deep-equal). Omit to match the first subscription for `query`. */
  args?: unknown;
  /** Mutate the draft, or return a replacement value. */
  apply: (draft: T) => T | void;
}

export interface CallOptions<T = never> {
  optimistic?: OptimisticOptions<T>;
  /** Supply your own key to dedupe across client instances. */
  idempotencyKey?: string;
}

export interface LiveSubscription<T = unknown> {
  id: string;
  unsubscribe(): void;
  get(): T | undefined;
}

interface Subscription {
  id: string;
  query: string;
  args: unknown;
  cb: (data: never) => void;
  /** Authoritative server state. */
  serverData: unknown;
  hasServerData: boolean;
  /** What get()/cb see: serverData plus optimistic overlays. */
  data: unknown;
  hasData: boolean;
  /** True once a subscribe frame has been sent for the current session. */
  serverKnown: boolean;
  overlays: Map<string, (draft: never) => unknown>;
  error: RestlessError | null;
  /** Highest rev applied to the authoritative replica. */
  appliedRev: number;
  /** Bootstrap snapshot held for display until socket state catches up. */
  bootstrapData: unknown;
  bootstrapRev: number;
  /** Publisher seq of the edge snapshot this replica booted from. */
  bootSeq?: number;
  /** Replica is exactly the boot snapshot; next subscribe may send
   * bootSeq for diff catchup. Cleared once snapshot/diff lands. */
  bootPendingCatchup: boolean;
  /** In-flight boot fetch; subscribe waits for it (bounded). */
  bootPromise: Promise<void> | null;
  bootStarted: boolean;
}

interface PendingCall {
  id: string;
  name: string;
  args: unknown;
  idempotencyKey: string;
  resolve: (result: never) => void;
  reject: (error: unknown) => void;
  optimisticSubId?: string;
}

interface OutboxEntry {
  id: string;
  name: string;
  args: unknown;
  idempotencyKey: string;
}

const WS_OPEN = 1;

let idCounter = 0;
function nextId(prefix: string): string {
  idCounter = (idCounter + 1) % Number.MAX_SAFE_INTEGER;
  const rand = Math.random().toString(36).slice(2, 10);
  return `${prefix}${idCounter.toString(36)}-${rand}`;
}

export class RestlessClient {
  private readonly url: string;
  private readonly token?: string;
  private readonly WebSocketImpl?: WebSocketImpl;
  private readonly storage?: StorageAdapter;
  private readonly storageKey: string;
  private readonly reconnectOpts: ReconnectOptions | null;
  private readonly onError?: RestlessClientOptions["onError"];
  private readonly onStatus?: RestlessClientOptions["onStatus"];
  private readonly piggyback: boolean;
  private readonly batch: boolean;
  private readonly batchWindowMs?: number;
  private readonly compression: boolean;
  private readonly decompressFn?: RestlessClientOptions["decompress"];
  private readonly bulkSnapshot: boolean;
  private readonly bootstrapOpts: BootstrapOptions | null;
  private readonly edgeBoot: EdgeBootOptions | null;
  private advertisedEdgeSnapshotUrl: string | null = null;

  private socket: WebSocketLike | null = null;
  private welcomed = false;
  private intentionalClose = false;
  private fatal = false;
  private connectPromise: Promise<void> | null = null;
  private connectResolve: (() => void) | null = null;
  private connectReject: ((e: unknown) => void) | null = null;
  private reconnectTimer: ReturnType<typeof setTimeout> | null = null;
  private reconnectAttempt = 0;

  private sessionId: string | null = null;
  private resumeToken: string | null = null;
  private negotiated: NegotiatedCapabilities | null = null;
  private lastSeq = 0;
  /** Serialises inbound frames (compressed frames inflate async). */
  private frameChain: Promise<void> = Promise.resolve();
  private bootstrapGeneration = 0;
  private subscriptions = new Map<string, Subscription>();
  private pending = new Map<string, PendingCall>();
  private outbox: OutboxEntry[] = [];
  private pingWaiters = new Map<number, () => void>();

  constructor(url: string, options: RestlessClientOptions = {}) {
    this.url = url;
    this.token = options.token;
    this.WebSocketImpl =
      options.WebSocketImpl ??
      (globalThis as unknown as { WebSocket?: WebSocketImpl }).WebSocket;
    this.storage = options.storage;
    this.storageKey = options.storageKey ?? "restless.outbox";
    this.reconnectOpts =
      options.reconnect === false
        ? null
        : options.reconnect === true || options.reconnect === undefined
          ? {}
          : options.reconnect;
    this.onError = options.onError;
    this.onStatus = options.onStatus;
    this.piggyback = options.piggyback !== false;
    this.batch = options.batch !== false;
    this.batchWindowMs = options.batchWindowMs;
    this.decompressFn = options.decompress;
    this.compression =
      options.compression !== false &&
      (options.decompress !== undefined ||
        typeof (globalThis as { DecompressionStream?: unknown }).DecompressionStream === "function");
    this.bulkSnapshot = options.bulkSnapshot !== false;
    this.bootstrapOpts =
      options.bootstrap === true ? {} : options.bootstrap ? options.bootstrap : null;
    this.edgeBoot =
      options.edgeBoot === undefined || options.edgeBoot === false
        ? null
        : options.edgeBoot === true
          ? {}
          : options.edgeBoot;
    this.loadOutbox();
  }

  get connected(): boolean {
    return this.welcomed && this.socket !== null && this.socket.readyState === WS_OPEN;
  }

  /** Features the server negotiated for this session (null pre-welcome / old server). */
  get capabilities(): NegotiatedCapabilities | null {
    return this.negotiated;
  }

  /** Number of actions waiting in the offline outbox. */
  get outboxSize(): number {
    return this.outbox.length;
  }

  /** Edge snapshot URL template advertised by the server's welcome
   * frame (fix 4), or null when none was advertised. */
  get edgeSnapshotUrl(): string | null {
    return this.advertisedEdgeSnapshotUrl;
  }

  /* ---------------- connection lifecycle ---------------- */

  connect(): Promise<void> {
    if (this.connected) return Promise.resolve();
    if (this.connectPromise) return this.connectPromise;
    this.intentionalClose = false;
    this.fatal = false;
    this.connectPromise = new Promise<void>((resolve, reject) => {
      this.connectResolve = resolve;
      this.connectReject = reject;
    });
    // HTTP bootstrap races the socket; whichever lands first
    // renders, rev reconciliation keeps the newer state.
    if (this.bootstrapOpts && this.subscriptions.size > 0) {
      void this.runBootstrap(++this.bootstrapGeneration);
    }
    this.openSocket();
    return this.connectPromise;
  }

  /** Final close: no reconnect, pending calls reject. Outbox stays persisted. */
  close(): void {
    this.intentionalClose = true;
    this.bootstrapGeneration++;
    if (this.reconnectTimer) {
      clearTimeout(this.reconnectTimer);
      this.reconnectTimer = null;
    }
    const socket = this.socket;
    this.socket = null;
    this.welcomed = false;
    try { socket?.close(1000, "client closing"); } catch { /* ignore */ }
    for (const sub of this.subscriptions.values()) sub.overlays.clear();
    const error = new RestlessError("internal", "client closed");
    for (const call of this.pending.values()) call.reject(error);
    this.pending.clear();
    if (this.connectReject) {
      this.connectReject(error);
      this.clearConnectWaiters();
    }
    this.onStatus?.("disconnected");
  }

  /**
   * Drop the socket but keep subscriptions, outbox and auto-reconnect
   * (demo kill-switch / chaos testing). Pending calls stay pending and
   * flush after the reconnect/resume.
   */
  disconnect(): void {
    const socket = this.socket;
    try { socket?.close(1000, "client disconnect"); } catch { /* ignore */ }
    // onClose (fired by the socket) schedules the reconnect. If the
    // socket was already gone, schedule directly.
    if (!socket) this.scheduleReconnect();
  }

  private clearConnectWaiters(): void {
    this.connectPromise = null;
    this.connectResolve = null;
    this.connectReject = null;
  }

  private openSocket(): void {
    if (!this.WebSocketImpl) {
      const error = new RestlessError(
        "internal",
        "no WebSocket implementation: pass { WebSocketImpl } (e.g. the `ws` package) in Node",
      );
      this.connectReject?.(error);
      this.clearConnectWaiters();
      return;
    }
    let socket: WebSocketLike;
    try {
      socket = new this.WebSocketImpl(this.url);
    } catch (e) {
      this.handleSocketDown(e);
      return;
    }
    this.socket = socket;
    this.welcomed = false;

    socket.addEventListener("open", () => {
      const capabilities: ClientCapabilities = {
        piggyback: this.piggyback,
        batch: this.batch,
        compression: this.compression ? "zlib" : false,
        bulkSnapshot: this.bulkSnapshot,
        ...(this.batchWindowMs !== undefined ? { batchWindowMs: this.batchWindowMs } : {}),
      };
      // Edge-boot subs whose boot is still in flight (or waiting for
      // the welcome-advertised URL) subscribe after welcome with
      // bootSeq instead of piggybacking: the seed renders first and
      // catchup costs diff bytes, not a full snapshot. Already-booted
      // subs piggyback their bootSeq and catch up inside welcome.
      const piggybackSubs = this.piggyback
        ? [...this.subscriptions.values()]
            .filter((sub) => !this.edgeBootPending(sub))
            .map((sub) => ({
              id: sub.id, query: sub.query, args: clone(sub.args),
              ...(sub.bootPendingCatchup && sub.bootSeq !== undefined
                ? { bootSeq: sub.bootSeq }
                : {}),
            }))
        : [];
      const hello: ClientFrame = {
        type: "hello",
        protocol: PROTOCOL_VERSION,
        ...(this.token !== undefined ? { token: this.token } : {}),
        ...(this.sessionId ? { sessionId: this.sessionId, lastSeq: this.lastSeq } : {}),
        ...(this.resumeToken ? { resumeToken: this.resumeToken } : {}),
        ...(piggybackSubs.length > 0 ? { subscriptions: piggybackSubs } : {}),
        capabilities,
      };
      socket.send(JSON.stringify(hello));
    });
    socket.addEventListener("message", (event: { data: unknown }) => {
      if (this.socket !== socket) return;
      const text = String(event.data);
      // Chain frames so an async inflate can never reorder delivery.
      this.frameChain = this.frameChain.then(async () => {
        if (this.socket !== socket) return;
        let frame: ServerFrame;
        try {
          frame = parseServerFrame(JSON.parse(text));
          if (frame.type === "compressed") frame = await this.inflateFrame(frame);
        } catch {
          return; // ignore unparseable/uninflatable frames
        }
        if (this.socket !== socket) return;
        this.handleFrame(frame);
      });
    });
    socket.addEventListener("close", () => {
      if (this.socket !== socket) return;
      this.socket = null;
      this.handleSocketDown(undefined);
    });
    socket.addEventListener("error", () => {
      // A close event follows; reconnect logic lives there. But if
      // the socket never opened, some impls only fire error — the
      // close that follows still drives us. Nothing to do here.
    });
  }

  private async inflateFrame(
    frame: Extract<ServerFrame, { type: "compressed" }>,
  ): Promise<ServerFrame> {
    const bytes = decodeBase64(frame.data);
    let plain: Uint8Array;
    if (this.decompressFn) {
      plain = await this.decompressFn(bytes);
    } else {
      const DS = (globalThis as unknown as {
        DecompressionStream: new (format: string) => TransformStream<Uint8Array, Uint8Array>;
      }).DecompressionStream;
      const ds = new DS("deflate");
      const writer = ds.writable.getWriter();
      void writer.write(bytes).then(() => writer.close());
      const reader = ds.readable.getReader();
      const chunks: Uint8Array[] = [];
      let total = 0;
      for (;;) {
        const { done, value } = await reader.read();
        if (done) break;
        chunks.push(value);
        total += value.length;
      }
      plain = new Uint8Array(total);
      let offset = 0;
      for (const chunk of chunks) {
        plain.set(chunk, offset);
        offset += chunk.length;
      }
    }
    const inner = parseServerFrame(JSON.parse(new TextDecoder().decode(plain)));
    if (inner.type === "compressed") {
      throw new RestlessError("bad_request", "nested compressed frame");
    }
    return inner;
  }

  private bootstrapUrl(): string {
    if (this.bootstrapOpts?.url) return this.bootstrapOpts.url;
    const url = new URL(this.url);
    url.protocol = url.protocol === "wss:" ? "https:" : "http:";
    url.pathname = `${url.pathname.replace(/\/$/, "")}/bootstrap`;
    url.search = "";
    return url.toString();
  }

  /**
   * Fetch HTTP snapshots in parallel with the socket connect and
   * render them immediately. Reconciliation by rev (see
   * applyBootstrapSnapshot) means a slow bootstrap can never
   * overwrite newer socket state, and vice versa. Failures are
   * silent: the socket path is authoritative and still coming.
   */
  private async runBootstrap(generation: number): Promise<void> {
    const opts = this.bootstrapOpts;
    if (!opts) return;
    const fetchImpl = opts.fetchImpl ?? (globalThis as { fetch?: typeof fetch }).fetch;
    if (!fetchImpl) return;
    const subscriptions = [...this.subscriptions.values()].map((sub) => ({
      id: sub.id, query: sub.query, args: clone(sub.args),
    }));
    if (subscriptions.length === 0) return;
    try {
      const controller =
        typeof AbortController === "function" ? new AbortController() : null;
      const timer = controller
        ? setTimeout(() => controller.abort(), opts.timeoutMs ?? 10000)
        : null;
      (timer as { unref?: () => void } | null)?.unref?.();
      let response: Response;
      try {
        response = await fetchImpl(this.bootstrapUrl(), {
          method: "POST",
          headers: {
            "content-type": "application/json",
            ...(this.token !== undefined ? { authorization: `Bearer ${this.token}` } : {}),
          },
          body: JSON.stringify({
            ...(this.token !== undefined ? { token: this.token } : {}),
            subscriptions,
          }),
          ...(controller ? { signal: controller.signal } : {}),
        });
      } finally {
        if (timer) clearTimeout(timer);
      }
      if (!response.ok || generation !== this.bootstrapGeneration || this.intentionalClose) return;
      const body = (await response.json()) as BootstrapResponse;
      if (generation !== this.bootstrapGeneration || this.intentionalClose) return;
      if (!body || !Array.isArray(body.snapshots)) return;
      for (const snap of body.snapshots) {
        const sub = this.subscriptions.get(snap.id);
        if (!sub || sub.query !== snap.query || typeof snap.rev !== "number") continue;
        this.applyBootstrapSnapshot(sub, snap.data, snap.rev);
      }
      for (const err of body.errors ?? []) {
        const sub = err.id ? this.subscriptions.get(err.id) : undefined;
        // Only surface bootstrap errors when we have nothing to
        // show; the socket welcome reports the same failure.
        if (sub && !sub.hasData) {
          const error = new RestlessError(err.code, err.message);
          sub.error = error;
          this.onError?.(error, err);
        }
      }
    } catch {
      // Bootstrap is an optimisation; the socket still delivers.
    }
  }

  private applyBootstrapSnapshot(sub: Subscription, data: unknown, rev: number): void {
    if (rev <= sub.appliedRev || rev <= sub.bootstrapRev) return; // stale
    sub.bootstrapData = clone(data);
    sub.bootstrapRev = rev;
    sub.error = null;
    if (sub.overlays.size === 0) this.emit(sub, clone(data));
  }

  private handleSocketDown(_cause: unknown): void {
    const wasWelcomed = this.welcomed;
    this.welcomed = false;
    if (wasWelcomed) this.onStatus?.("disconnected");
    if (this.intentionalClose || this.fatal) {
      if (this.connectReject) {
        this.connectReject(new RestlessError("unauthorized", "connection rejected"));
        this.clearConnectWaiters();
      }
      return;
    }
    if (!this.reconnectOpts) {
      if (this.connectReject) {
        this.connectReject(new RestlessError("internal", "connection closed"));
        this.clearConnectWaiters();
      }
      return;
    }
    this.scheduleReconnect();
  }

  private scheduleReconnect(): void {
    if (this.intentionalClose || this.fatal || !this.reconnectOpts) return;
    if (this.reconnectTimer) return;
    const { initialDelayMs = 250, maxDelayMs = 5000, maxAttempts } = this.reconnectOpts;
    if (maxAttempts !== undefined && this.reconnectAttempt >= maxAttempts) {
      if (this.connectReject) {
        this.connectReject(new RestlessError("internal", "reconnect attempts exhausted"));
        this.clearConnectWaiters();
      }
      return;
    }
    const delay = Math.min(maxDelayMs, initialDelayMs * 2 ** this.reconnectAttempt);
    this.reconnectAttempt++;
    this.reconnectTimer = setTimeout(() => {
      this.reconnectTimer = null;
      if (this.intentionalClose || this.fatal) return;
      if (!this.connectPromise) {
        // Background reconnect (not an explicit connect() call):
        // swallow the promise; status flows via onStatus.
        this.connectPromise = new Promise<void>((resolve, reject) => {
          this.connectResolve = resolve;
          this.connectReject = reject;
        });
        this.connectPromise.catch(() => { /* reported via onStatus/onError */ });
      }
      this.openSocket();
    }, delay);
    // Don't keep a Node process alive just for a reconnect timer.
    (this.reconnectTimer as { unref?: () => void }).unref?.();
  }

  /* ---------------- frames ---------------- */

  private send(frame: ClientFrame): boolean {
    if (this.socket && this.socket.readyState === WS_OPEN && this.welcomed) {
      this.socket.send(JSON.stringify(frame));
      return true;
    }
    return false;
  }

  /**
   * Apply one server frame. `dirty` collects subscriptions whose
   * display changed during a batch so each emits once, with its
   * final state, after the whole batch (and its acks) applied.
   */
  private handleFrame(frame: ServerFrame, dirty?: Set<Subscription>): void {
    switch (frame.type) {
      case "welcome": {
        if (frame.edgeSnapshotUrl !== undefined) {
          this.advertisedEdgeSnapshotUrl = frame.edgeSnapshotUrl;
        }
        const resumed = frame.resumed && frame.sessionId === this.sessionId;
        this.sessionId = frame.sessionId;
        if (frame.resumeToken) this.resumeToken = frame.resumeToken;
        this.negotiated = frame.capabilities ?? null;
        if (!resumed) {
          // Fresh session: server has no subscriptions for us,
          // except any piggybacked ones snapshotted below.
          this.lastSeq = frame.seq;
          for (const sub of this.subscriptions.values()) sub.serverKnown = false;
        } else {
          this.lastSeq = Math.max(this.lastSeq, frame.seq);
        }
        this.welcomed = true;
        this.reconnectAttempt = 0;
        // Piggyback snapshots/diffs/errors ride this first frame.
        for (const snap of frame.snapshots ?? []) {
          this.lastSeq = Math.max(this.lastSeq, snap.seq);
          const sub = this.subscriptions.get(snap.id);
          if (!sub) continue;
          sub.serverKnown = true;
          this.applySnapshot(sub, snap.data, snap.rev, dirty);
        }
        for (const diffFrame of frame.diffs ?? []) {
          const sub = this.subscriptions.get(diffFrame.id);
          if (!sub) continue;
          sub.serverKnown = true;
          this.handleFrame(diffFrame, dirty);
        }
        for (const err of frame.subscriptionErrors ?? []) {
          const sub = err.id ? this.subscriptions.get(err.id) : undefined;
          if (sub) {
            sub.serverKnown = true; // retry happens on next hello
            const error = new RestlessError(err.code, err.message);
            sub.error = error;
            this.onError?.(error, err);
          }
        }
        // (Re)subscribe everything the server doesn't already know
        // (old server without piggyback, or subs added mid-connect),
        // then flush the outbox (subscribe first so the snapshot
        // predates our queued actions' diffs).
        for (const sub of this.subscriptions.values()) {
          if (!sub.serverKnown) this.maybeSubscribe(sub);
        }
        this.flushOutbox();
        this.onStatus?.("connected");
        this.connectResolve?.();
        this.clearConnectWaiters();
        return;
      }
      case "batch": {
        this.lastSeq = Math.max(this.lastSeq, frame.seq);
        const batchDirty = dirty ?? new Set<Subscription>();
        for (const inner of frame.frames) this.handleFrame(inner, batchDirty);
        if (!dirty) for (const sub of batchDirty) this.emitDisplay(sub);
        return;
      }
      case "snapshot": {
        this.lastSeq = Math.max(this.lastSeq, frame.seq);
        const sub = this.subscriptions.get(frame.id);
        if (!sub) return;
        sub.serverKnown = true;
        this.applySnapshot(sub, frame.data, frame.rev, dirty);
        return;
      }
      case "diff": {
        this.lastSeq = Math.max(this.lastSeq, frame.seq);
        const sub = this.subscriptions.get(frame.id);
        if (!sub || !sub.hasServerData) return;
        const before = sub.serverData;
        try {
          sub.serverData = applyPatch(sub.serverData, frame.patch);
        } catch {
          // Replica diverged (shouldn't happen with seq-ordered
          // delivery): force a fresh snapshot (no bootSeq this time).
          sub.bootPendingCatchup = false;
          sub.serverKnown = false;
          if (this.connected) this.sendSubscribe(sub);
          return;
        }
        if (frame.rev !== undefined) sub.appliedRev = Math.max(sub.appliedRev, frame.rev);
        sub.error = null;
        sub.bootPendingCatchup = false;
        // Empty/no-op diff (e.g. edge boot snapshot already current):
        // replica is exact, don't re-emit identical state — unless
        // the display still shows something else (a bootstrap value
        // this rev just caught up with), which emitDisplay settles.
        const displayCurrent =
          sub.hasData && deepEqual(sub.data, sub.serverData) &&
          !(sub.bootstrapRev > sub.appliedRev && sub.bootstrapRev > 0);
        if (!deepEqual(before, sub.serverData) || !displayCurrent) {
          this.markDisplayDirty(sub, dirty);
        }
        return;
      }
      case "ack": {
        this.lastSeq = Math.max(this.lastSeq, frame.seq);
        const call = this.pending.get(frame.id);
        this.removeFromOutbox(frame.id);
        if (!call) return; // ack for an action restored from storage
        this.pending.delete(frame.id);
        this.settleOptimistic(call, dirty);
        // Inside a batch, emits land before ack promises resolve
        // (the batch case emits, then microtasks run), preserving
        // "replica current when call() resolves".
        call.resolve(clone(frame.result) as never);
        return;
      }
      case "error": {
        const error = new RestlessError(frame.code, frame.message);
        if (!this.welcomed && (frame.code === "unauthorized" || frame.code === "version")) {
          // Auth/version failures won't fix themselves by retrying.
          this.fatal = true;
        }
        const call = frame.id ? this.pending.get(frame.id) : undefined;
        if (call && frame.id) {
          this.pending.delete(frame.id);
          this.removeFromOutbox(frame.id);
          this.settleOptimistic(call, dirty);
          call.reject(error);
          return;
        }
        const sub = frame.id ? this.subscriptions.get(frame.id) : undefined;
        if (sub) sub.error = error;
        this.onError?.(error, frame);
        return;
      }
      case "pong": {
        const waiter = this.pingWaiters.get(frame.t);
        if (waiter) {
          this.pingWaiters.delete(frame.t);
          waiter();
        }
        return;
      }
      case "compressed":
        return; // inflated before handleFrame; never reaches here
    }
  }

  private applySnapshot(
    sub: Subscription,
    data: unknown,
    rev: number | undefined,
    dirty?: Set<Subscription>,
  ): void {
    sub.serverData = clone(data);
    sub.hasServerData = true;
    sub.bootPendingCatchup = false;
    if (rev !== undefined) sub.appliedRev = Math.max(sub.appliedRev, rev);
    sub.error = null;
    this.markDisplayDirty(sub, dirty);
  }

  private markDisplayDirty(sub: Subscription, dirty?: Set<Subscription>): void {
    if (sub.overlays.size > 0) return; // optimistic display stays
    if (dirty) dirty.add(sub);
    else this.emitDisplay(sub);
  }

  /**
   * Emit the display value: authoritative socket state, unless a
   * bootstrap snapshot with a higher rev is still ahead of it —
   * then the bootstrap value stays on screen (no stale overwrite)
   * until a socket frame with rev >= bootstrapRev arrives. Frames
   * without rev (old server) are authoritative and always emit.
   */
  private emitDisplay(sub: Subscription): void {
    if (!sub.hasServerData) return;
    if (sub.overlays.size > 0) {
      this.emit(sub, this.displayWithOverlays(sub));
      return;
    }
    if (sub.bootstrapRev > sub.appliedRev && sub.bootstrapRev > 0) {
      if (!sub.hasData || !deepEqual(sub.data, sub.bootstrapData)) {
        this.emit(sub, clone(sub.bootstrapData));
      }
      return;
    }
    this.emit(sub, clone(sub.serverData));
  }

  private emit(sub: Subscription, data: unknown): void {
    sub.data = data;
    sub.hasData = true;
    try {
      sub.cb(clone(data) as never);
    } catch {
      // A throwing render callback must not break frame handling
      // (e.g. prevent an ack from resolving its call promise).
    }
  }

  /* ---------------- live ---------------- */

  live<T = unknown>(query: string, args: unknown, cb: (data: T) => void): LiveSubscription<T>;
  live<T = unknown>(query: string, cb: (data: T) => void): LiveSubscription<T>;
  live<T = unknown>(
    query: string,
    argsOrCb: unknown,
    maybeCb?: (data: T) => void,
  ): LiveSubscription<T> {
    const args = typeof argsOrCb === "function" ? {} : (argsOrCb ?? {});
    const cb = (typeof argsOrCb === "function" ? argsOrCb : maybeCb) as (data: T) => void;
    if (typeof cb !== "function") throw new Error("live(query, args, cb) needs a callback");
    const sub: Subscription = {
      id: nextId("s"),
      query,
      args: clone(args),
      cb: cb as (data: never) => void,
      serverData: undefined,
      hasServerData: false,
      data: undefined,
      hasData: false,
      serverKnown: false,
      overlays: new Map(),
      error: null,
      appliedRev: 0,
      bootstrapData: undefined,
      bootstrapRev: 0,
      bootPendingCatchup: false,
      bootPromise: null,
      bootStarted: false,
    };
    this.subscriptions.set(sub.id, sub);
    this.startEdgeBoot(sub);
    if (this.connected) this.maybeSubscribe(sub);
    return {
      id: sub.id,
      unsubscribe: () => {
        this.subscriptions.delete(sub.id);
        this.send({ type: "unsubscribe", id: sub.id });
      },
      get: () => (sub.hasData ? (clone(sub.data) as T) : undefined),
    };
  }

  private sendSubscribe(sub: Subscription): void {
    const frame: ClientFrame = {
      type: "subscribe",
      id: sub.id,
      query: sub.query,
      args: clone(sub.args),
      // Fix 4: only while the replica is exactly the boot snapshot.
      ...(sub.bootPendingCatchup && sub.bootSeq !== undefined
        ? { bootSeq: sub.bootSeq }
        : {}),
    };
    if (this.send(frame)) {
      sub.serverKnown = true;
    }
  }

  /** Subscribe now, or after the in-flight edge boot settles so the
   * subscribe can carry bootSeq. Boot is time-bounded and never
   * rejects, so this cannot wedge a subscription. */
  private maybeSubscribe(sub: Subscription): void {
    this.startEdgeBoot(sub);
    if (sub.bootPromise) {
      const sessionAtStart = this.sessionId;
      void sub.bootPromise.then(() => {
        if (
          this.connected &&
          this.sessionId === sessionAtStart &&
          this.subscriptions.get(sub.id) === sub &&
          !sub.serverKnown
        ) {
          this.sendSubscribe(sub);
        }
      });
      return;
    }
    this.sendSubscribe(sub);
  }

  /* ---------------- edge snapshot boot (fix 4) ---------------- */

  private edgeBootUrl(sub: Subscription): string | null {
    if (!this.edgeBoot) return null;
    if (this.edgeBoot.queries && !this.edgeBoot.queries.includes(sub.query)) return null;
    const configured = this.edgeBoot.snapshotUrl;
    const template =
      typeof configured === "function"
        ? configured(sub.query, clone(sub.args))
        : (configured ?? this.advertisedEdgeSnapshotUrl ?? undefined);
    if (!template) return null;
    if (!template.includes("{query}") && !template.includes("{args}")) {
      return template; // exact (pinned chunk or latest-pointer) URL
    }
    return template
      .replaceAll("{query}", encodeURIComponent(sub.query))
      .replaceAll("{args}", encodeURIComponent(JSON.stringify(sub.args ?? {})));
  }

  /** Edge boot may still seed this replica: fetch in flight, or not
   * started yet because the URL comes from welcome. Such subs are
   * kept out of the hello piggyback (see openSocket). */
  private edgeBootPending(sub: Subscription): boolean {
    if (!this.edgeBoot) return false;
    if (this.edgeBoot.queries && !this.edgeBoot.queries.includes(sub.query)) return false;
    return sub.bootPromise !== null || (!sub.bootStarted && !sub.hasServerData);
  }

  private startEdgeBoot(sub: Subscription): void {
    if (!this.edgeBoot || sub.bootStarted || sub.hasServerData) return;
    const url = this.edgeBootUrl(sub);
    if (!url) return; // no URL yet; welcome may advertise one
    sub.bootStarted = true;
    sub.bootPromise = this.fetchEdgeBoot(sub, url)
      .catch((e) => {
        this.edgeBoot?.onBootError?.(e, sub.query, clone(sub.args));
      })
      .finally(() => {
        sub.bootPromise = null;
      });
  }

  private async fetchEdgeBoot(sub: Subscription, url: string): Promise<void> {
    const fetchImpl =
      this.edgeBoot?.fetchImpl ??
      (globalThis as { fetch?: typeof fetch }).fetch;
    if (!fetchImpl) throw new Error("edgeBoot: no fetch implementation available");
    const timeoutMs = this.edgeBoot?.timeoutMs ?? 3000;
    const controller =
      typeof AbortController !== "undefined" ? new AbortController() : null;
    const timer = controller
      ? setTimeout(() => controller.abort(), timeoutMs)
      : null;
    (timer as { unref?: () => void } | null)?.unref?.();
    let body: unknown;
    try {
      const res = await fetchImpl(url, {
        headers: { accept: "application/json" },
        ...(controller ? { signal: controller.signal } : {}),
      });
      if (!res.ok) throw new Error(`edgeBoot: snapshot fetch ${res.status} for ${sub.query}`);
      body = await res.json();
    } finally {
      if (timer) clearTimeout(timer);
    }
    // Envelope {hash, chunk, signature} or a bare chunk.
    const envelope = body as { hash?: unknown; chunk?: unknown };
    const chunk = (
      envelope && typeof envelope === "object" && "chunk" in envelope
        ? envelope.chunk
        : body
    ) as {
      kind?: unknown;
      query?: unknown;
      args?: unknown;
      data?: unknown;
      seq?: unknown;
    } | null;
    if (!chunk || typeof chunk !== "object" || chunk.kind !== "snapshot") {
      throw new Error(`edgeBoot: not a snapshot chunk for ${sub.query}`);
    }
    if (chunk.query !== sub.query) {
      throw new Error(`edgeBoot: snapshot query ${String(chunk.query)} != ${sub.query}`);
    }
    if (chunk.args !== undefined && !deepEqual(chunk.args, sub.args ?? {})) {
      throw new Error(`edgeBoot: snapshot args do not match subscription ${sub.query}`);
    }
    // Content-address check when the envelope carries a hash and
    // WebCrypto is available: a tampered/stale-CDN chunk is rejected
    // and we fall back to a server snapshot. (The HMAC signature is
    // server-side only; the secret never reaches clients.)
    if (typeof envelope?.hash === "string") {
      const ok = await verifyChunkHash(chunk, envelope.hash);
      if (ok === false) throw new Error(`edgeBoot: snapshot hash mismatch for ${sub.query}`);
    }
    if (this.subscriptions.get(sub.id) !== sub) return;
    if (sub.hasServerData) return; // server snapshot/diff already won
    sub.serverData = clone(chunk.data ?? null);
    sub.hasServerData = true;
    sub.bootSeq =
      typeof chunk.seq === "number" && Number.isInteger(chunk.seq) && chunk.seq >= 0
        ? chunk.seq
        : undefined;
    sub.bootPendingCatchup = sub.bootSeq !== undefined;
    // A rev-stamped bootstrap value already on screen stays there;
    // the socket catchup reconciles by rev. (Edge seq and server
    // rev are unrelated clocks, so combined bootstrap+edgeBoot
    // prefers whichever displayed first until the socket settles.)
    if (sub.overlays.size === 0 && sub.bootstrapRev === 0) {
      this.emit(sub, clone(sub.serverData));
    }
  }

  /* ---------------- actions / outbox ---------------- */

  call<R = unknown>(name: string, args: unknown = {}, options: CallOptions = {}): Promise<R> {
    const id = nextId("a");
    const idempotencyKey = options.idempotencyKey ?? nextId("k");
    return new Promise<R>((resolve, reject) => {
      const call: PendingCall = {
        id,
        name,
        args: clone(args ?? {}),
        idempotencyKey,
        resolve: resolve as (result: never) => void,
        reject,
      };
      this.pending.set(id, call);
      if (options.optimistic) this.applyOptimistic(call, options.optimistic);
      const entry: OutboxEntry = { id, name, args: clone(args ?? {}), idempotencyKey };
      this.outbox.push(entry);
      this.persistOutbox();
      if (this.connected) this.sendAction(entry);
      // else: stays in the outbox, flushed on (re)connect.
    });
  }

  /** Alias for call() — "do it" reads better for mutations. */
  doIt<R = unknown>(name: string, args: unknown = {}, options: CallOptions = {}): Promise<R> {
    return this.call<R>(name, args, options);
  }

  private sendAction(entry: OutboxEntry): void {
    this.send({
      type: "action",
      id: entry.id,
      name: entry.name,
      args: clone(entry.args),
      idempotencyKey: entry.idempotencyKey,
    });
  }

  private flushOutbox(): void {
    for (const entry of [...this.outbox]) this.sendAction(entry);
  }

  private removeFromOutbox(id: string): void {
    const before = this.outbox.length;
    this.outbox = this.outbox.filter((e) => e.id !== id);
    if (this.outbox.length !== before) this.persistOutbox();
  }

  private loadOutbox(): void {
    if (!this.storage) return;
    try {
      const raw = this.storage.getItem(this.storageKey);
      if (!raw) return;
      const parsed = JSON.parse(raw) as OutboxEntry[];
      if (Array.isArray(parsed)) {
        this.outbox = parsed.filter(
          (e) => e && typeof e.id === "string" && typeof e.name === "string" && typeof e.idempotencyKey === "string",
        );
      }
    } catch {
      this.outbox = [];
    }
  }

  private persistOutbox(): void {
    if (!this.storage) return;
    try {
      if (this.outbox.length === 0) this.storage.removeItem(this.storageKey);
      else this.storage.setItem(this.storageKey, JSON.stringify(this.outbox));
    } catch {
      // Storage full/blocked: in-memory outbox still works.
    }
  }

  /* ---------------- optimistic ---------------- */

  private applyOptimistic(call: PendingCall, optimistic: OptimisticOptions): void {
    let target: Subscription | undefined;
    for (const sub of this.subscriptions.values()) {
      if (sub.query !== optimistic.query) continue;
      if (optimistic.args !== undefined && !deepEqual(sub.args, optimistic.args)) continue;
      target = sub;
      break;
    }
    if (!target || !target.hasServerData) return; // nothing to overlay yet
    target.overlays.set(call.id, optimistic.apply as (draft: never) => unknown);
    call.optimisticSubId = target.id;
    this.emit(target, this.displayWithOverlays(target));
  }

  private displayWithOverlays(sub: Subscription): unknown {
    let display = clone(sub.serverData);
    for (const apply of sub.overlays.values()) {
      const draft = clone(display);
      const returned = apply(draft as never);
      display = returned !== undefined ? returned : draft;
    }
    return display;
  }

  /** Ack or error: drop the overlay, emit authoritative state. */
  private settleOptimistic(call: PendingCall, dirty?: Set<Subscription>): void {
    if (!call.optimisticSubId) return;
    const sub = this.subscriptions.get(call.optimisticSubId);
    if (!sub) return;
    sub.overlays.delete(call.id);
    if (!sub.hasServerData) return;
    if (sub.overlays.size === 0) {
      // emitDisplay honours a still-ahead bootstrap snapshot.
      const display =
        sub.bootstrapRev > sub.appliedRev && sub.bootstrapRev > 0
          ? sub.bootstrapData
          : sub.serverData;
      if (!deepEqual(sub.data, display)) this.markDisplayDirty(sub, dirty);
      else {
        sub.data = clone(display);
        sub.hasData = true;
      }
    } else if (dirty) {
      dirty.add(sub);
    } else {
      this.emit(sub, this.displayWithOverlays(sub));
    }
  }

  /* ---------------- misc ---------------- */

  /** Round-trip check; resolves on pong, rejects if not connected. */
  ping(): Promise<void> {
    if (!this.connected) {
      return Promise.reject(new RestlessError("internal", "not connected"));
    }
    const t = Date.now() + Math.random();
    return new Promise<void>((resolve) => {
      this.pingWaiters.set(t, resolve);
      this.send({ type: "ping", t });
    });
  }
}

/* ------------------------------------------------------------------ */
/* Edge chunk hash verification (fix 4)                                */
/* ------------------------------------------------------------------ */

/** Canonical JSON (sorted keys), matching @geltraxgt/restless-edge. Local copy
 * so the client needs no dependency on the edge package. */
function canonicalJSON(value: unknown): string {
  if (value === null || typeof value !== "object") {
    const encoded = JSON.stringify(value);
    if (encoded === undefined) throw new TypeError("canonicalJSON: not JSON");
    return encoded;
  }
  if (Array.isArray(value)) return `[${value.map(canonicalJSON).join(",")}]`;
  const keys = Object.keys(value as Record<string, unknown>).sort();
  return `{${keys
    .map((k) => `${JSON.stringify(k)}:${canonicalJSON((value as Record<string, unknown>)[k])}`)
    .join(",")}}`;
}

/**
 * True/false when WebCrypto can check sha256(canonical chunk) against
 * the envelope hash; null when it cannot (older runtime) — callers
 * then accept the chunk over TLS as before.
 */
async function verifyChunkHash(chunk: unknown, hash: string): Promise<boolean | null> {
  const subtle = (globalThis as { crypto?: Crypto }).crypto?.subtle;
  if (!subtle || !/^[a-f0-9]{64}$/.test(hash)) return null;
  try {
    const digest = await subtle.digest(
      "SHA-256",
      new TextEncoder().encode(canonicalJSON(chunk)),
    );
    const hex = [...new Uint8Array(digest)]
      .map((b) => b.toString(16).padStart(2, "0"))
      .join("");
    return hex === hash;
  } catch {
    return null;
  }
}
