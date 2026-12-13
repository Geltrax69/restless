/**
 * @restless/client — live replica + offline outbox over one WebSocket.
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
 *   then diffs applied via @restless/protocol. get() returns the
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
  deepEqual,
  parseServerFrame,
  type ClientFrame,
  type ErrorFrame,
  type ServerFrame,
} from "@restless/protocol";

export { RestlessError } from "@restless/protocol";
export type { RestlessErrorCode } from "@restless/protocol";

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
  private lastSeq = 0;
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
    this.openSocket();
    return this.connectPromise;
  }

  /** Final close: no reconnect, pending calls reject. Outbox stays persisted. */
  close(): void {
    this.intentionalClose = true;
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
      const hello: ClientFrame = {
        type: "hello",
        protocol: PROTOCOL_VERSION,
        ...(this.token !== undefined ? { token: this.token } : {}),
        ...(this.sessionId ? { sessionId: this.sessionId, lastSeq: this.lastSeq } : {}),
      };
      socket.send(JSON.stringify(hello));
    });
    socket.addEventListener("message", (event: { data: unknown }) => {
      if (this.socket !== socket) return;
      let frame: ServerFrame;
      try {
        frame = parseServerFrame(JSON.parse(String(event.data)));
      } catch {
        return; // ignore unparseable frames
      }
      this.handleFrame(frame);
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

  private handleFrame(frame: ServerFrame): void {
    switch (frame.type) {
      case "welcome": {
        if (frame.edgeSnapshotUrl !== undefined) {
          this.advertisedEdgeSnapshotUrl = frame.edgeSnapshotUrl;
        }
        const resumed = frame.resumed && frame.sessionId === this.sessionId;
        this.sessionId = frame.sessionId;
        if (!resumed) {
          // Fresh session: server has no subscriptions for us.
          this.lastSeq = frame.seq;
          for (const sub of this.subscriptions.values()) sub.serverKnown = false;
        } else {
          this.lastSeq = Math.max(this.lastSeq, frame.seq);
        }
        this.welcomed = true;
        this.reconnectAttempt = 0;
        // (Re)subscribe everything the server doesn't already know,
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
      case "snapshot": {
        this.lastSeq = Math.max(this.lastSeq, frame.seq);
        const sub = this.subscriptions.get(frame.id);
        if (!sub) return;
        sub.serverData = clone(frame.data);
        sub.hasServerData = true;
        sub.bootPendingCatchup = false;
        sub.error = null;
        if (sub.overlays.size === 0) this.emit(sub, clone(frame.data));
        // else: optimistic display stays; ack/error will reconcile.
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
        sub.bootPendingCatchup = false;
        // Empty/no-op diff (e.g. boot snapshot already current):
        // replica is exact, don't re-emit identical state.
        if (sub.overlays.size === 0 && !deepEqual(before, sub.serverData)) {
          this.emit(sub, clone(sub.serverData));
        }
        return;
      }
      case "ack": {
        this.lastSeq = Math.max(this.lastSeq, frame.seq);
        const call = this.pending.get(frame.id);
        this.removeFromOutbox(frame.id);
        if (!call) return; // ack for an action restored from storage
        this.pending.delete(frame.id);
        this.settleOptimistic(call);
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
          this.settleOptimistic(call);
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
    }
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
    if (sub.overlays.size === 0) this.emit(sub, clone(sub.serverData));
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
  private settleOptimistic(call: PendingCall): void {
    if (!call.optimisticSubId) return;
    const sub = this.subscriptions.get(call.optimisticSubId);
    if (!sub) return;
    sub.overlays.delete(call.id);
    if (!sub.hasServerData) return;
    if (sub.overlays.size === 0) {
      if (!deepEqual(sub.data, sub.serverData)) this.emit(sub, clone(sub.serverData));
      else {
        sub.data = clone(sub.serverData);
        sub.hasData = true;
      }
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

/** Canonical JSON (sorted keys), matching @restless/edge. Local copy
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
