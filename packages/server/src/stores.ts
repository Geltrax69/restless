/**
 * Pluggable stores for multi-node Restless deployments.
 *
 * A single process needs none of this: the server's built-in
 * in-memory sessions / idempotency cache / local-only publish remain
 * the default and behave exactly as before.
 *
 * To run more than one node behind a load balancer, give every node
 * the same three stores (see `createRedisStores` in
 * `@geltraxgt/restless-server/redis`, or implement these interfaces yourself):
 *
 * - {@link PubSubStore} — publish fan-out. When a node recomputes
 *   live queries (after an action or `publish()`), it broadcasts a
 *   small "recompute" notice; every other node recomputes its own
 *   local subscriptions and pushes diffs to its own sockets. App
 *   state itself is NOT replicated by Restless — handlers on every
 *   node must read from a shared source of truth (your database).
 * - {@link IdempotencyStore} — action dedupe across nodes, so a
 *   retry that lands on a different node returns the original result
 *   instead of re-running the handler.
 * - {@link SessionStore} — resumable sessions across nodes: seq,
 *   replay ring buffer and subscription descriptors, so a client
 *   that reconnects to another node can resume instead of
 *   re-subscribing for fresh snapshots.
 *
 * All values crossing a store boundary must be JSON-serialisable
 * (they are, for the frames/args/results the protocol already
 * carries; `user` is whatever your `auth` returned, so keep that
 * JSON-shaped if you share sessions).
 *
 * The `Memory*` implementations below are the in-process versions of
 * the same interfaces. Sharing one instance between two server
 * objects in one process is how the tests (and local multi-node
 * experiments) exercise the fan-out without Redis. They provide no
 * cross-process sharing on their own.
 */

import { clone, type ServerFrame } from "@geltraxgt/restless-protocol";

/* ------------------------------------------------------------------ */
/* Session store                                                       */
/* ------------------------------------------------------------------ */

/** One subscription as persisted for cross-node resume. */
export interface StoredSubscription {
  id: string;
  query: string;
  args: unknown;
  /** Latest state the client is known to have; diffs resume from it. */
  lastSent: unknown;
  hasSent: boolean;
}

/** A resumable session as persisted in a {@link SessionStore}. */
export interface StoredSession {
  id: string;
  /** Opaque resume token (issue #15); lets a hello carrying both
   *  sessionId and resumeToken resume across nodes. Optional for
   *  records written before it existed. */
  resumeToken?: string;
  /** Whatever `auth` returned. Must be JSON-serialisable to share. */
  user: unknown;
  /** Last seq issued on this session. */
  seq: number;
  /** Replay ring buffer (data frames with seq, oldest first). */
  buffer: ServerFrame[];
  subscriptions: StoredSubscription[];
  /** Node that last persisted this record (diagnostics / expiry). */
  ownerNode?: string;
  updatedAt: number;
}

export interface SessionStore {
  get(sessionId: string): Promise<StoredSession | null>;
  /** Persist (overwrite) a session. `ttlMs` bounds how long a
   *  disconnected session stays resumable. */
  set(session: StoredSession, ttlMs?: number): Promise<void>;
  delete(sessionId: string): Promise<void>;
}

/* ------------------------------------------------------------------ */
/* Idempotency store                                                   */
/* ------------------------------------------------------------------ */

export type IdempotencyRecord =
  | { state: "pending"; owner: string; createdAt: number }
  | { state: "done"; result: unknown; createdAt: number };

export interface IdempotencyStore {
  get(scope: string): Promise<IdempotencyRecord | null>;
  /**
   * Atomically claim `scope` as pending for `owner`. Returns true
   * iff this caller won the claim (no live record existed). This
   * atomicity is the whole point across nodes: a get-then-set
   * implementation would let two nodes run the handler twice.
   * `ttlMs` bounds how long a crashed owner's claim blocks retries,
   * so it must exceed your longest handler runtime.
   */
  tryClaim(scope: string, owner: string, ttlMs: number): Promise<boolean>;
  /** Record the settled result, replacing the pending claim. */
  complete(scope: string, result: unknown, ttlMs: number): Promise<void>;
  /**
   * Drop a pending claim after a handler failure (failures are not
   * cached, matching single-node semantics). Only the owning claim
   * may be released; a settled record must not be deleted here.
   */
  release(scope: string, owner: string): Promise<void>;
}

/* ------------------------------------------------------------------ */
/* Pub/sub store                                                       */
/* ------------------------------------------------------------------ */

export type PubSubHandler = (message: string) => void;

export interface PubSubStore {
  publish(channel: string, message: string): Promise<void>;
  /** Subscribe; resolves to an unsubscribe function. */
  subscribe(channel: string, handler: PubSubHandler): Promise<() => Promise<void>>;
  close?(): Promise<void>;
}

/** The three stores a multi-node deployment shares. Any subset may
 *  be supplied; the rest keep their single-node in-memory behaviour. */
export interface RestlessStores {
  session?: SessionStore;
  idempotency?: IdempotencyStore;
  pubsub?: PubSubStore;
}

/* ------------------------------------------------------------------ */
/* In-memory implementations                                           */
/* ------------------------------------------------------------------ */

interface Expiring<T> {
  value: T;
  expiresAt: number | null;
}

function live<T>(entry: Expiring<T> | undefined): entry is Expiring<T> {
  return entry !== undefined && (entry.expiresAt === null || entry.expiresAt > Date.now());
}

export class MemorySessionStore implements SessionStore {
  private sessions = new Map<string, Expiring<StoredSession>>();

  async get(sessionId: string): Promise<StoredSession | null> {
    const entry = this.sessions.get(sessionId);
    if (!live(entry)) {
      this.sessions.delete(sessionId);
      return null;
    }
    return clone(entry.value);
  }

  async set(session: StoredSession, ttlMs?: number): Promise<void> {
    this.sessions.set(session.id, {
      value: clone(session),
      expiresAt: ttlMs === undefined ? null : Date.now() + ttlMs,
    });
  }

  async delete(sessionId: string): Promise<void> {
    this.sessions.delete(sessionId);
  }

  get size(): number {
    return this.sessions.size;
  }
}

export class MemoryIdempotencyStore implements IdempotencyStore {
  private records = new Map<string, Expiring<IdempotencyRecord>>();
  private readonly maxEntries: number;

  /** Bounded like the built-in cache: oldest entries evict first. */
  constructor(maxEntries = 1000) {
    this.maxEntries = maxEntries;
  }

  async get(scope: string): Promise<IdempotencyRecord | null> {
    const entry = this.records.get(scope);
    if (!live(entry)) {
      this.records.delete(scope);
      return null;
    }
    return clone(entry.value);
  }

  async tryClaim(scope: string, owner: string, ttlMs: number): Promise<boolean> {
    // No await between check and set: atomic within one process.
    const entry = this.records.get(scope);
    if (live(entry)) return false;
    this.records.set(scope, {
      value: { state: "pending", owner, createdAt: Date.now() },
      expiresAt: Date.now() + ttlMs,
    });
    this.evict();
    return true;
  }

  async complete(scope: string, result: unknown, ttlMs: number): Promise<void> {
    this.records.set(scope, {
      value: { state: "done", result: clone(result), createdAt: Date.now() },
      expiresAt: Date.now() + ttlMs,
    });
    this.evict();
  }

  async release(scope: string, owner: string): Promise<void> {
    const entry = this.records.get(scope);
    if (live(entry) && entry.value.state === "pending" && entry.value.owner === owner) {
      this.records.delete(scope);
    }
  }

  private evict(): void {
    while (this.records.size > this.maxEntries) {
      const oldest = this.records.keys().next().value as string;
      this.records.delete(oldest);
    }
  }

  get size(): number {
    return this.records.size;
  }
}

/**
 * In-process pub/sub bus. One shared instance fans out to every
 * subscriber, including the publisher's own server (the server
 * ignores notices carrying its own node id, exactly as it must with
 * Redis, where a node also receives its own publications).
 * Delivery is asynchronous (microtask), never re-entrant.
 */
export class MemoryPubSub implements PubSubStore {
  private channels = new Map<string, Set<PubSubHandler>>();

  async publish(channel: string, message: string): Promise<void> {
    const handlers = this.channels.get(channel);
    if (!handlers) return;
    for (const handler of [...handlers]) {
      queueMicrotask(() => {
        try {
          handler(message);
        } catch {
          // A broken subscriber must not break the publisher.
        }
      });
    }
  }

  async subscribe(channel: string, handler: PubSubHandler): Promise<() => Promise<void>> {
    let handlers = this.channels.get(channel);
    if (!handlers) {
      handlers = new Set();
      this.channels.set(channel, handlers);
    }
    handlers.add(handler);
    return async () => {
      handlers.delete(handler);
    };
  }

  async close(): Promise<void> {
    this.channels.clear();
  }
}

/** A fresh set of in-memory stores. Share the returned object
 *  between server instances to simulate (or test) a multi-node
 *  deployment in one process. */
export function createMemoryStores(): Required<RestlessStores> {
  return {
    session: new MemorySessionStore(),
    idempotency: new MemoryIdempotencyStore(),
    pubsub: new MemoryPubSub(),
  };
}
