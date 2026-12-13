/**
 * Redis-backed stores for multi-node Restless (`@geltraxgt/restless-server/redis`).
 *
 * `ioredis` is an OPTIONAL peer dependency: it is only loaded, via
 * dynamic import, when you call {@link createRedisStores} without
 * supplying your own client. Importing this module (or the server)
 * never requires ioredis to be installed, and single-node users pay
 * nothing for it. To use it:
 *
 * ```bash
 * npm install ioredis
 * ```
 *
 * ```ts
 * import { createRestlessServer } from "@geltraxgt/restless-server";
 * import { createRedisStores } from "@geltraxgt/restless-server/redis";
 *
 * const stores = await createRedisStores({ url: process.env.REDIS_URL });
 * const server = createRestlessServer({ auth, stores });
 * ```
 *
 * Or bring your own clients (any object with the ioredis-shaped
 * methods in {@link RedisLikeClient} — that structural typing is
 * also what the unit tests mock):
 *
 * ```ts
 * const stores = await createRedisStores({ client, subscriberClient });
 * ```
 *
 * Pub/sub needs a dedicated subscriber connection (a Redis
 * connection in subscribe mode cannot run regular commands). If
 * `subscriberClient` is omitted, `client.duplicate()` is used.
 *
 * Key layout (prefix configurable, default `restless:`):
 * - `restless:session:<id>` — JSON {@link StoredSession}, PX = session TTL
 * - `restless:idem:<scope>` — JSON idempotency record; claims use
 *   `SET … PX … NX` so exactly one node wins a key
 * - channel `restless:publish` (the server's `pubsubChannel` option)
 *
 * Honest status: this adapter is unit-tested against a mocked
 * ioredis-shaped client. It has NOT been verified against a live
 * Redis server in this repo's CI (no Redis is provisioned there);
 * treat the first live deployment as the verification step and
 * watch `onStoreError`.
 */

import type {
  IdempotencyRecord,
  IdempotencyStore,
  PubSubHandler,
  PubSubStore,
  RestlessStores,
  SessionStore,
  StoredSession,
} from "./stores.js";

/**
 * The subset of the ioredis API the adapter uses, typed
 * structurally so tests (and other Redis clients with the same
 * call shapes) can stand in without ioredis being installed.
 */
export interface RedisLikeClient {
  get(key: string): Promise<string | null>;
  set(key: string, value: string, ...args: (string | number)[]): Promise<string | null>;
  del(...keys: string[]): Promise<number>;
  publish(channel: string, message: string): Promise<number>;
  subscribe(...channels: string[]): Promise<unknown>;
  unsubscribe(...channels: string[]): Promise<unknown>;
  on(event: "message", listener: (channel: string, message: string) => void): unknown;
  removeListener?(event: "message", listener: (channel: string, message: string) => void): unknown;
  duplicate?(): RedisLikeClient;
  quit?(): Promise<unknown>;
  disconnect?(): void;
}

export interface RedisStoresOptions {
  /** Existing client for commands/publishing. Omit to create one
   *  from `url` via a dynamic `import("ioredis")`. */
  client?: RedisLikeClient;
  /** Dedicated subscriber connection. Defaults to
   *  `client.duplicate()`; required if the client cannot duplicate. */
  subscriberClient?: RedisLikeClient;
  /** Redis URL passed to ioredis when creating a client. */
  url?: string;
  /** Key prefix. Default "restless:". Give each app/environment its
   *  own prefix if they share one Redis. */
  prefix?: string;
}

const DEFAULT_PREFIX = "restless:";

function parseRecord<T>(raw: string | null): T | null {
  if (raw === null) return null;
  try {
    return JSON.parse(raw) as T;
  } catch {
    return null; // corrupt/foreign value: treat as absent, overwrite on write
  }
}

export class RedisSessionStore implements SessionStore {
  constructor(
    private readonly client: RedisLikeClient,
    private readonly prefix: string = DEFAULT_PREFIX,
  ) {}

  private key(sessionId: string): string {
    return `${this.prefix}session:${sessionId}`;
  }

  async get(sessionId: string): Promise<StoredSession | null> {
    return parseRecord<StoredSession>(await this.client.get(this.key(sessionId)));
  }

  async set(session: StoredSession, ttlMs?: number): Promise<void> {
    const value = JSON.stringify(session);
    if (ttlMs === undefined) await this.client.set(this.key(session.id), value);
    else await this.client.set(this.key(session.id), value, "PX", Math.max(1, Math.round(ttlMs)));
  }

  async delete(sessionId: string): Promise<void> {
    await this.client.del(this.key(sessionId));
  }
}

export class RedisIdempotencyStore implements IdempotencyStore {
  constructor(
    private readonly client: RedisLikeClient,
    private readonly prefix: string = DEFAULT_PREFIX,
  ) {}

  private key(scope: string): string {
    return `${this.prefix}idem:${scope}`;
  }

  async get(scope: string): Promise<IdempotencyRecord | null> {
    return parseRecord<IdempotencyRecord>(await this.client.get(this.key(scope)));
  }

  async tryClaim(scope: string, owner: string, ttlMs: number): Promise<boolean> {
    const record: IdempotencyRecord = { state: "pending", owner, createdAt: Date.now() };
    // SET NX PX: atomic claim — exactly one node wins, and a crashed
    // owner's claim expires instead of blocking the key forever.
    const reply = await this.client.set(
      this.key(scope),
      JSON.stringify(record),
      "PX",
      Math.max(1, Math.round(ttlMs)),
      "NX",
    );
    return reply === "OK";
  }

  async complete(scope: string, result: unknown, ttlMs: number): Promise<void> {
    const record: IdempotencyRecord = { state: "done", result, createdAt: Date.now() };
    await this.client.set(
      this.key(scope),
      JSON.stringify(record),
      "PX",
      Math.max(1, Math.round(ttlMs)),
    );
  }

  async release(scope: string, owner: string): Promise<void> {
    // Only the owning pending claim may be dropped. GET-then-DEL is
    // not atomic; the residual race (claim expires, another node
    // re-claims, then this DEL lands) needs the pending TTL to lapse
    // mid-failure-handling, which the TTL sizing guidance (longer
    // than your longest handler) already rules out in practice.
    const record = await this.get(scope);
    if (record?.state === "pending" && record.owner === owner) {
      await this.client.del(this.key(scope));
    }
  }
}

export class RedisPubSub implements PubSubStore {
  private handlers = new Map<string, Set<PubSubHandler>>();
  private listening = false;

  constructor(
    private readonly publisher: RedisLikeClient,
    private readonly subscriber: RedisLikeClient,
  ) {}

  private ensureListener(): void {
    if (this.listening) return;
    this.listening = true;
    this.subscriber.on("message", (channel, message) => {
      const handlers = this.handlers.get(channel);
      if (!handlers) return;
      for (const handler of [...handlers]) {
        try {
          handler(message);
        } catch {
          // A broken subscriber must not break delivery to the rest.
        }
      }
    });
  }

  async publish(channel: string, message: string): Promise<void> {
    await this.publisher.publish(channel, message);
  }

  async subscribe(channel: string, handler: PubSubHandler): Promise<() => Promise<void>> {
    this.ensureListener();
    let handlers = this.handlers.get(channel);
    if (!handlers) {
      handlers = new Set();
      this.handlers.set(channel, handlers);
      await this.subscriber.subscribe(channel);
    }
    handlers.add(handler);
    return async () => {
      handlers.delete(handler);
      if (handlers.size === 0) {
        this.handlers.delete(channel);
        await this.subscriber.unsubscribe(channel);
      }
    };
  }

  /** Closes the subscriber connection only; the command client is
   *  the caller's (or `createRedisStores`' returned `close`). */
  async close(): Promise<void> {
    this.handlers.clear();
    if (this.subscriber.quit) await this.subscriber.quit();
    else this.subscriber.disconnect?.();
  }
}

export interface RedisStores extends Required<RestlessStores> {
  /** Close connections this factory created (or duplicated). A
   *  caller-supplied `client` is left open — it stays yours. */
  close(): Promise<void>;
}

/**
 * Build session + idempotency + pubsub stores backed by Redis.
 * Loads `ioredis` (optional peer) only when no client is supplied.
 */
export async function createRedisStores(options: RedisStoresOptions = {}): Promise<RedisStores> {
  const prefix = options.prefix ?? DEFAULT_PREFIX;
  let client = options.client;
  let ownClient = false;
  if (!client) {
    let RedisCtor: new (url?: string) => RedisLikeClient;
    try {
      // Dynamic import: ioredis is an optional peer, never a hard dep.
      // The specifier is intentionally not a literal type dependency.
      const specifier = "ioredis";
      const mod = (await import(/* @vite-ignore */ specifier)) as {
        default?: new (url?: string) => RedisLikeClient;
      };
      if (!mod.default) throw new Error("ioredis module has no default export");
      RedisCtor = mod.default;
    } catch (e) {
      throw new Error(
        "createRedisStores: no client supplied and the optional peer " +
          `dependency "ioredis" could not be loaded (${e instanceof Error ? e.message : String(e)}). ` +
          "Install it (`npm install ioredis`) or pass { client, subscriberClient }.",
      );
    }
    client = options.url ? new RedisCtor(options.url) : new RedisCtor();
    ownClient = true;
  }

  let subscriber = options.subscriberClient;
  let ownSubscriber = false;
  if (!subscriber) {
    if (!client.duplicate) {
      throw new Error(
        "createRedisStores: pub/sub needs a dedicated subscriber connection; " +
          "pass { subscriberClient } (the supplied client has no duplicate()).",
      );
    }
    subscriber = client.duplicate();
    ownSubscriber = true;
  }

  const pubsub = new RedisPubSub(client, subscriber);
  return {
    session: new RedisSessionStore(client, prefix),
    idempotency: new RedisIdempotencyStore(client, prefix),
    pubsub,
    async close(): Promise<void> {
      if (ownSubscriber) await pubsub.close();
      if (ownClient) {
        if (client.quit) await client.quit();
        else client.disconnect?.();
      }
    },
  };
}
