import { test } from "node:test";
import assert from "node:assert";
import {
  RedisIdempotencyStore,
  RedisPubSub,
  RedisSessionStore,
  createRedisStores,
  type RedisLikeClient,
} from "../src/redis.js";

/**
 * In-memory fake with ioredis call shapes: SET … PX … NX semantics,
 * lazy PX expiry, publish/subscribe across duplicated connections.
 * This mocks the client only — it is NOT a live Redis (none is
 * available in CI; see docs/multi-node.md, "UNVERIFIED live Redis").
 */
interface Backend {
  kv: Map<string, { value: string; expiresAt: number | null }>;
  subscribers: Map<string, Set<FakeRedis>>;
}

class FakeRedis implements RedisLikeClient {
  calls: unknown[][] = [];
  quitCalled = false;
  private listeners: ((channel: string, message: string) => void)[] = [];
  private channels = new Set<string>();

  constructor(private backend: Backend = { kv: new Map(), subscribers: new Map() }) {}

  private live(key: string): string | null {
    const entry = this.backend.kv.get(key);
    if (!entry) return null;
    if (entry.expiresAt !== null && entry.expiresAt <= Date.now()) {
      this.backend.kv.delete(key);
      return null;
    }
    return entry.value;
  }

  async get(key: string): Promise<string | null> {
    this.calls.push(["get", key]);
    return this.live(key);
  }

  async set(key: string, value: string, ...args: (string | number)[]): Promise<string | null> {
    this.calls.push(["set", key, value, ...args]);
    let expiresAt: number | null = null;
    let nx = false;
    for (let i = 0; i < args.length; i++) {
      if (args[i] === "PX") expiresAt = Date.now() + Number(args[++i]);
      else if (args[i] === "NX") nx = true;
    }
    if (nx && this.live(key) !== null) return null;
    this.backend.kv.set(key, { value, expiresAt });
    return "OK";
  }

  async del(...keys: string[]): Promise<number> {
    this.calls.push(["del", ...keys]);
    let n = 0;
    for (const key of keys) if (this.backend.kv.delete(key)) n++;
    return n;
  }

  async publish(channel: string, message: string): Promise<number> {
    this.calls.push(["publish", channel, message]);
    const subs = this.backend.subscribers.get(channel);
    if (!subs) return 0;
    for (const sub of [...subs]) sub.deliver(channel, message);
    return subs.size;
  }

  async subscribe(...channels: string[]): Promise<unknown> {
    this.calls.push(["subscribe", ...channels]);
    for (const channel of channels) {
      this.channels.add(channel);
      let subs = this.backend.subscribers.get(channel);
      if (!subs) {
        subs = new Set();
        this.backend.subscribers.set(channel, subs);
      }
      subs.add(this);
    }
    return channels.length;
  }

  async unsubscribe(...channels: string[]): Promise<unknown> {
    this.calls.push(["unsubscribe", ...channels]);
    for (const channel of channels) {
      this.channels.delete(channel);
      this.backend.subscribers.get(channel)?.delete(this);
    }
    return channels.length;
  }

  on(_event: "message", listener: (channel: string, message: string) => void): unknown {
    this.listeners.push(listener);
    return this;
  }

  private deliver(channel: string, message: string): void {
    if (!this.channels.has(channel)) return;
    for (const listener of this.listeners) listener(channel, message);
  }

  duplicate(): RedisLikeClient {
    return new FakeRedis(this.backend);
  }

  async quit(): Promise<unknown> {
    this.quitCalled = true;
    return "OK";
  }
}

const sleep = (ms: number) => new Promise((r) => setTimeout(r, ms));

test("redis session store: prefixed keys, JSON round-trip, PX ttl, delete", async () => {
  const client = new FakeRedis();
  const store = new RedisSessionStore(client, "app:");
  const session = {
    id: "s1",
    user: { id: "u1" },
    seq: 7,
    buffer: [],
    subscriptions: [{ id: "q1", query: "tasks", args: {}, lastSent: [], hasSent: true }],
    ownerNode: "node-a",
    updatedAt: 123,
  };
  await store.set(session, 5000);
  const setCall = client.calls.find((c) => c[0] === "set")!;
  assert.equal(setCall[1], "app:session:s1");
  assert.deepEqual(setCall.slice(3), ["PX", 5000]);
  assert.deepEqual(await store.get("s1"), session);

  await store.set({ ...session, id: "s2" }, 15);
  await sleep(25);
  assert.equal(await store.get("s2"), null); // PX expiry honoured

  await store.delete("s1");
  assert.equal(await store.get("s1"), null);
  assert.equal(await store.get("never-existed"), null);
});

test("redis idempotency store: NX claim is exclusive, complete/release semantics", async () => {
  const client = new FakeRedis();
  const store = new RedisIdempotencyStore(client);
  assert.equal(await store.tryClaim("u\nadd\nk", "node-a", 1000), true);
  const claimCall = client.calls.find((c) => c[0] === "set")!;
  assert.equal(claimCall[1], "restless:idem:u\nadd\nk");
  assert.deepEqual(claimCall.slice(3), ["PX", 1000, "NX"]);
  assert.equal(await store.tryClaim("u\nadd\nk", "node-b", 1000), false);

  await store.release("u\nadd\nk", "node-b"); // not the owner: no-op
  assert.equal((await store.get("u\nadd\nk"))?.state, "pending");

  await store.complete("u\nadd\nk", { id: 1 }, 60_000);
  assert.deepEqual((await store.get("u\nadd\nk"))?.state, "done");
  assert.deepEqual(
    ((await store.get("u\nadd\nk")) as { result: unknown }).result,
    { id: 1 },
  );
  await store.release("u\nadd\nk", "node-a"); // settled: not released
  assert.equal((await store.get("u\nadd\nk"))?.state, "done");

  // Owner release frees the key for a retry claim.
  assert.equal(await store.tryClaim("k2", "node-a", 1000), true);
  await store.release("k2", "node-a");
  assert.equal(await store.tryClaim("k2", "node-b", 1000), true);

  // Corrupt/foreign values read as absent rather than throwing.
  await client.set("restless:idem:bad", "not json{");
  assert.equal(await store.get("bad"), null);
});

test("redis pubsub: delivery across connections, unsubscribe stops it", async () => {
  const backend: Backend = { kv: new Map(), subscribers: new Map() };
  const pubA = new FakeRedis(backend);
  const subB = new FakeRedis(backend);
  const a = new RedisPubSub(pubA, new FakeRedis(backend));
  const b = new RedisPubSub(new FakeRedis(backend), subB);

  const seen: string[] = [];
  const unsubscribe = await b.subscribe("restless:publish", (m) => seen.push(m));
  await a.publish("restless:publish", "hello");
  assert.deepEqual(seen, ["hello"]);

  await unsubscribe();
  await a.publish("restless:publish", "again");
  assert.deepEqual(seen, ["hello"]);
  assert.ok(subB.calls.some((c) => c[0] === "unsubscribe"));
});

test("createRedisStores: supplied clients need no ioredis; duplicate() used for subscriber", async () => {
  const client = new FakeRedis();
  const stores = await createRedisStores({ client, prefix: "x:" });
  await stores.session.set(
    { id: "s", user: null, seq: 0, buffer: [], subscriptions: [], updatedAt: 0 },
    1000,
  );
  assert.equal((await stores.session.get("s"))?.id, "s");
  assert.equal(await stores.idempotency.tryClaim("k", "n", 1000), true);

  const seen: string[] = [];
  await stores.pubsub.subscribe("chan", (m) => seen.push(m));
  await stores.pubsub.publish("chan", "ping");
  assert.deepEqual(seen, ["ping"]);

  await stores.close();
  // Caller-supplied client stays open; the duplicated subscriber is closed.
  assert.equal(client.quitCalled, false);
});

test("createRedisStores: clear errors when subscriber cannot be derived", async () => {
  const noDuplicate: RedisLikeClient = {
    get: async () => null,
    set: async () => "OK",
    del: async () => 0,
    publish: async () => 0,
    subscribe: async () => 0,
    unsubscribe: async () => 0,
    on: () => undefined,
  };
  await assert.rejects(
    () => createRedisStores({ client: noDuplicate }),
    /subscriberClient/,
  );
});

test("createRedisStores: without a client and without ioredis installed, says how to fix it", async () => {
  // ioredis is an optional peer and is not installed in this repo;
  // the dynamic import must fail with guidance, not a bare
  // ERR_MODULE_NOT_FOUND. (If a future dev install adds ioredis,
  // this test needs a live Redis instead — that is the point.)
  await assert.rejects(() => createRedisStores({ url: "redis://127.0.0.1:6399" }), (e: unknown) => {
    const message = e instanceof Error ? e.message : String(e);
    return /ioredis/.test(message) && /npm install ioredis/.test(message);
  });
});
