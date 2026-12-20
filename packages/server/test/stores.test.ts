import { test } from "node:test";
import assert from "node:assert";
import { WebSocket } from "ws";
import { applyPatch, type DiffFrame, type ServerFrame } from "@geltraxgt/restless-protocol";
import { createRestlessServer, createMemoryStores, type RestlessServer } from "../src/index.js";
import {
  MemoryIdempotencyStore,
  MemoryPubSub,
  MemorySessionStore,
} from "../src/stores.js";

/* Minimal raw-frame client (same shape as server.test.ts). */
class Raw {
  frames: ServerFrame[] = [];
  private waiters: { pred: (f: ServerFrame) => boolean; resolve: (f: ServerFrame) => void }[] = [];
  private ws: WebSocket;

  constructor(url: string) {
    this.ws = new WebSocket(url);
    this.ws.on("message", (raw) => {
      const frame = JSON.parse(raw.toString()) as ServerFrame;
      this.frames.push(frame);
      this.waiters = this.waiters.filter((w) => {
        if (w.pred(frame)) {
          w.resolve(frame);
          return false;
        }
        return true;
      });
    });
  }

  async open(): Promise<void> {
    await new Promise<void>((resolve, reject) => {
      this.ws.once("open", resolve);
      this.ws.once("error", reject);
    });
  }

  send(frame: unknown): void {
    this.ws.send(JSON.stringify(frame));
  }

  waitFor(pred: (f: ServerFrame) => boolean, what = "frame"): Promise<ServerFrame> {
    const existing = this.frames.find(pred);
    if (existing) return Promise.resolve(existing);
    return new Promise((resolve, reject) => {
      const timer = setTimeout(
        () => reject(new Error(`timed out waiting for ${what}; got ${JSON.stringify(this.frames)}`)),
        3000,
      );
      this.waiters.push({
        pred,
        resolve: (f) => {
          clearTimeout(timer);
          resolve(f);
        },
      });
    });
  }

  async hello(extra: Record<string, unknown> = {}): Promise<ServerFrame> {
    this.send({ type: "hello", protocol: 1, ...extra });
    return this.waitFor((f) => f.type === "welcome", "welcome");
  }

  close(): void {
    this.ws.close();
  }
}

const sleep = (ms: number) => new Promise((r) => setTimeout(r, ms));

/** Two server instances ("nodes") sharing one set of memory stores
 *  and one app-state object — the in-process stand-in for two
 *  processes sharing Redis + a database. */
function twoNodes() {
  const stores = createMemoryStores();
  const state = { tasks: [] as string[], runs: 0 };
  const make = (nodeId: string) => {
    const server = createRestlessServer({ stores, nodeId });
    server.live("tasks", () => [...state.tasks]);
    server.action("add", (args: { title: string }) => {
      state.runs++;
      state.tasks.push(args.title);
      return { title: args.title, count: state.tasks.length };
    });
    return server;
  };
  return { stores, state, a: make("node-a"), b: make("node-b") };
}

async function listen(server: RestlessServer): Promise<string> {
  const { port } = await server.listen(0);
  return `ws://127.0.0.1:${port}/restless`;
}

test("multi-node: mutation on A reaches subscriber on B via pubsub", async () => {
  const { state, a, b } = twoNodes();
  const [urlA, urlB] = [await listen(a), await listen(b)];
  const clientA = new Raw(urlA);
  const clientB = new Raw(urlB);
  try {
    await clientA.open();
    await clientB.open();
    await clientA.hello();
    await clientB.hello();
    clientA.send({ type: "subscribe", id: "s1", query: "tasks", args: {} });
    clientB.send({ type: "subscribe", id: "s1", query: "tasks", args: {} });
    await clientA.waitFor((f) => f.type === "snapshot", "snapshot A");
    const snapB = await clientB.waitFor((f) => f.type === "snapshot", "snapshot B");
    assert.deepEqual((snapB as { data: unknown }).data, []);

    // Mutate through node A only.
    clientA.send({
      type: "action",
      id: "a1",
      name: "add",
      args: { title: "from-a" },
      idempotencyKey: "k1",
    });
    await clientA.waitFor((f) => f.type === "ack", "ack A");

    const diffB = await clientB.waitFor((f) => f.type === "diff", "diff on B");
    const replica = applyPatch([], (diffB as DiffFrame).patch);
    assert.deepEqual(replica, ["from-a"]);
    assert.deepEqual(state.tasks, ["from-a"]);

    // A's own subscriber got exactly one diff (its own pubsub echo
    // must not double-deliver), B likewise.
    await sleep(50);
    assert.equal(clientA.frames.filter((f) => f.type === "diff").length, 1);
    assert.equal(clientB.frames.filter((f) => f.type === "diff").length, 1);
  } finally {
    clientA.close();
    clientB.close();
    await a.close();
    await b.close();
  }
});

test("multi-node: publish() on A fans out; query filter is honoured", async () => {
  const { state, a, b } = twoNodes();
  const urlB = await listen(b);
  await a.ready();
  const clientB = new Raw(urlB);
  try {
    await clientB.open();
    await clientB.hello();
    clientB.send({ type: "subscribe", id: "s1", query: "tasks", args: {} });
    await clientB.waitFor((f) => f.type === "snapshot", "snapshot B");

    // External write (another service, a cron) + publish on A for a
    // different query: no diff. Then the right query: diff arrives.
    state.tasks.push("external");
    await a.publish("something-else");
    await sleep(50);
    assert.equal(clientB.frames.filter((f) => f.type === "diff").length, 0);

    await a.publish("tasks");
    const diffB = await clientB.waitFor((f) => f.type === "diff", "diff on B");
    assert.deepEqual(applyPatch([], (diffB as DiffFrame).patch), ["external"]);
  } finally {
    clientB.close();
    await a.close();
    await b.close();
  }
});

test("multi-node: malformed pubsub traffic is ignored", async () => {
  const { stores, state, a, b } = twoNodes();
  const urlB = await listen(b);
  const clientB = new Raw(urlB);
  try {
    await clientB.open();
    await clientB.hello();
    clientB.send({ type: "subscribe", id: "s1", query: "tasks", args: {} });
    await clientB.waitFor((f) => f.type === "snapshot", "snapshot B");

    await stores.pubsub.publish("restless:publish", "not json at all");
    await stores.pubsub.publish("restless:publish", JSON.stringify({ origin: 42 }));
    state.tasks.push("still-works");
    await a.publish();
    const diffB = await clientB.waitFor((f) => f.type === "diff", "diff on B");
    assert.deepEqual(applyPatch([], (diffB as DiffFrame).patch), ["still-works"]);
  } finally {
    clientB.close();
    await a.close();
    await b.close();
  }
});

test("shared idempotency: duplicate on another node returns original, handler runs once", async () => {
  const { state, a, b } = twoNodes();
  const ctx = { user: { id: "u1" }, sessionId: "s-a" };
  try {
    const first = await a.runAction("add", { title: "once" }, ctx, "key-1");
    // Same user + action + key, different node and session.
    const second = await b.runAction(
      "add",
      { title: "once" },
      { user: { id: "u1" }, sessionId: "s-b" },
      "key-1",
    );
    assert.deepEqual(second, first);
    assert.equal(state.runs, 1);
    assert.deepEqual(state.tasks, ["once"]);

    // Concurrent duplicates across nodes: still one run.
    const [r1, r2] = await Promise.all([
      a.runAction("add", { title: "race" }, ctx, "key-2"),
      b.runAction("add", { title: "race" }, ctx, "key-2"),
    ]);
    assert.deepEqual(r1, r2);
    assert.equal(state.runs, 2);
  } finally {
    await a.close();
    await b.close();
  }
});

test("shared idempotency: failure releases the claim so a retry on another node succeeds", async () => {
  const stores = createMemoryStores();
  let attempts = 0;
  const make = (nodeId: string) => {
    const server = createRestlessServer({ stores, nodeId });
    server.action("flaky", () => {
      attempts++;
      if (attempts === 1) throw new Error("boom");
      return { attempts };
    });
    return server;
  };
  const a = make("node-a");
  const b = make("node-b");
  const ctx = { user: { id: "u1" }, sessionId: "s" };
  try {
    await assert.rejects(() => a.runAction("flaky", {}, ctx, "k"), /boom/);
    const result = await b.runAction("flaky", {}, ctx, "k");
    assert.deepEqual(result, { attempts: 2 });
  } finally {
    await a.close();
    await b.close();
  }
});

test("shared idempotency: a stuck pending claim surfaces as conflict, handler not run", async () => {
  const stores = createMemoryStores();
  let runs = 0;
  const server = createRestlessServer({
    stores,
    nodeId: "node-a",
    idempotencyPendingTtlMs: 40,
    idempotencyPollMs: 5,
  });
  server.action("add", () => {
    runs++;
    return runs;
  });
  try {
    // Another (crashed/stuck) owner holds the claim for this scope.
    const scope = "u1\nadd\nstuck";
    assert.equal(await stores.idempotency.tryClaim(scope, "dead-node", 60_000), true);
    await assert.rejects(
      () => server.runAction("add", {}, { user: { id: "u1" }, sessionId: "s" }, "stuck"),
      (e: unknown) => (e as { code?: string }).code === "conflict",
    );
    assert.equal(runs, 0);
  } finally {
    await server.close();
  }
});

test("shared session: resume on node B replays diffs buffered while disconnected from A", async () => {
  const { state, a, b } = twoNodes();
  const [urlA, urlB] = [await listen(a), await listen(b)];
  const clientA = new Raw(urlA);
  let clientB: Raw | undefined;
  try {
    await clientA.open();
    const welcome = (await clientA.hello({ capabilities: {} })) as { sessionId: string; seq: number; resumeToken: string };
    clientA.send({ type: "subscribe", id: "s1", query: "tasks", args: {} });
    const snap = (await clientA.waitFor((f) => f.type === "snapshot", "snapshot")) as {
      seq: number;
      data: unknown;
    };
    assert.deepEqual(snap.data, []);
    clientA.close();
    await sleep(30); // let A observe the disconnect
    await a.flushStores();

    // While the client is gone, state changes and node B publishes;
    // node A (which holds the session) buffers the diff and persists.
    state.tasks.push("while-away");
    await b.publish();
    await sleep(30);
    await a.flushStores();

    // Reconnect to node B with sessionId + lastSeq: resumed, replay.
    clientB = new Raw(urlB);
    await clientB.open();
    const welcomeB = (await clientB.hello({
      sessionId: welcome.sessionId,
      lastSeq: snap.seq,
      resumeToken: welcome.resumeToken,
    })) as { sessionId: string; seq: number; resumed: boolean };
    assert.equal(welcomeB.sessionId, welcome.sessionId);
    assert.equal(welcomeB.resumed, true);
    const replayed = await clientB.waitFor((f) => f.type === "diff", "replayed diff");
    assert.equal((replayed as { seq: number }).seq, snap.seq + 1);
    assert.deepEqual(applyPatch([], (replayed as DiffFrame).patch), ["while-away"]);

    // The restored subscription is live on B: a mutation on A diffs it.
    await a.runAction("add", { title: "after-resume" }, { user: null, sessionId: "x" }, "k9");
    const live = await clientB.waitFor(
      (f) => f.type === "diff" && (f as { seq: number }).seq === snap.seq + 2,
      "live diff after resume",
    );
    assert.deepEqual(
      applyPatch(["while-away"], (live as DiffFrame).patch),
      ["while-away", "after-resume"],
    );
  } finally {
    clientA.close();
    clientB?.close();
    await a.close();
    await b.close();
  }
});

test("memory stores: session TTL, idempotency claim/release, pubsub unsubscribe, eviction", async () => {
  const sessions = new MemorySessionStore();
  await sessions.set(
    { id: "s1", user: { id: "u" }, seq: 3, buffer: [], subscriptions: [], updatedAt: 1 },
    20,
  );
  assert.equal((await sessions.get("s1"))?.seq, 3);
  await sleep(30);
  assert.equal(await sessions.get("s1"), null);

  const idem = new MemoryIdempotencyStore(2);
  assert.equal(await idem.tryClaim("k", "owner-1", 1000), true);
  assert.equal(await idem.tryClaim("k", "owner-2", 1000), false);
  await idem.release("k", "owner-2"); // not the owner: no-op
  assert.equal((await idem.get("k"))?.state, "pending");
  await idem.release("k", "owner-1");
  assert.equal(await idem.get("k"), null);
  assert.equal(await idem.tryClaim("k", "owner-2", 1000), true);
  await idem.complete("k", { ok: true }, 1000);
  assert.deepEqual(await idem.get("k"), {
    state: "done",
    result: { ok: true },
    createdAt: (await idem.get("k"))!.createdAt,
  });
  await idem.release("k", "owner-2"); // settled records are not released
  assert.equal((await idem.get("k"))?.state, "done");
  // Bounded: oldest evicts first.
  await idem.complete("k2", 2, 1000);
  await idem.complete("k3", 3, 1000);
  assert.equal(await idem.get("k"), null);
  assert.equal(idem.size, 2);

  const pubsub = new MemoryPubSub();
  const seen: string[] = [];
  const unsubscribe = await pubsub.subscribe("chan", (m) => seen.push(m));
  await pubsub.publish("chan", "one");
  await sleep(5);
  await unsubscribe();
  await pubsub.publish("chan", "two");
  await sleep(5);
  assert.deepEqual(seen, ["one"]);
});
