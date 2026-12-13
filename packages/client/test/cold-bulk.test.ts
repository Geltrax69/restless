import { test } from "node:test";
import assert from "node:assert";
import { WebSocket, WebSocketServer } from "ws";
import { createRestlessServer, type RestlessServer } from "@geltraxgt/restless-server";
import { RestlessClient, type WebSocketImpl } from "../src/index.js";

const WS = WebSocket as unknown as WebSocketImpl;

interface Task { id: number; title: string; done: boolean }

function makeServer(opts: Parameters<typeof createRestlessServer>[0] = {}) {
  const state = { tasks: [] as Task[], nextId: 1 };
  const server = createRestlessServer({
    auth: (token) => (token === "good" ? { id: "u1", role: "user" } : null),
    ...opts,
  });
  server.live("tasks", () => state.tasks);
  server.live("me", () => ({ name: "u1" }));
  server.action("createTask", (args: { title: string }) => {
    const task = { id: state.nextId++, title: args.title, done: false };
    state.tasks.push(task);
    return task;
  });
  return { server, state };
}

async function start(server: RestlessServer): Promise<{ url: string; port: number }> {
  const { port } = await server.listen(0);
  return { url: `ws://127.0.0.1:${port}/restless`, port };
}

function client(url: string, opts: ConstructorParameters<typeof RestlessClient>[1] = {}) {
  return new RestlessClient(url, { token: "good", WebSocketImpl: WS, ...opts });
}

async function waitFor(pred: () => boolean, what: string, timeoutMs = 3000): Promise<void> {
  const startAt = Date.now();
  while (!pred()) {
    if (Date.now() - startAt > timeoutMs) throw new Error(`timed out waiting for ${what}`);
    await new Promise((r) => setTimeout(r, 10));
  }
}

test("cold start: live() before connect renders from welcome, no subscribe round trip", async () => {
  const { server, state } = makeServer();
  state.tasks.push({ id: 99, title: "seed", done: false });
  const { url } = await start(server);
  const c = client(url);
  try {
    const seen: Task[][] = [];
    const sub = c.live<Task[]>("tasks", {}, (tasks) => seen.push(tasks));
    const me = c.live<{ name: string }>("me", {}, () => {});
    await c.connect();
    // Snapshots rode the welcome: replicas are populated the moment
    // connect() resolves, with no extra round trip to wait for.
    assert.deepStrictEqual(sub.get(), state.tasks);
    assert.deepStrictEqual(me.get(), { name: "u1" });
    assert.strictEqual(seen.length, 1);
    assert.strictEqual(c.capabilities?.piggyback, true);
    assert.strictEqual(c.capabilities?.batch, true);
    const created = await c.call<Task>("createTask", { title: "after" });
    assert.deepStrictEqual(sub.get()?.at(-1), created);
  } finally {
    c.close();
    await server.close();
  }
});

test("cold start: piggyback forbidden subscription reports via onError, others render", async () => {
  const { server } = makeServer();
  server.live("secret", () => 42, { authorize: () => false });
  const { url } = await start(server);
  const errors: string[] = [];
  const c = client(url, { onError: (e) => errors.push(e.code) });
  try {
    const sub = c.live<Task[]>("tasks", {}, () => {});
    c.live("secret", {}, () => {});
    await c.connect();
    assert.deepStrictEqual(sub.get(), []);
    assert.deepStrictEqual(errors, ["forbidden"]);
  } finally {
    c.close();
    await server.close();
  }
});

test("bootstrap: renders before socket welcome, then socket state reconciles", async () => {
  // Slow auth delays the welcome; bootstrap (custom fetch) is instant.
  const { server, state } = makeServer({
    auth: async (token) => {
      await new Promise((r) => setTimeout(r, 120));
      return token === "good" ? { id: "u1", role: "user" } : null;
    },
  });
  state.tasks.push({ id: 1, title: "from socket", done: false });
  const { url } = await start(server);
  const seen: Task[][] = [];
  let subId = "";
  const c = client(url, {
    bootstrap: {
      fetchImpl: (async () =>
        new Response(
          JSON.stringify({
            type: "bootstrap",
            rev: 1,
            snapshots: [{
              id: subId, query: "tasks", args: {},
              data: [{ id: 0, title: "from bootstrap", done: false }],
              rev: 1,
            }],
            errors: [],
          }),
          { status: 200, headers: { "content-type": "application/json" } },
        )) as typeof fetch,
    },
  });
  try {
    const sub = c.live<Task[]>("tasks", {}, (tasks) => seen.push(tasks));
    subId = sub.id;
    const connecting = c.connect();
    await waitFor(() => seen.length >= 1, "bootstrap render");
    assert.strictEqual(c.connected, false, "bootstrap rendered before welcome");
    assert.deepStrictEqual(seen[0], [{ id: 0, title: "from bootstrap", done: false }]);
    await connecting;
    // Socket snapshot (higher rev) replaces the bootstrap value.
    assert.deepStrictEqual(sub.get(), state.tasks);
    assert.deepStrictEqual(seen.at(-1), state.tasks);
  } finally {
    c.close();
    await server.close();
  }
});

test("bootstrap: slow stale bootstrap never overwrites newer socket state", async () => {
  const { server, state } = makeServer();
  state.tasks.push({ id: 1, title: "v1", done: false });
  const { url, port } = await start(server);
  // Real bootstrap endpoint, but hold the response until released.
  let release!: () => void;
  const gate = new Promise<void>((r) => { release = r; });
  const c = client(url, {
    bootstrap: {
      url: `http://127.0.0.1:${port}/restless/bootstrap`,
      fetchImpl: (async (input: string, init?: RequestInit) => {
        const response = await fetch(input, init);
        const text = await response.text();
        await gate; // socket races ahead and state moves on
        return new Response(text, { status: response.status, headers: response.headers });
      }) as typeof fetch,
    },
  });
  try {
    const seen: Task[][] = [];
    const sub = c.live<Task[]>("tasks", {}, (tasks) => seen.push(tasks));
    await c.connect();
    assert.deepStrictEqual(sub.get(), state.tasks);
    await c.call("createTask", { title: "v2" });
    assert.strictEqual(sub.get()?.length, 2);
    const emitsBefore = seen.length;
    release();
    await new Promise((r) => setTimeout(r, 80));
    assert.strictEqual(sub.get()?.length, 2, "stale bootstrap discarded by rev");
    assert.strictEqual(seen.length, emitsBefore, "no stale emit");
  } finally {
    c.close();
    await server.close();
  }
});

test("bootstrap: real endpoint races connect and renders current state", async () => {
  const { server, state } = makeServer();
  state.tasks.push({ id: 1, title: "seed", done: true });
  const { url } = await start(server);
  const c = client(url, { bootstrap: true });
  try {
    const sub = c.live<Task[]>("tasks", {}, () => {});
    await c.connect();
    await waitFor(() => sub.get() !== undefined, "replica");
    assert.deepStrictEqual(sub.get(), state.tasks);
    await c.call("createTask", { title: "next" });
    assert.strictEqual(sub.get()?.length, 2, "live diffs still apply after bootstrap");
  } finally {
    c.close();
    await server.close();
  }
});

test("bulk: batch applies together with one emit per subscription", async () => {
  const { server, state } = makeServer({ batchWindowMs: 40 });
  const { url } = await start(server);
  const c = client(url);
  try {
    const seen: Task[][] = [];
    const sub = c.live<Task[]>("tasks", {}, (tasks) => seen.push(tasks));
    await c.connect();
    assert.deepStrictEqual(sub.get(), []);
    const emitsBefore = seen.length;
    for (let i = 0; i < 5; i++) {
      state.tasks.push({ id: i + 1, title: `t${i}`, done: false });
      await server.publish("tasks");
    }
    await waitFor(() => (sub.get()?.length ?? 0) === 5, "batched state");
    await new Promise((r) => setTimeout(r, 80));
    assert.strictEqual(seen.length, emitsBefore + 1, "five publishes, one emit");
    assert.deepStrictEqual(seen.at(-1), state.tasks);
  } finally {
    c.close();
    await server.close();
  }
});

test("bulk: compressed frames and bulk snapshot fallback update the replica", async () => {
  const state = {
    doc: { rows: Array.from({ length: 120 }, (_, i) => ({ id: i, text: `row-${i}-${"a".repeat(30)}` })) },
  };
  const server = createRestlessServer({ compressionThresholdBytes: 256, batchWindowMs: 0 });
  server.live("doc", () => state.doc);
  const { url } = await start(server);
  const c = new RestlessClient(url, { WebSocketImpl: WS });
  try {
    const sub = c.live<typeof state.doc>("doc", {}, () => {});
    await c.connect();
    assert.deepStrictEqual(sub.get(), state.doc, "compressed welcome snapshot applied");
    state.doc = { rows: state.doc.rows.map((r) => ({ id: r.id, text: `new-${r.id}-${"b".repeat(30)}` })) };
    await server.publish("doc");
    await waitFor(() => sub.get()?.rows[0].text.startsWith("new-") ?? false, "bulk snapshot");
    assert.deepStrictEqual(sub.get(), state.doc);
  } finally {
    c.close();
    await server.close();
  }
});

test("compat: old server ignoring piggyback/capabilities still works via subscribe", async () => {
  // Minimal old-protocol server: plain welcome (no snapshots/caps),
  // snapshot only after an explicit subscribe frame.
  const wss = new WebSocketServer({ port: 0 });
  const hellos: Record<string, unknown>[] = [];
  wss.on("connection", (socket) => {
    let seq = 0;
    socket.on("message", (raw) => {
      const frame = JSON.parse(raw.toString()) as Record<string, unknown>;
      if (frame.type === "hello") {
        hellos.push(frame);
        socket.send(JSON.stringify({ type: "welcome", sessionId: "old-1", seq: 0, resumed: false }));
      } else if (frame.type === "subscribe") {
        socket.send(JSON.stringify({
          type: "snapshot", id: frame.id, query: frame.query, args: frame.args,
          data: [{ id: 1, title: "old server", done: false }], seq: ++seq,
        }));
      } else if (frame.type === "ping") {
        socket.send(JSON.stringify({ type: "pong", t: frame.t }));
      }
    });
  });
  await new Promise<void>((r) => wss.once("listening", r));
  const port = (wss.address() as { port: number }).port;
  const c = client(`ws://127.0.0.1:${port}/restless`);
  try {
    const sub = c.live<Task[]>("tasks", {}, () => {});
    await c.connect();
    await waitFor(() => sub.get() !== undefined, "snapshot via subscribe fallback");
    assert.deepStrictEqual(sub.get(), [{ id: 1, title: "old server", done: false }]);
    assert.strictEqual(c.capabilities, null, "old server negotiated nothing");
    // The hello did offer piggyback + capabilities; old server ignored them.
    assert.ok(Array.isArray(hellos[0].subscriptions));
    assert.ok(hellos[0].capabilities);
    await c.ping();
  } finally {
    c.close();
    await new Promise<void>((r) => wss.close(() => r()));
  }
});

test("resume: reconnect hello carries resumeToken and piggybacked subs", async () => {
  const { server, state } = makeServer();
  const { url } = await start(server);
  const c = client(url, { reconnect: { initialDelayMs: 30, maxDelayMs: 60 } });
  try {
    const seen: number[] = [];
    const sub = c.live<Task[]>("tasks", {}, (tasks) => seen.push(tasks.length));
    await c.connect();
    await c.call("createTask", { title: "one" });
    c.disconnect();
    await waitFor(() => !c.connected, "disconnected");
    state.tasks.push({ id: 50, title: "away", done: false });
    await server.publish("tasks");
    await waitFor(() => c.connected, "reconnected");
    await waitFor(() => (sub.get()?.length ?? 0) === 2, "replayed state");
    assert.deepStrictEqual(sub.get(), state.tasks);
    assert.ok(seen.includes(2));
  } finally {
    c.close();
    await server.close();
  }
});
