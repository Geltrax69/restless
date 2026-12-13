import { test } from "node:test";
import assert from "node:assert";
import { get, request } from "node:http";
import { inflateSync } from "node:zlib";
import { WebSocket } from "ws";
import { applyPatch, type ServerFrame } from "@geltraxgt/restless-protocol";
import { createRestlessServer, type RestlessServer } from "../src/index.js";

/* Raw frame-level client (same shape as server.test.ts). */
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
        if (w.pred(frame)) { w.resolve(frame); return false; }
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
  send(frame: unknown): void { this.ws.send(JSON.stringify(frame)); }
  waitFor(pred: (f: ServerFrame) => boolean, what = "frame"): Promise<ServerFrame> {
    const existing = this.frames.find(pred);
    if (existing) return Promise.resolve(existing);
    return new Promise((resolve, reject) => {
      const timer = setTimeout(
        () => reject(new Error(`timed out waiting for ${what}; got ${JSON.stringify(this.frames)}`)),
        3000,
      );
      this.waiters.push({ pred, resolve: (f) => { clearTimeout(timer); resolve(f); } });
    });
  }
  close(): void { this.ws.terminate(); }
}

const CAPS = { piggyback: true, batch: true, compression: "zlib", bulkSnapshot: true } as const;

async function withServer(
  server: RestlessServer,
  fn: (url: string, port: number) => Promise<void>,
): Promise<void> {
  const { port } = await server.listen(0);
  try {
    await fn(`ws://127.0.0.1:${port}/restless`, port);
  } finally {
    await server.close();
  }
}

function boardServer(opts: Parameters<typeof createRestlessServer>[0] = {}) {
  const state = {
    tasks: [{ id: 1, title: "one", done: false }],
    me: { name: "u1" },
    creates: 0,
  };
  const server = createRestlessServer({
    auth: (token) => (token === "good" ? { id: "u1", role: "user" } : token === "admin" ? { id: "root", role: "admin" } : null),
    ...opts,
  });
  server.live("tasks", () => state.tasks);
  server.live("me", () => state.me);
  server.live("secret", () => 42, {
    authorize: (ctx) => (ctx.user as { role: string }).role === "admin",
  });
  server.action("createTask", (args: { title: string }) => {
    state.creates++;
    const task = { id: state.tasks.length + 1, title: args.title, done: false };
    state.tasks.push(task);
    return task;
  });
  return { server, state };
}

test("cold start: piggybacked hello returns snapshots in the first frame", async () => {
  const { server, state } = boardServer();
  await withServer(server, async (url) => {
    const raw = new Raw(url);
    await raw.open();
    raw.send({
      type: "hello", protocol: 1, token: "good",
      subscriptions: [
        { id: "s1", query: "tasks", args: {} },
        { id: "s2", query: "me", args: {} },
        { id: "s3", query: "secret", args: {} },
        { id: "s4", query: "nope", args: {} },
      ],
      capabilities: CAPS,
    });
    const welcome = await raw.waitFor((f) => f.type === "welcome");
    assert.strictEqual(raw.frames[0], welcome, "welcome is the first server frame");
    assert.strictEqual(welcome.type, "welcome");
    if (welcome.type !== "welcome") return;
    assert.strictEqual(welcome.resumed, false);
    assert.strictEqual(typeof welcome.resumeToken, "string");
    assert.strictEqual(welcome.capabilities?.batch, true);
    assert.strictEqual(welcome.capabilities?.compression, "zlib");
    assert.strictEqual(welcome.snapshots?.length, 2, "two snapshots ride the welcome");
    assert.deepStrictEqual(welcome.snapshots?.[0].data, state.tasks);
    assert.deepStrictEqual(welcome.snapshots?.[1].data, state.me);
    assert.ok((welcome.snapshots?.[0].seq ?? 0) < (welcome.snapshots?.[1].seq ?? 0));
    assert.strictEqual(welcome.seq, welcome.snapshots?.[1].seq);
    assert.ok((welcome.snapshots?.[0].rev ?? 0) > 0);
    const errors = welcome.subscriptionErrors ?? [];
    assert.deepStrictEqual(errors.map((e) => [e.id, e.code]), [["s3", "forbidden"], ["s4", "not_found"]]);
    // No separate snapshot frames follow.
    await new Promise((r) => setTimeout(r, 60));
    assert.strictEqual(raw.frames.filter((f) => f.type === "snapshot").length, 0);
    // Piggybacked subscriptions are live: publish diffs to them.
    state.tasks.push({ id: 2, title: "two", done: false });
    await server.publish("tasks");
    const diffOrBatch = await raw.waitFor((f) => f.type === "diff" || f.type === "batch", "live diff");
    const diffs = diffOrBatch.type === "batch" ? diffOrBatch.frames : [diffOrBatch];
    const diff = diffs.find((f) => f.type === "diff");
    assert.ok(diff && diff.type === "diff");
    assert.deepStrictEqual(
      applyPatch([{ id: 1, title: "one", done: false }], diff.type === "diff" ? diff.patch : []),
      state.tasks,
    );
    raw.close();
  });
});

test("cold start: auth failure with piggyback is still one error frame", async () => {
  const { server } = boardServer();
  await withServer(server, async (url) => {
    const raw = new Raw(url);
    await raw.open();
    raw.send({
      type: "hello", protocol: 1, token: "bad",
      subscriptions: [{ id: "s1", query: "tasks", args: {} }],
      capabilities: CAPS,
    });
    const frame = await raw.waitFor((f) => f.type === "error" || f.type === "welcome");
    assert.strictEqual(frame.type === "error" && frame.code, "unauthorized");
    raw.close();
  });
});

test("resume via resumeToken + piggyback: replay, no redundant snapshot", async () => {
  const { server, state } = boardServer();
  await withServer(server, async (url) => {
    const first = new Raw(url);
    await first.open();
    first.send({
      type: "hello", protocol: 1, token: "good",
      subscriptions: [{ id: "s1", query: "tasks", args: {} }],
      capabilities: CAPS,
    });
    const welcome = await first.waitFor((f) => f.type === "welcome");
    assert.strictEqual(welcome.type, "welcome");
    if (welcome.type !== "welcome") return;
    const lastSeq = welcome.seq;
    first.close();
    await new Promise((r) => setTimeout(r, 30));

    state.tasks.push({ id: 2, title: "while away", done: false });
    await server.publish("tasks");

    const second = new Raw(url);
    await second.open();
    second.send({
      type: "hello", protocol: 1, token: "good",
      resumeToken: welcome.resumeToken, lastSeq,
      subscriptions: [{ id: "s1", query: "tasks", args: {} }],
      capabilities: CAPS,
    });
    const welcome2 = await second.waitFor((f) => f.type === "welcome");
    assert.strictEqual(welcome2.type === "welcome" && welcome2.resumed, true);
    assert.strictEqual(welcome2.type === "welcome" && welcome2.sessionId, welcome.sessionId);
    assert.deepStrictEqual(
      welcome2.type === "welcome" ? welcome2.snapshots : null, [],
      "unchanged resumed subscription gets no snapshot",
    );
    const replay = await second.waitFor((f) => f.type === "diff", "replayed diff");
    assert.deepStrictEqual(
      replay.type === "diff" && applyPatch([{ id: 1, title: "one", done: false }], replay.patch),
      state.tasks,
    );
    second.close();
  });
});

test("bulk: diffs coalesce in the window into one batch, latest state wins", async () => {
  const { server, state } = boardServer({ batchWindowMs: 40 });
  await withServer(server, async (url) => {
    const raw = new Raw(url);
    await raw.open();
    raw.send({
      type: "hello", protocol: 1, token: "good",
      subscriptions: [
        { id: "s1", query: "tasks", args: {} },
        { id: "s2", query: "me", args: {} },
      ],
      capabilities: CAPS,
    });
    await raw.waitFor((f) => f.type === "welcome");
    raw.frames.length = 0;

    // Three publishes inside one window, touching both subs.
    for (let i = 0; i < 3; i++) {
      state.tasks.push({ id: 10 + i, title: `t${i}`, done: false });
      state.me = { name: `u${i}` };
      await server.publish();
    }
    const batch = await raw.waitFor((f) => f.type === "batch", "batch");
    await new Promise((r) => setTimeout(r, 80));
    assert.strictEqual(raw.frames.length, 1, `exactly one frame, got ${JSON.stringify(raw.frames.map((f) => f.type))}`);
    assert.strictEqual(batch.type, "batch");
    if (batch.type !== "batch") return;
    assert.strictEqual(batch.frames.length, 2, "one coalesced frame per subscription");
    const seqs = batch.frames.map((f) => f.seq);
    assert.deepStrictEqual(seqs, [...seqs].sort((a, b) => a - b));
    assert.strictEqual(batch.seq, Math.max(...seqs));
    const tasksDiff = batch.frames.find((f) => f.type === "diff" && f.id === "s1");
    assert.ok(tasksDiff && tasksDiff.type === "diff");
    assert.deepStrictEqual(
      applyPatch([{ id: 1, title: "one", done: false }], tasksDiff.type === "diff" ? tasksDiff.patch : []),
      state.tasks,
      "coalesced diff goes straight to latest state",
    );
    raw.close();
  });
});

test("bulk: action diff + ack share a batch, diff before ack", async () => {
  const { server } = boardServer({ batchWindowMs: 30 });
  await withServer(server, async (url) => {
    const raw = new Raw(url);
    await raw.open();
    raw.send({
      type: "hello", protocol: 1, token: "good",
      subscriptions: [{ id: "s1", query: "tasks", args: {} }],
      capabilities: CAPS,
    });
    await raw.waitFor((f) => f.type === "welcome");
    raw.frames.length = 0;
    raw.send({ type: "action", id: "a1", name: "createTask", args: { title: "batched" }, idempotencyKey: "k1" });
    const batch = await raw.waitFor((f) => f.type === "batch", "batch");
    assert.strictEqual(batch.type, "batch");
    if (batch.type !== "batch") return;
    assert.deepStrictEqual(batch.frames.map((f) => f.type), ["diff", "ack"]);
    raw.close();
  });
});

test("bulk: large payloads are zlib-compressed only when negotiated", async () => {
  const big = { rows: Array.from({ length: 200 }, (_, i) => ({ id: i, text: "repetitive text ".repeat(4) })) };
  const server = createRestlessServer({ compressionThresholdBytes: 256, batchWindowMs: 0 });
  server.live("big", () => big);
  await withServer(server, async (url) => {
    const raw = new Raw(url);
    await raw.open();
    raw.send({
      type: "hello", protocol: 1,
      subscriptions: [{ id: "s1", query: "big", args: {} }],
      capabilities: CAPS,
    });
    const frame = await raw.waitFor((f) => f.type === "compressed" || f.type === "welcome", "first frame");
    assert.strictEqual(frame.type, "compressed", "welcome+snapshot compressed as one frame");
    if (frame.type !== "compressed") return;
    const inner = JSON.parse(inflateSync(Buffer.from(frame.data, "base64")).toString()) as ServerFrame;
    assert.strictEqual(inner.type, "welcome");
    if (inner.type === "welcome") {
      assert.deepStrictEqual(inner.snapshots?.[0].data, big);
      assert.strictEqual(frame.seq, inner.seq);
    }
    assert.ok(JSON.stringify(frame).length < JSON.stringify(big).length / 2, "actually smaller");
    raw.close();

    // Same server, old hello: plain welcome, plain snapshot.
    const old = new Raw(url);
    await old.open();
    old.send({ type: "hello", protocol: 1 });
    const welcome = await old.waitFor((f) => f.type === "welcome");
    assert.deepStrictEqual(Object.keys(welcome).sort(), ["resumed", "seq", "sessionId", "type"]);
    old.send({ type: "subscribe", id: "s1", query: "big", args: {} });
    const snapshot = await old.waitFor((f) => f.type === "snapshot");
    assert.deepStrictEqual(Object.keys(snapshot).sort(), ["args", "data", "id", "query", "seq", "type"]);
    old.close();
  });
});

test("bulk: near-document diff becomes a snapshot; small change stays a diff", async () => {
  const state = {
    doc: { rows: Array.from({ length: 100 }, (_, i) => ({ id: i, text: `row-${i}-aaaaaaaaaaaaaaaaaaaa` })) },
  };
  const server = createRestlessServer({ batchWindowMs: 0, compressionThresholdBytes: 1_000_000 });
  server.live("doc", () => state.doc);
  await withServer(server, async (url) => {
    const raw = new Raw(url);
    await raw.open();
    raw.send({
      type: "hello", protocol: 1,
      subscriptions: [{ id: "s1", query: "doc", args: {} }],
      capabilities: CAPS,
    });
    await raw.waitFor((f) => f.type === "welcome");
    raw.frames.length = 0;

    // Small change -> diff.
    state.doc.rows[0] = { id: 0, text: "changed" };
    await server.publish("doc");
    const small = await raw.waitFor((f) => f.type === "diff" || f.type === "snapshot", "small change");
    assert.strictEqual(small.type, "diff");

    // Bulk rewrite of every row -> snapshot fallback.
    raw.frames.length = 0;
    state.doc = { rows: state.doc.rows.map((r) => ({ id: r.id, text: `rewritten-${r.id}-bbbbbbbbbbbbbbbbbbbb` })) };
    await server.publish("doc");
    const bulk = await raw.waitFor((f) => f.type === "diff" || f.type === "snapshot", "bulk change");
    assert.strictEqual(bulk.type, "snapshot", "bulk diff replaced by snapshot");
    assert.deepStrictEqual(bulk.type === "snapshot" && bulk.data, state.doc);
    raw.close();

    // Unnegotiated client still gets a (large) diff: wire compat.
    const old = new Raw(url);
    await old.open();
    old.send({ type: "hello", protocol: 1 });
    await old.waitFor((f) => f.type === "welcome");
    old.send({ type: "subscribe", id: "s1", query: "doc", args: {} });
    await old.waitFor((f) => f.type === "snapshot");
    old.frames.length = 0;
    state.doc = { rows: state.doc.rows.map((r) => ({ id: r.id, text: `again-${r.id}-cccccccccccccccccccc` })) };
    await server.publish("doc");
    const oldBulk = await old.waitFor((f) => f.type === "diff" || f.type === "snapshot", "old bulk");
    assert.strictEqual(oldBulk.type, "diff");
    old.close();
  });
});

test("bootstrap: HTTP snapshots with rev, per-sub errors, auth, gzip", async () => {
  const { server, state } = boardServer({ compressionThresholdBytes: 64 });
  server.live("big", () => ({ rows: Array.from({ length: 100 }, (_, i) => `row ${i} ${"x".repeat(40)}`) }));
  await withServer(server, async (_url, port) => {
    const post = (body: unknown, headers: Record<string, string> = {}) =>
      new Promise<{ status: number; headers: Record<string, string | string[] | undefined>; text: string }>(
        (resolve, reject) => {
          const req = request(
            { host: "127.0.0.1", port, path: "/restless/bootstrap", method: "POST",
              headers: { "content-type": "application/json", ...headers } },
            (res) => {
              const chunks: Buffer[] = [];
              res.on("data", (c) => chunks.push(c as Buffer));
              res.on("end", () => resolve({
                status: res.statusCode ?? 0,
                headers: res.headers,
                text: Buffer.concat(chunks).toString("utf8"),
              }));
            },
          );
          req.on("error", reject);
          req.end(JSON.stringify(body));
        },
      );

    const ok = await post({
      token: "good",
      subscriptions: [
        { id: "s1", query: "tasks", args: {} },
        { id: "s2", query: "secret", args: {} },
      ],
    });
    assert.strictEqual(ok.status, 200);
    assert.strictEqual(ok.headers["cache-control"], "no-store");
    const body = JSON.parse(ok.text) as { type: string; rev: number; snapshots: { id: string; data: unknown; rev: number }[]; errors: { id: string; code: string }[] };
    assert.strictEqual(body.type, "bootstrap");
    assert.deepStrictEqual(body.snapshots[0].data, state.tasks);
    assert.ok(body.snapshots[0].rev > 0);
    assert.strictEqual(body.rev, body.snapshots[0].rev);
    assert.deepStrictEqual(body.errors.map((e) => [e.id, e.code]), [["s2", "forbidden"]]);

    const bad = await post({ token: "nope", subscriptions: [{ id: "s1", query: "tasks", args: {} }] });
    assert.strictEqual(bad.status, 401);

    const bearer = await post(
      { subscriptions: [{ id: "s1", query: "tasks", args: {} }] },
      { authorization: "Bearer good" },
    );
    assert.strictEqual(bearer.status, 200);

    // gzip when accepted and above threshold (raw http: no auto-decompress).
    const gz = await new Promise<{ encoding: string | undefined; bytes: number }>((resolve, reject) => {
      const req = request(
        { host: "127.0.0.1", port, path: "/restless/bootstrap", method: "POST",
          headers: { "content-type": "application/json", "accept-encoding": "gzip" } },
        (res) => {
          let bytes = 0;
          res.on("data", (c) => { bytes += (c as Buffer).length; });
          res.on("end", () => resolve({ encoding: res.headers["content-encoding"], bytes }));
        },
      );
      req.on("error", reject);
      req.end(JSON.stringify({ token: "good", subscriptions: [{ id: "s1", query: "big", args: {} }] }));
    });
    assert.strictEqual(gz.encoding, "gzip");
    assert.ok(gz.bytes < 2000, `gzipped bootstrap is small (${gz.bytes}B)`);

    // Non-bootstrap HTTP path still 404s; GET on bootstrap is 405.
    const notFound = await new Promise<number>((resolve, reject) => {
      get(`http://127.0.0.1:${port}/`, (res) => resolve(res.statusCode ?? 0)).on("error", reject);
    });
    assert.strictEqual(notFound, 404);
    const method = await new Promise<number>((resolve, reject) => {
      get(`http://127.0.0.1:${port}/restless/bootstrap`, (res) => resolve(res.statusCode ?? 0)).on("error", reject);
    });
    assert.strictEqual(method, 405);
  });
});

test("bootstrap: br/gzip negotiation honours q-values (issue #28)", async () => {
  const { server } = boardServer({ compressionThresholdBytes: 64 });
  server.live("big", () => ({ rows: Array.from({ length: 100 }, (_, i) => `row ${i} ${"x".repeat(40)}`) }));
  await withServer(server, async (_url, port) => {
    const postRaw = (acceptEncoding?: string) =>
      new Promise<{ status: number; headers: Record<string, string | string[] | undefined>; body: Buffer }>(
        (resolve, reject) => {
          const req = request(
            { host: "127.0.0.1", port, path: "/restless/bootstrap", method: "POST",
              headers: { "content-type": "application/json",
                ...(acceptEncoding ? { "accept-encoding": acceptEncoding } : {}) } },
            (res) => {
              const chunks: Buffer[] = [];
              res.on("data", (c) => chunks.push(c as Buffer));
              res.on("end", () => resolve({
                status: res.statusCode ?? 0, headers: res.headers, body: Buffer.concat(chunks),
              }));
            },
          );
          req.on("error", reject);
          req.end(JSON.stringify({ token: "good", subscriptions: [{ id: "s1", query: "big", args: {} }] }));
        },
      );
    const { brotliDecompressSync, gunzipSync } = await import("node:zlib");

    const identity = await postRaw();
    assert.strictEqual(identity.status, 200);
    assert.strictEqual(identity.headers["content-encoding"], undefined);
    assert.strictEqual(identity.headers["cache-control"], "no-store");
    assert.match(String(identity.headers.vary), /accept-encoding/);

    const br = await postRaw("gzip, deflate, br");
    assert.strictEqual(br.headers["content-encoding"], "br", "tie prefers br");
    assert.ok(br.body.length < identity.body.length / 3);
    // rev increments per bootstrap call, so compare snapshot payloads.
    const snapData = (b: Buffer) => JSON.parse(b.toString()).snapshots[0].data;
    assert.deepStrictEqual(snapData(brotliDecompressSync(br.body)), snapData(identity.body));

    const gzPreferred = await postRaw("br;q=0.5, gzip;q=1");
    assert.strictEqual(gzPreferred.headers["content-encoding"], "gzip", "higher q wins");
    assert.deepStrictEqual(snapData(gunzipSync(gzPreferred.body)), snapData(identity.body));

    const refused = await postRaw("gzip;q=0, br;q=0");
    assert.strictEqual(refused.headers["content-encoding"], undefined, "q=0 refusal honoured");
    assert.deepStrictEqual(snapData(refused.body), snapData(identity.body));

    const notAcceptable = await postRaw("identity;q=0, gzip;q=0, br;q=0");
    assert.strictEqual(notAcceptable.status, 406);
  });
});
