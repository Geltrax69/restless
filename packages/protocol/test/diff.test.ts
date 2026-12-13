import { test } from "node:test";
import assert from "node:assert";
import {
  PROTOCOL_VERSION,
  RestlessError,
  applyPatch,
  diff,
  parseClientFrame,
  parseServerFrame,
  type PatchOp,
} from "../src/index.js";

function roundTrip(a: unknown, b: unknown): PatchOp[] {
  const patch = diff(a, b);
  assert.deepStrictEqual(applyPatch(a, patch), b, `patch ${JSON.stringify(patch)}`);
  return patch;
}

test("PROTOCOL_VERSION is 1", () => {
  assert.strictEqual(PROTOCOL_VERSION, 1);
});

test("diff of equal values is empty", () => {
  assert.deepStrictEqual(diff({ a: [1, { b: 2 }] }, { a: [1, { b: 2 }] }), []);
  assert.deepStrictEqual(diff(null, null), []);
  assert.deepStrictEqual(diff("x", "x"), []);
});

test("primitive and type changes are a root set", () => {
  assert.deepStrictEqual(roundTrip(1, 2), [{ op: "set", path: [], value: 2 }]);
  roundTrip({ a: 1 }, [1, 2]);
  roundTrip([1], null);
  roundTrip(null, { a: 1 });
  roundTrip("a", 42);
});

test("object add / delete / change", () => {
  const patch = roundTrip({ keep: 1, gone: 2, change: { x: 1 } }, { keep: 1, change: { x: 2 }, fresh: true });
  assert.ok(patch.some((o) => o.op === "delete" && o.path.join(".") === "gone"));
  assert.ok(patch.some((o) => o.op === "set" && o.path.join(".") === "fresh"));
  assert.ok(patch.some((o) => o.op === "set" && o.path.join(".") === "change.x" && o.value === 2));
});

test("array append / prepend / remove middle are splices", () => {
  assert.deepStrictEqual(roundTrip([1, 2], [1, 2, 3]), [
    { op: "splice", path: [], index: 2, deleteCount: 0, items: [3] },
  ]);
  roundTrip([2, 3], [1, 2, 3]);
  roundTrip([1, 2, 3], [1, 3]);
  roundTrip([1, 2, 3], []);
  roundTrip([], [1, 2]);
  roundTrip([1, 2, 3], [3, 2, 1]);
});

test("one changed field in one array row is one granular set", () => {
  const a = { tasks: [{ id: 1, done: false }, { id: 2, done: false }] };
  const b = { tasks: [{ id: 1, done: false }, { id: 2, done: true }] };
  assert.deepStrictEqual(roundTrip(a, b), [
    { op: "set", path: ["tasks", 1, "done"], value: true },
  ]);
});

test("nested structures round-trip", () => {
  roundTrip(
    { a: { b: [{ c: [1, 2] }, { d: null }] }, e: "x" },
    { a: { b: [{ c: [1, 3, 4] }] }, f: [true] },
  );
  roundTrip(
    [{ id: 1 }, { id: 2 }, { id: 3 }],
    [{ id: 1 }, { id: 9 }, { id: 3 }, { id: 4 }],
  );
});

test("applyPatch and diff are pure (no input mutation)", () => {
  const a = { list: [{ n: 1 }], keep: { x: 1 } };
  const b = { list: [{ n: 2 }, { n: 3 }], keep: { x: 1 } };
  const aCopy = JSON.parse(JSON.stringify(a));
  const patch = diff(a, b);
  const out = applyPatch(a, patch) as typeof b;
  assert.deepStrictEqual(a, aCopy);
  assert.deepStrictEqual(out, b);
  // Mutating the result / patch must not reach back into inputs.
  out.list[0].n = 99;
  (patch.find((o) => o.op === "splice") as { items: { n: number }[] }).items[0].n = 42;
  assert.deepStrictEqual(a, aCopy);
  assert.strictEqual(b.list[1].n, 3);
});

test("applyPatch rejects malformed ops with RestlessError bad_request", () => {
  const badOps: unknown[] = [
    [{ op: "nope", path: [] }],
    [{ op: "set", path: ["missing", "deep"], value: 1 }],
    [{ op: "delete", path: [] }],
    [{ op: "splice", path: ["a"], index: 0, deleteCount: 0, items: [] }],
    [{ op: "splice", path: [], index: 99, deleteCount: 0, items: [] }],
    [{ op: "set", path: "not-an-array", value: 1 }],
  ];
  for (const ops of badOps) {
    assert.throws(
      () => applyPatch({ a: 1 }, ops as PatchOp[]),
      (e: unknown) => e instanceof RestlessError && e.code === "bad_request",
    );
  }
});

test("manual delete/set/splice ops apply in order", () => {
  const out = applyPatch({ a: [1, 2, 3], b: 1 }, [
    { op: "splice", path: ["a"], index: 1, deleteCount: 1, items: [9, 8] },
    { op: "delete", path: ["b"] },
    { op: "set", path: ["c"], value: null },
  ]);
  assert.deepStrictEqual(out, { a: [1, 9, 8, 3], c: null });
});

test("frame parsers accept contract shapes and reject garbage", () => {
  assert.strictEqual(parseClientFrame({ type: "hello", protocol: 1, token: "t" }).type, "hello");
  assert.strictEqual(
    parseClientFrame({ type: "action", id: "1", name: "x", args: {}, idempotencyKey: "k" }).type,
    "action",
  );
  assert.strictEqual(parseServerFrame({ type: "welcome", sessionId: "s", seq: 0, resumed: false }).type, "welcome");
  assert.strictEqual(parseServerFrame({ type: "diff", id: "1", seq: 3, patch: [] }).type, "diff");
  assert.strictEqual(parseServerFrame({ type: "error", code: "forbidden", message: "no" }).type, "error");

  for (const badFrame of [
    null,
    "hello",
    { type: "wat" },
    { type: "action", id: "1", name: "x", args: {} }, // no idempotencyKey
    { type: "subscribe", id: 1, query: "q" },
    { type: "ping", t: "now" },
  ]) {
    assert.throws(() => parseClientFrame(badFrame), RestlessError);
  }
  for (const badFrame of [
    { type: "diff", id: "1", seq: 1 }, // no patch
    { type: "error", code: "teapot", message: "no" },
    { type: "welcome", sessionId: "s", seq: 0 }, // no resumed
    { type: "snapshot", id: "1", seq: 1 }, // no query
  ]) {
    assert.throws(() => parseServerFrame(badFrame), RestlessError);
  }
});

test("fix4 additive fields: subscribe.bootSeq + welcome.edgeSnapshotUrl parse and validate", () => {
  const sub = parseClientFrame({ type: "subscribe", id: "1", query: "board", args: {}, bootSeq: 7 });
  assert.strictEqual(sub.type === "subscribe" ? sub.bootSeq : null, 7);
  const welcome = parseServerFrame({
    type: "welcome", sessionId: "s", seq: 0, resumed: false,
    edgeSnapshotUrl: "https://cdn.example/edge/latest/{query}?args={args}",
  });
  assert.strictEqual(
    welcome.type === "welcome" ? welcome.edgeSnapshotUrl : null,
    "https://cdn.example/edge/latest/{query}?args={args}",
  );
  assert.throws(
    () => parseClientFrame({ type: "subscribe", id: "1", query: "board", args: {}, bootSeq: -1 }),
    RestlessError,
  );
  assert.throws(
    () => parseClientFrame({ type: "subscribe", id: "1", query: "board", args: {}, bootSeq: 1.5 }),
    RestlessError,
  );
  assert.throws(
    () => parseServerFrame({ type: "welcome", sessionId: "s", seq: 0, resumed: false, edgeSnapshotUrl: 42 }),
    RestlessError,
  );
});
