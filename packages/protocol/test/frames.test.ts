import { test } from "node:test";
import assert from "node:assert";
import {
  RestlessError,
  decodeBase64,
  encodeBase64,
  parseClientFrame,
  parseServerFrame,
} from "../src/index.js";

test("hello with piggyback subscriptions, resume token, capabilities parses", () => {
  const frame = parseClientFrame({
    type: "hello",
    protocol: 1,
    token: "t",
    sessionId: "s1",
    lastSeq: 7,
    resumeToken: "rt-1",
    subscriptions: [
      { id: "a", query: "tasks", args: { boardId: "b1" } },
      { id: "b", query: "me", args: {} },
    ],
    capabilities: {
      piggyback: true,
      batch: true,
      compression: "zlib",
      bulkSnapshot: true,
      batchWindowMs: 4,
    },
  });
  assert.strictEqual(frame.type, "hello");
  if (frame.type === "hello") {
    assert.strictEqual(frame.subscriptions?.length, 2);
    assert.strictEqual(frame.resumeToken, "rt-1");
    assert.strictEqual(frame.capabilities?.compression, "zlib");
  }
  // Old hello still parses unchanged.
  assert.strictEqual(parseClientFrame({ type: "hello", protocol: 1 }).type, "hello");
});

test("hello rejects malformed piggyback/capabilities", () => {
  for (const badFrame of [
    { type: "hello", protocol: 1, resumeToken: 42 },
    { type: "hello", protocol: 1, subscriptions: "tasks" },
    { type: "hello", protocol: 1, subscriptions: [{ id: "a" }] },
    { type: "hello", protocol: 1, subscriptions: [{ query: "tasks" }] },
    { type: "hello", protocol: 1, capabilities: { batch: "yes" } },
    { type: "hello", protocol: 1, capabilities: { compression: "gzip" } },
    { type: "hello", protocol: 1, capabilities: { batchWindowMs: -1 } },
  ]) {
    assert.throws(() => parseClientFrame(badFrame), RestlessError, JSON.stringify(badFrame));
  }
});

test("welcome with snapshots, subscription errors, capabilities parses", () => {
  const frame = parseServerFrame({
    type: "welcome",
    sessionId: "s1",
    seq: 2,
    resumed: false,
    resumeToken: "rt-1",
    rev: 5,
    capabilities: {
      piggyback: true, batch: true, compression: "zlib", bulkSnapshot: true,
      batchWindowMs: 4, compressionThresholdBytes: 1024, bulkSnapshotRatio: 0.85,
    },
    snapshots: [
      { type: "snapshot", id: "a", query: "tasks", args: {}, data: [1], seq: 1, rev: 4 },
      { type: "snapshot", id: "b", query: "me", args: {}, data: { name: "x" }, seq: 2, rev: 5 },
    ],
    subscriptionErrors: [
      { type: "error", id: "c", code: "forbidden", message: "no" },
    ],
  });
  assert.strictEqual(frame.type, "welcome");
  if (frame.type === "welcome") {
    assert.strictEqual(frame.snapshots?.length, 2);
    assert.strictEqual(frame.subscriptionErrors?.[0].code, "forbidden");
  }
  for (const badFrame of [
    { type: "welcome", sessionId: "s", seq: 0, resumed: false, snapshots: "x" },
    { type: "welcome", sessionId: "s", seq: 0, resumed: false, snapshots: [{ type: "diff", id: "a", seq: 1, patch: [] }] },
    { type: "welcome", sessionId: "s", seq: 0, resumed: false, subscriptionErrors: [{ type: "pong", t: 1 }] },
    { type: "welcome", sessionId: "s", seq: 0, resumed: false, resumeToken: 9 },
  ]) {
    assert.throws(() => parseServerFrame(badFrame), RestlessError, JSON.stringify(badFrame));
  }
});

test("batch frame parses; nesting and bad seq rejected", () => {
  const frame = parseServerFrame({
    type: "batch",
    seq: 3,
    frames: [
      { type: "diff", id: "a", seq: 2, patch: [], rev: 9 },
      { type: "ack", id: "x", result: 1, seq: 3, rev: 10 },
    ],
  });
  assert.strictEqual(frame.type, "batch");
  for (const badFrame of [
    { type: "batch", seq: 1, frames: [] },
    { type: "batch", seq: 1, frames: [{ type: "batch", seq: 1, frames: [{ type: "ack", id: "x", seq: 1 }] }] },
    { type: "batch", seq: 1, frames: [{ type: "welcome", sessionId: "s", seq: 1, resumed: false }] },
    { type: "batch", seq: 1, frames: [{ type: "compressed", seq: 1, encoding: "zlib", data: "AA==" }] },
    { type: "batch", seq: 1, frames: [{ type: "diff", id: "a", seq: 5, patch: [] }] }, // seq < inner
    { type: "batch", frames: [{ type: "ack", id: "x", seq: 1 }] },
  ]) {
    assert.throws(() => parseServerFrame(badFrame), RestlessError, JSON.stringify(badFrame));
  }
});

test("compressed frame parses; bad encoding/data rejected", () => {
  const frame = parseServerFrame({ type: "compressed", seq: 4, encoding: "zlib", data: "eJxLTEpOSU1LzM3M" });
  assert.strictEqual(frame.type, "compressed");
  for (const badFrame of [
    { type: "compressed", seq: 4, encoding: "gzip", data: "AA==" },
    { type: "compressed", seq: 4, encoding: "zlib", data: "" },
    { type: "compressed", encoding: "zlib", data: "AA==" },
  ]) {
    assert.throws(() => parseServerFrame(badFrame), RestlessError, JSON.stringify(badFrame));
  }
});

test("rev must be a number when present on data frames", () => {
  assert.strictEqual(
    parseServerFrame({ type: "snapshot", id: "a", query: "q", args: {}, data: 1, seq: 1, rev: 3 }).type,
    "snapshot",
  );
  for (const badFrame of [
    { type: "snapshot", id: "a", query: "q", args: {}, data: 1, seq: 1, rev: "3" },
    { type: "diff", id: "a", seq: 1, patch: [], rev: null },
    { type: "ack", id: "a", seq: 1, rev: {} },
  ]) {
    assert.throws(() => parseServerFrame(badFrame), RestlessError, JSON.stringify(badFrame));
  }
});

test("base64 round-trips arbitrary bytes and rejects garbage", () => {
  for (const bytes of [
    new Uint8Array([]),
    new Uint8Array([0]),
    new Uint8Array([255, 254, 253]),
    new Uint8Array(Array.from({ length: 256 }, (_, i) => i)),
    new TextEncoder().encode('{"type":"batch","frames":[]}'),
  ]) {
    assert.deepStrictEqual(decodeBase64(encodeBase64(bytes)), bytes);
  }
  assert.strictEqual(encodeBase64(new TextEncoder().encode("hello")), "aGVsbG8=");
  assert.throws(() => decodeBase64("not!base64"), RestlessError);
  assert.throws(() => decodeBase64("abc"), RestlessError);
});
