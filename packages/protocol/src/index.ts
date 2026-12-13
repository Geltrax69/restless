/**
 * @geltraxgt/restless-protocol — wire format for Restless, protocol version 1.
 *
 * JSON frames over a single WebSocket. Every server *data* frame
 * (welcome / snapshot / diff / ack) carries a monotonically increasing
 * per-session `seq`; error and pong frames do not consume a seq.
 *
 * Additive v1 extensions (negotiated in `hello.capabilities`, absent
 * for old peers): piggybacked subscriptions + snapshots inside the
 * first `welcome` frame (cold start in one round trip), `batch`
 * frames coalescing a burst of data frames, `compressed` frames
 * (zlib + base64) for large payloads, bulk diffs replaced by
 * snapshots, and a server-wide monotonic `rev` on data frames used
 * to reconcile an HTTP snapshot bootstrap against the live stream.
 *
 * The diff/patch format is our own JSON-patch-like format (the general
 * idea of shipping structural diffs instead of whole documents is
 * borrowed from CRDT / OT systems; the code here is from scratch).
 */

export const PROTOCOL_VERSION = 1;

/* ------------------------------------------------------------------ */
/* Errors                                                              */
/* ------------------------------------------------------------------ */

export type RestlessErrorCode =
  | "unauthorized"
  | "forbidden"
  | "not_found"
  | "bad_request"
  | "conflict"
  | "internal"
  | "version";

export class RestlessError extends Error {
  readonly code: RestlessErrorCode;
  constructor(code: RestlessErrorCode, message: string) {
    super(message);
    this.name = "RestlessError";
    this.code = code;
  }
}

/* ------------------------------------------------------------------ */
/* Patch ops                                                           */
/* ------------------------------------------------------------------ */

export type Path = (string | number)[];

export type PatchOp =
  | { op: "set"; path: Path; value: unknown }
  | { op: "delete"; path: Path }
  | {
      op: "splice";
      path: Path;
      index: number;
      deleteCount: number;
      items: unknown[];
    };

/** Deep clone of a JSON-serialisable value. `undefined` stays undefined. */
export function clone<T>(value: T): T {
  if (value === undefined) return value;
  return JSON.parse(JSON.stringify(value)) as T;
}

/** Structural deep equality for JSON-serialisable values. */
export function deepEqual(a: unknown, b: unknown): boolean {
  if (a === b) return true;
  if (typeof a !== typeof b) return false;
  if (a === null || b === null) return false;
  if (Array.isArray(a) || Array.isArray(b)) {
    if (!Array.isArray(a) || !Array.isArray(b)) return false;
    if (a.length !== b.length) return false;
    for (let i = 0; i < a.length; i++) {
      if (!deepEqual(a[i], b[i])) return false;
    }
    return true;
  }
  if (typeof a === "object") {
    const ao = a as Record<string, unknown>;
    const bo = b as Record<string, unknown>;
    const aKeys = Object.keys(ao);
    const bKeys = Object.keys(bo);
    if (aKeys.length !== bKeys.length) return false;
    for (const k of aKeys) {
      if (!Object.prototype.hasOwnProperty.call(bo, k)) return false;
      if (!deepEqual(ao[k], bo[k])) return false;
    }
    return true;
  }
  return Number.isNaN(a as number) && Number.isNaN(b as number);
}

function isPlainObject(v: unknown): v is Record<string, unknown> {
  return typeof v === "object" && v !== null && !Array.isArray(v);
}

/**
 * Compute a patch that turns `a` into `b`:
 * `applyPatch(a, diff(a, b))` deep-equals `b`. Pure; neither input is
 * mutated and values embedded in ops are deep clones.
 *
 * Arrays: common prefix/suffix are trimmed, a same-length middle is
 * diffed element-by-element (so one changed field in one row is one
 * small `set`), anything else becomes a single `splice`.
 */
export function diff(a: unknown, b: unknown): PatchOp[] {
  const ops: PatchOp[] = [];
  diffInto(a, b, [], ops);
  return ops;
}

function diffInto(a: unknown, b: unknown, path: Path, ops: PatchOp[]): void {
  if (deepEqual(a, b)) return;

  if (Array.isArray(a) && Array.isArray(b)) {
    let start = 0;
    const minLen = Math.min(a.length, b.length);
    while (start < minLen && deepEqual(a[start], b[start])) start++;
    let endA = a.length;
    let endB = b.length;
    while (endA > start && endB > start && deepEqual(a[endA - 1], b[endB - 1])) {
      endA--;
      endB--;
    }
    const midA = endA - start;
    const midB = endB - start;
    if (midA === midB) {
      for (let i = 0; i < midA; i++) {
        diffInto(a[start + i], b[start + i], [...path, start + i], ops);
      }
    } else {
      ops.push({
        op: "splice",
        path: [...path],
        index: start,
        deleteCount: midA,
        items: clone(b.slice(start, endB)),
      });
    }
    return;
  }

  if (isPlainObject(a) && isPlainObject(b)) {
    for (const k of Object.keys(a)) {
      if (!Object.prototype.hasOwnProperty.call(b, k)) {
        ops.push({ op: "delete", path: [...path, k] });
      }
    }
    for (const k of Object.keys(b)) {
      if (!Object.prototype.hasOwnProperty.call(a, k)) {
        ops.push({ op: "set", path: [...path, k], value: clone(b[k]) });
      } else {
        diffInto(a[k], b[k], [...path, k], ops);
      }
    }
    return;
  }

  ops.push({ op: "set", path: [...path], value: clone(b) });
}

/**
 * Apply a patch, returning a new document. Pure: the input document
 * and the patch are never mutated. Throws RestlessError("bad_request")
 * on a structurally invalid op/path.
 */
export function applyPatch<T>(doc: T, patch: PatchOp[]): T {
  let root: unknown = clone(doc);
  for (const op of patch) {
    root = applyOp(root, op);
  }
  return root as T;
}

function navigate(root: unknown, path: Path): unknown {
  let cur: unknown = root;
  for (const seg of path) {
    if (Array.isArray(cur)) {
      if (typeof seg !== "number" || seg < 0 || seg >= cur.length) {
        throw new RestlessError("bad_request", `applyPatch: bad array index ${String(seg)}`);
      }
      cur = cur[seg];
    } else if (isPlainObject(cur)) {
      if (!Object.prototype.hasOwnProperty.call(cur, seg)) {
        throw new RestlessError("bad_request", `applyPatch: missing key ${String(seg)}`);
      }
      cur = cur[seg as string];
    } else {
      throw new RestlessError("bad_request", "applyPatch: path descends into a non-container");
    }
  }
  return cur;
}

function applyOp(root: unknown, op: PatchOp): unknown {
  if (!op || typeof op !== "object" || !Array.isArray(op.path)) {
    throw new RestlessError("bad_request", "applyPatch: malformed op");
  }
  switch (op.op) {
    case "set": {
      if (op.path.length === 0) return clone(op.value);
      const parent = navigate(root, op.path.slice(0, -1));
      const key = op.path[op.path.length - 1];
      if (Array.isArray(parent)) {
        if (typeof key !== "number" || key < 0 || key > parent.length) {
          throw new RestlessError("bad_request", `applyPatch: bad array index ${String(key)}`);
        }
        parent[key] = clone(op.value);
      } else if (isPlainObject(parent)) {
        parent[key as string] = clone(op.value);
      } else {
        throw new RestlessError("bad_request", "applyPatch: set parent is not a container");
      }
      return root;
    }
    case "delete": {
      if (op.path.length === 0) {
        throw new RestlessError("bad_request", "applyPatch: cannot delete the root");
      }
      const parent = navigate(root, op.path.slice(0, -1));
      const key = op.path[op.path.length - 1];
      if (Array.isArray(parent)) {
        if (typeof key !== "number" || key < 0 || key >= parent.length) {
          throw new RestlessError("bad_request", `applyPatch: bad array index ${String(key)}`);
        }
        parent.splice(key, 1);
      } else if (isPlainObject(parent)) {
        delete parent[key as string];
      } else {
        throw new RestlessError("bad_request", "applyPatch: delete parent is not a container");
      }
      return root;
    }
    case "splice": {
      const target = navigate(root, op.path);
      if (!Array.isArray(target)) {
        throw new RestlessError("bad_request", "applyPatch: splice target is not an array");
      }
      if (
        typeof op.index !== "number" || op.index < 0 || op.index > target.length ||
        typeof op.deleteCount !== "number" || op.deleteCount < 0 ||
        !Array.isArray(op.items)
      ) {
        throw new RestlessError("bad_request", "applyPatch: bad splice");
      }
      target.splice(op.index, op.deleteCount, ...clone(op.items));
      return root;
    }
    default:
      throw new RestlessError("bad_request", `applyPatch: unknown op ${String((op as { op: unknown }).op)}`);
  }
}

/* ------------------------------------------------------------------ */
/* Frames                                                              */
/* ------------------------------------------------------------------ */

/** One subscription piggybacked on `hello` (cold start, issue #15). */
export interface PiggybackSubscription {
  id: string;
  query: string;
  args: unknown;
  /**
   * Additive (fix 4): publisher seq of an edge snapshot the client
   * already booted from. When the server still holds that state it
   * answers in `welcome.diffs` instead of `welcome.snapshots`.
   */
  bootSeq?: number;
}

/**
 * Optional features a client offers in `hello`. Absent (old client)
 * means: no piggyback snapshots in welcome, no batch/compressed
 * frames, no bulk-snapshot substitution, no `rev` fields — the wire
 * is byte-for-byte the original v1 shapes.
 */
export interface ClientCapabilities {
  /** Client accepts snapshots/errors inside the welcome frame. */
  piggyback?: boolean;
  /** Client accepts `batch` frames. */
  batch?: boolean;
  /** Client accepts `compressed` frames with this encoding. */
  compression?: boolean | "zlib";
  /** Client accepts a snapshot in place of a bulk diff. */
  bulkSnapshot?: boolean;
  /** Requested diff-coalescing window (ms); server clamps it. */
  batchWindowMs?: number;
}

/** What the server actually enabled for this session (in `welcome`). */
export interface NegotiatedCapabilities {
  piggyback: boolean;
  batch: boolean;
  compression: "zlib" | null;
  bulkSnapshot: boolean;
  /** Effective coalescing window in ms (0 = same-turn coalescing). */
  batchWindowMs: number;
  compressionThresholdBytes: number;
  bulkSnapshotRatio: number;
}

export interface HelloFrame {
  type: "hello";
  protocol: number;
  token?: string;
  sessionId?: string;
  lastSeq?: number;
  /**
   * Opaque resume token issued in a previous `welcome`. Equivalent
   * to `sessionId` for resume; clients send both so old servers
   * (which ignore the token) still resume via `sessionId`.
   */
  resumeToken?: string;
  /** Subscriptions to establish during hello; snapshots ride welcome. */
  subscriptions?: PiggybackSubscription[];
  capabilities?: ClientCapabilities;
}
export interface SubscribeFrame {
  type: "subscribe";
  id: string;
  query: string;
  args: unknown;
  /**
   * Additive (fix 4): publisher seq of an edge snapshot the client
   * already booted from. When the server still holds that state it
   * answers with a diff from it instead of a full snapshot.
   */
  bootSeq?: number;
}
export interface UnsubscribeFrame {
  type: "unsubscribe";
  id: string;
}
export interface ActionFrame {
  type: "action";
  id: string;
  name: string;
  args: unknown;
  idempotencyKey: string;
}
export interface PingFrame {
  type: "ping";
  t: number;
}
export type ClientFrame = HelloFrame | SubscribeFrame | UnsubscribeFrame | ActionFrame | PingFrame;

export interface WelcomeFrame {
  type: "welcome";
  sessionId: string;
  seq: number;
  resumed: boolean;
  /** Present only when the hello negotiated capabilities/piggyback. */
  resumeToken?: string;
  capabilities?: NegotiatedCapabilities;
  /**
   * Snapshots for piggybacked subscriptions, in the first server
   * frame. Each carries its own `seq` (<= welcome.seq) and is also
   * in the resume buffer. On a resumed session, subscriptions that
   * already existed unchanged get no snapshot (replay covers them).
   */
  snapshots?: SnapshotFrame[];
  /**
   * Diff catchups for piggybacked subscriptions that carried a
   * `bootSeq` the server still holds (fix 4). Each carries its own
   * `seq` (<= welcome.seq) and is also in the resume buffer.
   */
  diffs?: DiffFrame[];
  /** Per-subscription failures for piggybacked subscriptions. */
  subscriptionErrors?: ErrorFrame[];
  /** Highest `rev` among `snapshots`, when negotiated. */
  rev?: number;
  /**
   * Additive (fix 4): edge snapshot URL template for public queries,
   * e.g. "https://cdn.example/edge/latest/{query}?args={args}".
   * Clients substitute {query}/{args} (URI-encoded) to boot a replica
   * from the CDN before/alongside subscribing. Absent when the server
   * has no edge publisher configured.
   */
  edgeSnapshotUrl?: string;
}
export interface SnapshotFrame {
  type: "snapshot";
  id: string;
  query: string;
  args: unknown;
  data: unknown;
  seq: number;
  /** Server-wide monotonic revision (negotiated sessions only). */
  rev?: number;
}
export interface DiffFrame {
  type: "diff";
  id: string;
  seq: number;
  patch: PatchOp[];
  rev?: number;
}
export interface AckFrame {
  type: "ack";
  id: string;
  result: unknown;
  seq: number;
  rev?: number;
}
export interface ErrorFrame {
  type: "error";
  id?: string;
  code: RestlessErrorCode;
  message: string;
}
export interface PongFrame {
  type: "pong";
  t: number;
}
/**
 * A coalesced burst of data frames (snapshot/diff/ack only, in seq
 * order, never nested). `seq` is the highest inner seq. Clients
 * apply every inner frame, then emit once per affected subscription.
 */
export interface BatchFrame {
  type: "batch";
  seq: number;
  frames: (SnapshotFrame | DiffFrame | AckFrame)[];
}
/**
 * One data frame (welcome/batch/snapshot/diff/ack) zlib-compressed
 * (RFC 1950) and base64-encoded. `seq` equals the inner frame's seq.
 * Only sent to clients that negotiated `compression: "zlib"`, only
 * above the server threshold, and only when actually smaller.
 */
export interface CompressedFrame {
  type: "compressed";
  seq: number;
  encoding: "zlib";
  data: string;
}
export type ServerFrame =
  | WelcomeFrame | SnapshotFrame | DiffFrame | AckFrame
  | ErrorFrame | PongFrame | BatchFrame | CompressedFrame;

export type Frame = ClientFrame | ServerFrame;

/* ------------------------------------------------------------------ */
/* HTTP snapshot bootstrap (cold start, issue #15)                     */
/* ------------------------------------------------------------------ */

/**
 * POST <path>/bootstrap with this body (token may instead be an
 * `Authorization: Bearer …` header). The response snapshots carry a
 * server-wide `rev`; the client renders them immediately and then
 * reconciles against the WebSocket stream by `rev` — a bootstrap
 * snapshot older than state already applied from the socket is
 * discarded, and socket state older than the bootstrap snapshot is
 * held (not rendered) until a newer frame arrives, so neither path
 * can overwrite newer state with stale state.
 */
export interface BootstrapRequest {
  token?: string;
  subscriptions: PiggybackSubscription[];
}
export interface BootstrapSnapshot {
  id: string;
  query: string;
  args: unknown;
  data: unknown;
  rev: number;
}
export interface BootstrapResponse {
  type: "bootstrap";
  /** Highest snapshot rev in this response (0 when none). */
  rev: number;
  snapshots: BootstrapSnapshot[];
  errors: ErrorFrame[];
}

/* ------------------------------------------------------------------ */
/* Base64 (for compressed frames; no Buffer/atob dependency)           */
/* ------------------------------------------------------------------ */

const B64 = "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
const B64_REV: Record<string, number> = {};
for (let i = 0; i < B64.length; i++) B64_REV[B64[i]] = i;

export function encodeBase64(bytes: Uint8Array): string {
  let out = "";
  for (let i = 0; i < bytes.length; i += 3) {
    const a = bytes[i];
    const b = i + 1 < bytes.length ? bytes[i + 1] : 0;
    const c = i + 2 < bytes.length ? bytes[i + 2] : 0;
    out += B64[a >> 2] + B64[((a & 3) << 4) | (b >> 4)];
    out += i + 1 < bytes.length ? B64[((b & 15) << 2) | (c >> 6)] : "=";
    out += i + 2 < bytes.length ? B64[c & 63] : "=";
  }
  return out;
}

export function decodeBase64(text: string): Uint8Array {
  const clean = text.replace(/\s+/g, "");
  if (clean.length % 4 !== 0 || /[^A-Za-z0-9+/=]/.test(clean)) {
    throw new RestlessError("bad_request", "invalid base64");
  }
  const pad = clean.endsWith("==") ? 2 : clean.endsWith("=") ? 1 : 0;
  const out = new Uint8Array((clean.length / 4) * 3 - pad);
  let o = 0;
  for (let i = 0; i < clean.length; i += 4) {
    const n =
      (B64_REV[clean[i]] << 18) | (B64_REV[clean[i + 1]] << 12) |
      ((B64_REV[clean[i + 2]] ?? 0) << 6) | (B64_REV[clean[i + 3]] ?? 0);
    if (o < out.length) out[o++] = (n >> 16) & 255;
    if (o < out.length) out[o++] = (n >> 8) & 255;
    if (o < out.length) out[o++] = n & 255;
  }
  return out;
}

const ERROR_CODES: ReadonlySet<string> = new Set([
  "unauthorized", "forbidden", "not_found", "bad_request", "conflict", "internal", "version",
]);

function isRecord(v: unknown): v is Record<string, unknown> {
  return typeof v === "object" && v !== null && !Array.isArray(v);
}

function bad(msg: string): never {
  throw new RestlessError("bad_request", msg);
}

/** Validate an untrusted value as a client->server frame. Throws RestlessError. */
export function parseClientFrame(raw: unknown): ClientFrame {
  if (!isRecord(raw) || typeof raw.type !== "string") bad("frame must be an object with a type");
  const r = raw as Record<string, unknown>;
  switch (r.type) {
    case "hello": {
      if (typeof r.protocol !== "number") bad("hello.protocol must be a number");
      if (r.token !== undefined && typeof r.token !== "string") bad("hello.token must be a string");
      if (r.sessionId !== undefined && typeof r.sessionId !== "string") bad("hello.sessionId must be a string");
      if (r.lastSeq !== undefined && typeof r.lastSeq !== "number") bad("hello.lastSeq must be a number");
      if (r.resumeToken !== undefined && typeof r.resumeToken !== "string") bad("hello.resumeToken must be a string");
      if (r.subscriptions !== undefined) {
        if (!Array.isArray(r.subscriptions)) bad("hello.subscriptions must be an array");
        for (const sub of r.subscriptions as unknown[]) {
          if (!isRecord(sub) || typeof sub.id !== "string" || typeof sub.query !== "string") {
            bad("hello.subscriptions[] need string id and query");
          }
          if (sub.bootSeq !== undefined && (typeof sub.bootSeq !== "number" || !Number.isInteger(sub.bootSeq) || sub.bootSeq < 0)) {
            bad("hello.subscriptions[].bootSeq must be a non-negative integer");
          }
        }
      }
      if (r.capabilities !== undefined) {
        if (!isRecord(r.capabilities)) bad("hello.capabilities must be an object");
        const c = r.capabilities as Record<string, unknown>;
        for (const k of ["piggyback", "batch", "bulkSnapshot"]) {
          if (c[k] !== undefined && typeof c[k] !== "boolean") bad(`hello.capabilities.${k} must be a boolean`);
        }
        if (c.compression !== undefined && typeof c.compression !== "boolean" && c.compression !== "zlib") {
          bad('hello.capabilities.compression must be a boolean or "zlib"');
        }
        if (c.batchWindowMs !== undefined && (typeof c.batchWindowMs !== "number" || !(c.batchWindowMs >= 0))) {
          bad("hello.capabilities.batchWindowMs must be a non-negative number");
        }
      }
      return r as unknown as HelloFrame;
    }
    case "subscribe": {
      if (typeof r.id !== "string" || typeof r.query !== "string") bad("subscribe needs string id and query");
      if (r.bootSeq !== undefined && (typeof r.bootSeq !== "number" || !Number.isInteger(r.bootSeq) || r.bootSeq < 0)) {
        bad("subscribe.bootSeq must be a non-negative integer");
      }
      return r as unknown as SubscribeFrame;
    }
    case "unsubscribe": {
      if (typeof r.id !== "string") bad("unsubscribe needs string id");
      return r as unknown as UnsubscribeFrame;
    }
    case "action": {
      if (typeof r.id !== "string" || typeof r.name !== "string") bad("action needs string id and name");
      if (typeof r.idempotencyKey !== "string" || r.idempotencyKey.length === 0) {
        bad("action needs a non-empty idempotencyKey");
      }
      return r as unknown as ActionFrame;
    }
    case "ping": {
      if (typeof r.t !== "number") bad("ping.t must be a number");
      return r as unknown as PingFrame;
    }
    default:
      return bad(`unknown client frame type ${String(r.type)}`);
  }
}

/** Validate an untrusted value as a server->client frame. Throws RestlessError. */
export function parseServerFrame(raw: unknown): ServerFrame {
  if (!isRecord(raw) || typeof raw.type !== "string") bad("frame must be an object with a type");
  const r = raw as Record<string, unknown>;
  switch (r.type) {
    case "welcome": {
      if (typeof r.sessionId !== "string" || typeof r.seq !== "number" || typeof r.resumed !== "boolean") {
        bad("welcome needs sessionId, seq, resumed");
      }
      if (r.resumeToken !== undefined && typeof r.resumeToken !== "string") bad("welcome.resumeToken must be a string");
      if (r.rev !== undefined && typeof r.rev !== "number") bad("welcome.rev must be a number");
      if (r.capabilities !== undefined && !isRecord(r.capabilities)) bad("welcome.capabilities must be an object");
      if (r.snapshots !== undefined) {
        if (!Array.isArray(r.snapshots)) bad("welcome.snapshots must be an array");
        for (const snap of r.snapshots as unknown[]) {
          const parsed = parseServerFrame(snap);
          if (parsed.type !== "snapshot") bad("welcome.snapshots[] must be snapshot frames");
        }
      }
      if (r.diffs !== undefined) {
        if (!Array.isArray(r.diffs)) bad("welcome.diffs must be an array");
        for (const diffFrame of r.diffs as unknown[]) {
          if (parseServerFrame(diffFrame).type !== "diff") bad("welcome.diffs[] must be diff frames");
        }
      }
      if (r.subscriptionErrors !== undefined) {
        if (!Array.isArray(r.subscriptionErrors)) bad("welcome.subscriptionErrors must be an array");
        for (const err of r.subscriptionErrors as unknown[]) {
          if (parseServerFrame(err).type !== "error") bad("welcome.subscriptionErrors[] must be error frames");
        }
      }
      if (r.edgeSnapshotUrl !== undefined && typeof r.edgeSnapshotUrl !== "string") {
        bad("welcome.edgeSnapshotUrl must be a string");
      }
      return r as unknown as WelcomeFrame;
    }
    case "snapshot": {
      if (typeof r.id !== "string" || typeof r.query !== "string" || typeof r.seq !== "number") {
        bad("snapshot needs id, query, seq");
      }
      if (r.rev !== undefined && typeof r.rev !== "number") bad("snapshot.rev must be a number");
      return r as unknown as SnapshotFrame;
    }
    case "diff": {
      if (typeof r.id !== "string" || typeof r.seq !== "number" || !Array.isArray(r.patch)) {
        bad("diff needs id, seq, patch[]");
      }
      if (r.rev !== undefined && typeof r.rev !== "number") bad("diff.rev must be a number");
      return r as unknown as DiffFrame;
    }
    case "ack": {
      if (typeof r.id !== "string" || typeof r.seq !== "number") bad("ack needs id and seq");
      if (r.rev !== undefined && typeof r.rev !== "number") bad("ack.rev must be a number");
      return r as unknown as AckFrame;
    }
    case "error": {
      if (typeof r.code !== "string" || !ERROR_CODES.has(r.code) || typeof r.message !== "string") {
        bad("error needs a known code and a message");
      }
      if (r.id !== undefined && typeof r.id !== "string") bad("error.id must be a string");
      return r as unknown as ErrorFrame;
    }
    case "batch": {
      if (typeof r.seq !== "number" || !Array.isArray(r.frames) || r.frames.length === 0) {
        bad("batch needs seq and non-empty frames[]");
      }
      let maxSeq = -Infinity;
      for (const inner of r.frames as unknown[]) {
        const parsed = parseServerFrame(inner);
        if (parsed.type !== "snapshot" && parsed.type !== "diff" && parsed.type !== "ack") {
          bad("batch frames[] may only contain snapshot/diff/ack");
        }
        maxSeq = Math.max(maxSeq, parsed.seq);
      }
      if ((r.seq as number) < maxSeq) bad("batch.seq must be >= every inner seq");
      return r as unknown as BatchFrame;
    }
    case "compressed": {
      if (typeof r.seq !== "number" || r.encoding !== "zlib" || typeof r.data !== "string" || r.data.length === 0) {
        bad('compressed needs seq, encoding "zlib", and base64 data');
      }
      return r as unknown as CompressedFrame;
    }
    case "pong": {
      if (typeof r.t !== "number") bad("pong.t must be a number");
      return r as unknown as PongFrame;
    }
    default:
      return bad(`unknown server frame type ${String(r.type)}`);
  }
}
