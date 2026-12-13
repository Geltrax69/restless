/**
 * @restless/protocol — wire format for Restless, protocol version 1.
 *
 * JSON frames over a single WebSocket. Every server *data* frame
 * (welcome / snapshot / diff / ack) carries a monotonically increasing
 * per-session `seq`; error and pong frames do not consume a seq.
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

export interface HelloFrame {
  type: "hello";
  protocol: number;
  token?: string;
  sessionId?: string;
  lastSeq?: number;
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
}
export interface DiffFrame {
  type: "diff";
  id: string;
  seq: number;
  patch: PatchOp[];
}
export interface AckFrame {
  type: "ack";
  id: string;
  result: unknown;
  seq: number;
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
export type ServerFrame = WelcomeFrame | SnapshotFrame | DiffFrame | AckFrame | ErrorFrame | PongFrame;

export type Frame = ClientFrame | ServerFrame;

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
      if (r.edgeSnapshotUrl !== undefined && typeof r.edgeSnapshotUrl !== "string") {
        bad("welcome.edgeSnapshotUrl must be a string");
      }
      return r as unknown as WelcomeFrame;
    }
    case "snapshot": {
      if (typeof r.id !== "string" || typeof r.query !== "string" || typeof r.seq !== "number") {
        bad("snapshot needs id, query, seq");
      }
      return r as unknown as SnapshotFrame;
    }
    case "diff": {
      if (typeof r.id !== "string" || typeof r.seq !== "number" || !Array.isArray(r.patch)) {
        bad("diff needs id, seq, patch[]");
      }
      return r as unknown as DiffFrame;
    }
    case "ack": {
      if (typeof r.id !== "string" || typeof r.seq !== "number") bad("ack needs id and seq");
      return r as unknown as AckFrame;
    }
    case "error": {
      if (typeof r.code !== "string" || !ERROR_CODES.has(r.code) || typeof r.message !== "string") {
        bad("error needs a known code and a message");
      }
      if (r.id !== undefined && typeof r.id !== "string") bad("error.id must be a string");
      return r as unknown as ErrorFrame;
    }
    case "pong": {
      if (typeof r.t !== "number") bad("pong.t must be a number");
      return r as unknown as PongFrame;
    }
    default:
      return bad(`unknown server frame type ${String(r.type)}`);
  }
}
