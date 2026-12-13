#!/usr/bin/env node
/**
 * Restless protocol conformance runner.
 *
 * Replays the language-neutral JSON vectors in conformance/vectors/
 * against a server speaking the wire protocol in SPEC.md. The client
 * side is RAW WebSocket frames only (the `ws` library) — the Restless
 * client package is never imported, so these vectors check the wire,
 * not our own client against our own server.
 *
 * By default each vector gets a fresh reference server (the fixture
 * documented in conformance/README.md) built from packages/server.
 * Pass --url ws://host:port/path to run the same vectors against any
 * other implementation that provides the fixture; note vectors assume
 * fresh fixture state, so an external server should be reset between
 * vectors (or accept that stateful vectors may fail).
 *
 * Usage:
 *   node conformance/run.mjs [--only <vector-id>] [--url <ws-url>]
 *                            [--vectors <file.json>] [--timeout <ms>]
 * Exit code is non-zero if any vector fails.
 */
import { existsSync, readFileSync } from "node:fs";
import { createRequire } from "node:module";
import { dirname, join, resolve } from "node:path";
import { spawnSync } from "node:child_process";
import { fileURLToPath } from "node:url";

const here = dirname(fileURLToPath(import.meta.url));
const repoRoot = resolve(here, "..");

const args = process.argv.slice(2);
function opt(name) {
  const i = args.indexOf(name);
  return i >= 0 ? args[i + 1] : undefined;
}
const onlyId = opt("--only");
const externalUrl = opt("--url");
const vectorsPath = opt("--vectors")
  ? resolve(opt("--vectors"))
  : join(here, "vectors", "protocol-v1.json");
const stepTimeoutMs = Number(opt("--timeout") ?? 3000);

/* ------------------------------------------------------------------ */
/* Dependencies: raw ws + (for the fixture) the reference server dist  */
/* ------------------------------------------------------------------ */

if (!existsSync(join(repoRoot, "node_modules"))) {
  console.error("conformance: node_modules missing — run `npm ci` at the repo root first.");
  process.exit(2);
}
// Resolve `ws` the way the server package does (hoisted or nested).
const requireFromServer = createRequire(join(repoRoot, "packages", "server", "package.json"));
let WebSocket;
try {
  ({ WebSocket } = requireFromServer("ws"));
} catch {
  console.error("conformance: cannot resolve the `ws` package — run `npm ci` at the repo root.");
  process.exit(2);
}

let createRestlessServer;
let RestlessError;
if (!externalUrl) {
  const distEntry = join(repoRoot, "packages", "server", "dist", "src", "index.js");
  if (!existsSync(distEntry)) {
    console.log("conformance: server dist missing, building @geltraxgt/restless-server …");
    const build = spawnSync(
      "npm",
      ["run", "build", "-w", "@geltraxgt/restless-server"],
      { cwd: repoRoot, stdio: "inherit" },
    );
    if (build.status !== 0 || !existsSync(distEntry)) {
      console.error(
        "conformance: build failed. Run `npm ci && npm run build` at the repo root, then retry.",
      );
      process.exit(2);
    }
  }
  ({ createRestlessServer, RestlessError } = await import(distEntry));
}

/* ------------------------------------------------------------------ */
/* Reference fixture (see README.md — other implementations must       */
/* provide exactly this surface for the vectors to apply)              */
/* ------------------------------------------------------------------ */

async function startFixture() {
  const state = { count: 0, items: [] };
  const server = createRestlessServer({
    auth: (token) =>
      token === "good-token"
        ? { id: "u1", role: "user" }
        : token === "admin-token"
          ? { id: "root", role: "admin" }
          : null,
  });
  server.live("counter", () => ({ count: state.count, items: [...state.items] }));
  server.live("whoami", (_args, ctx) => ({ user: ctx.user.id }));
  server.live("secret", () => ({ value: 42 }), {
    authorize: (ctx) => ctx.user.role === "admin",
  });
  server.action("increment", (actionArgs) => {
    const by = typeof actionArgs?.by === "number" ? actionArgs.by : 1;
    state.count += by;
    state.items.push(`item-${state.count}`);
    return { count: state.count };
  });
  server.action("fail", () => {
    throw new RestlessError("conflict", "fixture failure");
  });
  const { port } = await server.listen(0, "127.0.0.1");
  return { url: `ws://127.0.0.1:${port}/restless`, close: () => server.close() };
}

/* ------------------------------------------------------------------ */
/* Matchers                                                            */
/*                                                                     */
/* A matcher is JSON. Plain values deep-equal; plain objects match as   */
/* subsets (extra fields in the actual frame are allowed); arrays      */
/* match element-for-element at the same length. An object with any    */
/* `$`-prefixed key is a matcher node (see README.md for the table).   */
/* ------------------------------------------------------------------ */

function deepEqual(a, b) {
  if (a === b) return true;
  if (typeof a !== typeof b || a === null || b === null) return false;
  if (Array.isArray(a) || Array.isArray(b)) {
    return (
      Array.isArray(a) &&
      Array.isArray(b) &&
      a.length === b.length &&
      a.every((v, i) => deepEqual(v, b[i]))
    );
  }
  if (typeof a === "object") {
    const keys = Object.keys(a);
    return (
      keys.length === Object.keys(b).length &&
      keys.every((k) => Object.hasOwn(b, k) && deepEqual(a[k], b[k]))
    );
  }
  return false;
}

function isMatcherNode(v) {
  return (
    v !== null &&
    typeof v === "object" &&
    !Array.isArray(v) &&
    Object.keys(v).some((k) => k.startsWith("$"))
  );
}

const typeOf = (v) => (Array.isArray(v) ? "array" : v === null ? "null" : typeof v);

/**
 * Match `actual` against `matcher`, recording $capture values into
 * ctx.vars. Returns a list of human-readable mismatches (empty = pass).
 * With ctx.deferRefs, $ref / $*Ref checks against not-yet-captured
 * variables are skipped — the caller runs a capture pass first, then a
 * strict pass, so a frame can capture a value and reference it
 * elsewhere in the same frame (e.g. welcome.seq >= snapshots[0].seq).
 */
function match(matcher, actual, ctx, path = "$") {
  const errors = [];
  const fail = (msg) => errors.push(`${path}: ${msg}`);

  if (isMatcherNode(matcher)) {
    if (matcher.$absent === true) {
      // Handled by the parent object; reaching here means a value exists.
      fail(`expected field to be absent, got ${JSON.stringify(actual)}`);
      return errors;
    }
    if (matcher.$capture !== undefined) ctx.vars[matcher.$capture] = structuredClone(actual);
    if (matcher.$any === true) return errors;
    if (matcher.$type !== undefined && typeOf(actual) !== matcher.$type) {
      fail(`expected type ${matcher.$type}, got ${typeOf(actual)} (${JSON.stringify(actual)})`);
    }
    if (matcher.$nonEmpty === true) {
      const len = typeof actual === "string" || Array.isArray(actual) ? actual.length : 0;
      if (len === 0) fail(`expected non-empty string/array, got ${JSON.stringify(actual)}`);
    }
    if (matcher.$length !== undefined) {
      if (!Array.isArray(actual) || actual.length !== matcher.$length) {
        fail(`expected array of length ${matcher.$length}, got ${JSON.stringify(actual)}`);
      }
    }
    if (matcher.$contains !== undefined) {
      if (!Array.isArray(actual)) {
        fail(`expected array containing a match, got ${JSON.stringify(actual)}`);
      } else {
        const found = actual.some((el) => {
          const saved = { ...ctx.vars };
          const errs = match(matcher.$contains, el, ctx, `${path}[]`);
          if (errs.length > 0) ctx.vars = saved; // roll back captures from a non-match
          return errs.length === 0;
        });
        if (!found) fail(`no element matches ${JSON.stringify(matcher.$contains)} in ${JSON.stringify(actual)}`);
      }
    }
    if (matcher.$oneOf !== undefined) {
      const found = matcher.$oneOf.some((alt) => {
        const saved = { ...ctx.vars };
        const errs = match(alt, actual, ctx, path);
        if (errs.length > 0) ctx.vars = saved;
        return errs.length === 0;
      });
      if (!found) fail(`expected one of ${JSON.stringify(matcher.$oneOf)}, got ${JSON.stringify(actual)}`);
    }
    if (matcher.$ref !== undefined) {
      if (!(matcher.$ref in ctx.vars)) {
        if (!ctx.deferRefs) fail(`$ref "${matcher.$ref}" was never captured`);
      } else if (!deepEqual(actual, ctx.vars[matcher.$ref])) {
        fail(`expected captured $${matcher.$ref} = ${JSON.stringify(ctx.vars[matcher.$ref])}, got ${JSON.stringify(actual)}`);
      }
    }
    if (matcher.$not !== undefined && deepEqual(actual, matcher.$not)) {
      fail(`expected value != ${JSON.stringify(matcher.$not)}`);
    }
    for (const [key, cmp] of [["$gt", (a, b) => a > b], ["$gte", (a, b) => a >= b],
                              ["$lt", (a, b) => a < b], ["$lte", (a, b) => a <= b]]) {
      if (matcher[key] !== undefined && !(typeof actual === "number" && cmp(actual, matcher[key]))) {
        fail(`expected number ${key.slice(1)} ${matcher[key]}, got ${JSON.stringify(actual)}`);
      }
      const refKey = `${key}Ref`;
      if (matcher[refKey] !== undefined) {
        const name = matcher[refKey];
        if (!(name in ctx.vars)) {
          if (!ctx.deferRefs) fail(`${refKey} "${name}" was never captured`);
        } else if (!(typeof actual === "number" && cmp(actual, ctx.vars[name]))) {
          fail(`expected number ${key.slice(1)} $${name} (${ctx.vars[name]}), got ${JSON.stringify(actual)}`);
        }
      }
    }
    return errors;
  }

  if (Array.isArray(matcher)) {
    if (!Array.isArray(actual) || actual.length !== matcher.length) {
      fail(`expected array ${JSON.stringify(matcher)}, got ${JSON.stringify(actual)}`);
      return errors;
    }
    matcher.forEach((m, i) => errors.push(...match(m, actual[i], ctx, `${path}[${i}]`)));
    return errors;
  }

  if (matcher !== null && typeof matcher === "object") {
    if (actual === null || typeof actual !== "object" || Array.isArray(actual)) {
      fail(`expected object matching ${JSON.stringify(matcher)}, got ${JSON.stringify(actual)}`);
      return errors;
    }
    for (const [key, sub] of Object.entries(matcher)) {
      if (isMatcherNode(sub) && sub.$absent === true) {
        if (Object.hasOwn(actual, key)) {
          fail(`expected "${key}" to be absent, got ${JSON.stringify(actual[key])}`);
        }
        continue;
      }
      if (!Object.hasOwn(actual, key)) {
        fail(`missing field "${key}" (expected ${JSON.stringify(sub)}) in ${JSON.stringify(actual)}`);
        continue;
      }
      errors.push(...match(sub, actual[key], ctx, `${path}.${key}`));
    }
    return errors;
  }

  if (!deepEqual(matcher, actual)) {
    fail(`expected ${JSON.stringify(matcher)}, got ${JSON.stringify(actual)}`);
  }
  return errors;
}

/** Two-pass match: collect captures first, then check refs strictly. */
function matchFrame(matcher, actual, vars) {
  const ctx = { vars, deferRefs: true };
  match(matcher, actual, ctx);
  ctx.deferRefs = false;
  return match(matcher, actual, ctx);
}

/* ------------------------------------------------------------------ */
/* Patch application (SPEC.md "Patch operations"), implemented here    */
/* from the spec so diff vectors check the wire format itself.         */
/* ------------------------------------------------------------------ */

function applyPatch(doc, patch) {
  let root = structuredClone(doc);
  const navigate = (path) => {
    let cur = root;
    for (const seg of path) {
      if (cur === null || typeof cur !== "object" || !(seg in cur)) {
        throw new Error(`applyPatch: bad path ${JSON.stringify(path)}`);
      }
      cur = cur[seg];
    }
    return cur;
  };
  for (const op of patch) {
    if (op.op === "set") {
      if (op.path.length === 0) root = structuredClone(op.value);
      else navigate(op.path.slice(0, -1))[op.path.at(-1)] = structuredClone(op.value);
    } else if (op.op === "delete") {
      const parent = navigate(op.path.slice(0, -1));
      const key = op.path.at(-1);
      if (Array.isArray(parent)) parent.splice(key, 1);
      else delete parent[key];
    } else if (op.op === "splice") {
      navigate(op.path).splice(op.index, op.deleteCount, ...structuredClone(op.items));
    } else {
      throw new Error(`applyPatch: unknown op ${JSON.stringify(op.op)}`);
    }
  }
  return root;
}

/* ------------------------------------------------------------------ */
/* Raw connection                                                      */
/* ------------------------------------------------------------------ */

class Conn {
  constructor(url) {
    this.ws = new WebSocket(url);
    this.queue = []; // received frames not yet consumed by expect
    this.waiters = [];
    this.closeCode = null;
    this.closeWaiters = [];
    this.ws.on("message", (raw) => {
      let frame;
      try {
        frame = JSON.parse(raw.toString());
      } catch {
        frame = { __unparseable: raw.toString() };
      }
      const waiter = this.waiters.shift();
      if (waiter) waiter.resolve(frame);
      else this.queue.push(frame);
    });
    this.ws.on("close", (code) => {
      this.closeCode = code;
      for (const w of this.closeWaiters.splice(0)) w(code);
      for (const w of this.waiters.splice(0)) {
        w.reject(new Error(`connection closed (code ${code}) while waiting for a frame`));
      }
    });
    this.ws.on("error", () => { /* close follows */ });
  }

  open() {
    return new Promise((resolveOpen, reject) => {
      this.ws.once("open", resolveOpen);
      this.ws.once("error", reject);
    });
  }

  send(frame) {
    this.ws.send(JSON.stringify(frame));
  }

  nextFrame(timeoutMs) {
    if (this.queue.length > 0) return Promise.resolve(this.queue.shift());
    if (this.closeCode !== null) {
      return Promise.reject(new Error(`connection already closed (code ${this.closeCode})`));
    }
    return new Promise((resolveFrame, reject) => {
      const waiter = { resolve: resolveFrame, reject };
      const timer = setTimeout(() => {
        this.waiters = this.waiters.filter((w) => w !== waiter);
        reject(new Error(`timed out after ${timeoutMs}ms waiting for a frame`));
      }, timeoutMs);
      waiter.resolve = (f) => { clearTimeout(timer); resolveFrame(f); };
      waiter.reject = (e) => { clearTimeout(timer); reject(e); };
      this.waiters.push(waiter);
    });
  }

  waitClose(timeoutMs) {
    if (this.closeCode !== null) return Promise.resolve(this.closeCode);
    return new Promise((resolveClose, reject) => {
      const timer = setTimeout(
        () => reject(new Error(`timed out after ${timeoutMs}ms waiting for close`)),
        timeoutMs,
      );
      this.closeWaiters.push((code) => { clearTimeout(timer); resolveClose(code); });
    });
  }

  async expectNone(ms) {
    await new Promise((r) => setTimeout(r, ms));
    if (this.queue.length > 0) {
      throw new Error(`expected no frame for ${ms}ms, got ${JSON.stringify(this.queue[0])}`);
    }
  }

  terminate() {
    try { this.ws.terminate(); } catch { /* already gone */ }
  }
}

/* ------------------------------------------------------------------ */
/* Vector execution                                                    */
/* ------------------------------------------------------------------ */

/** Replace whole-string "$name" placeholders with captured values ("$$" escapes). */
function substitute(value, vars) {
  if (typeof value === "string") {
    if (value.startsWith("$$")) return value.slice(1);
    if (value.startsWith("$")) {
      const name = value.slice(1);
      if (!(name in vars)) throw new Error(`placeholder $${name} was never captured`);
      return structuredClone(vars[name]);
    }
    return value;
  }
  if (Array.isArray(value)) return value.map((v) => substitute(v, vars));
  if (value !== null && typeof value === "object") {
    return Object.fromEntries(Object.entries(value).map(([k, v]) => [k, substitute(v, vars)]));
  }
  return value;
}

async function runVector(vector, url) {
  const conns = new Map();
  const vars = {};
  const getConn = (name) => {
    const conn = conns.get(name);
    if (!conn) throw new Error(`step uses connection "${name}" before connect`);
    return conn;
  };
  try {
    for (const [i, step] of vector.steps.entries()) {
      const where = `step ${i + 1} (${Object.keys(step)[0]})`;
      try {
        if (step.connect !== undefined) {
          conns.get(step.connect)?.terminate();
          const conn = new Conn(url);
          conns.set(step.connect, conn);
          await conn.open();
        } else if (step.disconnect !== undefined) {
          const conn = getConn(step.disconnect);
          conn.ws.close();
          await conn.waitClose(stepTimeoutMs).catch(() => conn.terminate());
          conns.delete(step.disconnect);
        } else if (step.send !== undefined) {
          getConn(step.send.conn).send(substitute(step.send.frame, vars));
        } else if (step.expect !== undefined) {
          const frame = await getConn(step.expect.conn).nextFrame(stepTimeoutMs);
          const errors = matchFrame(step.expect.frame, frame, vars);
          if (errors.length > 0) {
            throw new Error(
              `frame mismatch:\n    ${errors.join("\n    ")}\n  actual frame: ${JSON.stringify(frame)}`,
            );
          }
        } else if (step.expectSet !== undefined) {
          // Consume N frames and match them against the matchers in any
          // order — for places where SPEC.md leaves ordering open
          // (ack vs the diffs it caused; welcome vs resume replay).
          const conn = getConn(step.expectSet.conn);
          const frames = [];
          for (let n = 0; n < step.expectSet.frames.length; n++) {
            frames.push(await conn.nextFrame(stepTimeoutMs));
          }
          const matchers = step.expectSet.frames;
          const used = new Array(frames.length).fill(false);
          const assign = (mi) => {
            if (mi === matchers.length) return true;
            for (let fi = 0; fi < frames.length; fi++) {
              if (used[fi]) continue;
              const saved = { ...vars };
              if (matchFrame(matchers[mi], frames[fi], vars).length === 0) {
                used[fi] = true;
                if (assign(mi + 1)) return true;
                used[fi] = false;
              }
              for (const k of Object.keys(vars)) delete vars[k];
              Object.assign(vars, saved);
            }
            return false;
          };
          if (!assign(0)) {
            throw new Error(
              `no assignment of received frames matches the expected set:\n` +
              `  expected: ${JSON.stringify(matchers)}\n  actual:   ${JSON.stringify(frames)}`,
            );
          }
        } else if (step.expectNone !== undefined) {
          await getConn(step.expectNone.conn).expectNone(step.expectNone.ms ?? 200);
        } else if (step.expectClose !== undefined) {
          const code = await getConn(step.expectClose.conn).waitClose(stepTimeoutMs);
          if (step.expectClose.code !== undefined && code !== step.expectClose.code) {
            throw new Error(`expected close code ${step.expectClose.code}, got ${code}`);
          }
        } else if (step.assertPatch !== undefined) {
          const from = substitute(step.assertPatch.from, vars);
          const patch = substitute(step.assertPatch.patch, vars);
          const result = applyPatch(from, patch);
          if (!deepEqual(result, step.assertPatch.to)) {
            throw new Error(
              `patch does not reproduce the expected value:\n` +
              `  from:   ${JSON.stringify(from)}\n  patch:  ${JSON.stringify(patch)}\n` +
              `  result: ${JSON.stringify(result)}\n  wanted: ${JSON.stringify(step.assertPatch.to)}`,
            );
          }
        } else if (step.sleepMs !== undefined) {
          await new Promise((r) => setTimeout(r, step.sleepMs));
        } else {
          throw new Error(`unknown step: ${JSON.stringify(step)}`);
        }
      } catch (e) {
        throw new Error(`${where}: ${e.message}`);
      }
    }
  } finally {
    for (const conn of conns.values()) conn.terminate();
  }
}

/* ------------------------------------------------------------------ */

const suite = JSON.parse(readFileSync(vectorsPath, "utf8"));
const vectors = suite.vectors.filter((v) => !onlyId || v.id === onlyId);
if (vectors.length === 0) {
  console.error(`conformance: no vector matches --only ${onlyId}`);
  process.exit(2);
}

console.log(
  `Restless conformance: ${suite.name} (protocol ${suite.protocol}), ` +
  `${vectors.length} vector(s)${externalUrl ? ` against ${externalUrl}` : " against the reference fixture"}`,
);

let passed = 0;
const failures = [];
for (const vector of vectors) {
  let fixture;
  try {
    const url = externalUrl ?? (fixture = await startFixture()).url;
    await runVector(vector, url);
    passed++;
    console.log(`  ✓ ${vector.id} — ${vector.title}`);
  } catch (e) {
    failures.push(vector.id);
    console.log(`  ✗ ${vector.id} — ${vector.title}\n    ${e.message.replaceAll("\n", "\n    ")}`);
  } finally {
    await fixture?.close().catch(() => {});
  }
}

console.log(`\n${passed}/${vectors.length} vectors passed.`);
if (failures.length > 0) {
  console.log(`Failed: ${failures.join(", ")}`);
  process.exit(1);
}
