import { appendFileSync } from 'node:fs';
import { randomUUID } from 'node:crypto';
import { WebSocket } from 'ws';
import { formatPatch } from './inspect.js';

/**
 * `restless query|action|tail` — curl for a running Restless server.
 *
 * Default transport is the wire protocol itself (hello/subscribe/action
 * over WebSocket), so it works against any server, including the demo:
 *
 *   restless query tasks --url ws://127.0.0.1:4731/restless --token demo
 *   restless action create '{"title":"hi"}' --token demo
 *   restless tail tasks --token demo [--count n] [--timeout ms] [--log frames.jsonl]
 *
 * With an http(s) --url it uses HTTP instead: the dev-only debug
 * endpoint (`/__restless/debug/...`) by default, or the bridge routes
 * (`/queries/:name`, `/actions/:name`, `--api-key`) with --bridge.
 * `tail` needs the WebSocket transport (live diffs); HTTP tail errors.
 *
 * --log appends every frame both ways as JSONL wrappers
 * `{ts, dir, frame}` (hello token redacted) — feed it to
 * `restless inspect` / `restless replay --token …`.
 */

export interface RemoteOptions {
  url: string;
  token?: string;
  apiKey?: string;
  debugToken?: string;
  bridge?: boolean;
  json?: boolean;
  logFile?: string;
  timeoutMs: number;
}

const PROTOCOL_VERSION = 1;

export function defaultUrl(): string {
  return process.env.RESTLESS_URL ?? 'ws://127.0.0.1:4731/restless';
}

class FrameLogger {
  constructor(private file: string | undefined) {}
  log(dir: 'in' | 'out', frame: Record<string, unknown>): void {
    if (!this.file) return;
    const copy: Record<string, unknown> = { ...frame };
    if ('token' in copy) copy.token = '[redacted]';
    appendFileSync(this.file, JSON.stringify({ ts: Date.now(), dir, frame: copy }) + '\n');
  }
}

function printData(data: unknown, json: boolean | undefined): void {
  if (json) console.log(JSON.stringify({ data: data ?? null }));
  else console.log(JSON.stringify(data ?? null, null, 2));
}

function fail(message: string): number {
  console.error(`error: ${message}`);
  return 1;
}

export function parseArgsJson(raw: string | undefined, what: string): { args: unknown } | { error: string } {
  if (raw === undefined) return { args: {} };
  try {
    return { args: JSON.parse(raw) };
  } catch {
    return { error: `${what} is not valid JSON: ${raw}` };
  }
}

/* ---------------- HTTP transport (debug endpoint / bridge) ---------------- */

async function httpCall(
  kind: 'query' | 'action',
  name: string,
  args: unknown,
  opts: RemoteOptions,
): Promise<number> {
  const base = opts.url.replace(/\/$/, '');
  const headers: Record<string, string> = { 'content-type': 'application/json' };
  if (opts.apiKey) headers['x-api-key'] = opts.apiKey;
  if (opts.debugToken) headers['x-restless-debug-token'] = opts.debugToken;
  let url: string;
  let init: RequestInit;
  if (kind === 'query') {
    const qs = `?args=${encodeURIComponent(JSON.stringify(args ?? {}))}`;
    url = opts.bridge
      ? `${base}/queries/${encodeURIComponent(name)}${qs}`
      : `${base}/__restless/debug/queries/${encodeURIComponent(name)}${qs}`;
    init = { method: 'GET', headers };
  } else {
    url = opts.bridge
      ? `${base}/actions/${encodeURIComponent(name)}`
      : `${base}/__restless/debug/actions/${encodeURIComponent(name)}`;
    init = {
      method: 'POST',
      headers,
      body: JSON.stringify(opts.bridge ? (args ?? {}) : { args: args ?? {} }),
    };
  }
  let res: Response;
  try {
    res = await fetch(url, { ...init, signal: AbortSignal.timeout(opts.timeoutMs) });
  } catch (err) {
    return fail(`request to ${url} failed: ${(err as Error).message}`);
  }
  const text = await res.text();
  let body: any;
  try { body = JSON.parse(text); } catch { body = undefined; }
  if (!res.ok) {
    const e = body?.error;
    return fail(e ? `${e.code ?? res.status}: ${e.message ?? text}` : `HTTP ${res.status}: ${text.slice(0, 200)}`);
  }
  printData(body?.data ?? body, opts.json);
  return 0;
}

/* ---------------- WebSocket transport ---------------- */

interface Session {
  socket: WebSocket;
  logger: FrameLogger;
  send(frame: Record<string, unknown>): void;
  /** Next server frame matching pred; rejects on error frame / timeout / close. */
  waitFor(pred: (f: any) => boolean, what: string): Promise<any>;
  onFrame(fn: (f: any) => void): void;
  close(): void;
}

function connect(opts: RemoteOptions): Promise<Session> {
  return new Promise((resolvePromise, rejectPromise) => {
    const socket = new WebSocket(opts.url);
    const logger = new FrameLogger(opts.logFile);
    const listeners: ((f: any) => void)[] = [];
    let settled = false;

    const session: Session = {
      socket,
      logger,
      send(frame) {
        logger.log('out', frame);
        socket.send(JSON.stringify(frame));
      },
      onFrame(fn) { listeners.push(fn); },
      waitFor(pred, what) {
        return new Promise((resolveWait, rejectWait) => {
          const timer = setTimeout(() => {
            cleanup();
            rejectWait(new Error(`timed out after ${opts.timeoutMs}ms waiting for ${what}`));
          }, opts.timeoutMs);
          const cleanup = () => {
            if (timer) clearTimeout(timer);
            const i = listeners.indexOf(handler);
            if (i >= 0) listeners.splice(i, 1);
          };
          const handler = (f: any) => {
            if (f.type === 'error') {
              cleanup();
              rejectWait(new Error(`${f.code ?? 'error'}: ${f.message ?? 'server error'}`));
            } else if (pred(f)) {
              cleanup();
              resolveWait(f);
            }
          };
          listeners.push(handler);
        });
      },
      close() {
        try { socket.close(); } catch { /* already closed */ }
      },
    };

    const connectTimer = setTimeout(() => {
      if (!settled) { settled = true; rejectPromise(new Error(`timed out connecting to ${opts.url}`)); }
    }, opts.timeoutMs);

    socket.on('error', (err) => {
      clearTimeout(connectTimer);
      if (!settled) { settled = true; rejectPromise(new Error(`websocket error: ${err.message}`)); }
    });
    socket.on('message', (raw) => {
      let frame: any;
      try { frame = JSON.parse(String(raw)); } catch { return; }
      logger.log('in', frame);
      for (const fn of [...listeners]) fn(frame);
    });
    socket.on('open', async () => {
      clearTimeout(connectTimer);
      try {
        const welcomeP = session.waitFor((f) => f.type === 'welcome', 'welcome');
        session.send({
          type: 'hello', protocol: PROTOCOL_VERSION,
          ...(opts.token !== undefined ? { token: opts.token } : {}),
        });
        await welcomeP;
        if (!settled) { settled = true; resolvePromise(session); }
      } catch (err) {
        if (!settled) { settled = true; rejectPromise(err as Error); }
        session.close();
      }
    });
  });
}

function isHttp(url: string): boolean {
  return url.startsWith('http://') || url.startsWith('https://');
}

export async function cmdQuery(name: string | undefined, argsRaw: string | undefined, opts: RemoteOptions): Promise<number> {
  if (!name) return fail('usage: restless query <name> [args-json] [--url <ws|http>] [--token t]');
  const parsed = parseArgsJson(argsRaw, 'args');
  if ('error' in parsed) return fail(parsed.error);
  if (isHttp(opts.url)) return httpCall('query', name, parsed.args, opts);
  let session: Session;
  try { session = await connect(opts); } catch (err) { return fail((err as Error).message); }
  try {
    const id = `q-${randomUUID().slice(0, 8)}`;
    const snapshotP = session.waitFor((f) => f.type === 'snapshot' && f.id === id, `snapshot for "${name}"`);
    session.send({ type: 'subscribe', id, query: name, args: parsed.args });
    const snapshot = await snapshotP;
    printData(snapshot.data, opts.json);
    return 0;
  } catch (err) {
    return fail((err as Error).message);
  } finally {
    session.close();
  }
}

export async function cmdAction(name: string | undefined, argsRaw: string | undefined, opts: RemoteOptions): Promise<number> {
  if (!name) return fail('usage: restless action <name> [args-json] [--url <ws|http>] [--token t]');
  const parsed = parseArgsJson(argsRaw, 'args');
  if ('error' in parsed) return fail(parsed.error);
  if (isHttp(opts.url)) return httpCall('action', name, parsed.args, opts);
  let session: Session;
  try { session = await connect(opts); } catch (err) { return fail((err as Error).message); }
  try {
    const id = `a-${randomUUID().slice(0, 8)}`;
    const ackP = session.waitFor((f) => f.type === 'ack' && f.id === id, `ack for "${name}"`);
    session.send({
      type: 'action', id, name, args: parsed.args,
      idempotencyKey: randomUUID(),
    });
    const ack = await ackP;
    printData(ack.result, opts.json);
    return 0;
  } catch (err) {
    return fail((err as Error).message);
  } finally {
    session.close();
  }
}

export async function cmdTail(
  name: string | undefined,
  argsRaw: string | undefined,
  opts: RemoteOptions & { count?: number },
): Promise<number> {
  if (!name) return fail('usage: restless tail <query> [args-json] [--url <ws>] [--token t] [--count n] [--timeout ms] [--log file]');
  const parsed = parseArgsJson(argsRaw, 'args');
  if ('error' in parsed) return fail(parsed.error);
  if (isHttp(opts.url)) {
    return fail('tail needs a ws:// url (live diffs); HTTP debug/bridge endpoints are request/response only');
  }
  let session: Session;
  try {
    session = await connect({ ...opts, timeoutMs: opts.timeoutMs > 0 ? opts.timeoutMs : 5000 });
  } catch (err) { return fail((err as Error).message); }

  return new Promise((resolvePromise) => {
    let seen = 0; // snapshot + diff frames
    let done = false;
    const finish = (code: number) => {
      if (done) return;
      done = true;
      if (timer) clearTimeout(timer);
      process.off('SIGINT', onSigint);
      session.close();
      resolvePromise(code);
    };
    const onSigint = () => finish(0);
    process.once('SIGINT', onSigint);
    // --timeout (when > 0) bounds the whole tail; otherwise run until
    // --count frames arrive or Ctrl-C.
    const timer = opts.timeoutMs > 0
      ? setTimeout(() => finish(seen > 0 ? 0 : 1), opts.timeoutMs)
      : null;

    const id = `t-${randomUUID().slice(0, 8)}`;
    session.onFrame((f) => {
      if (f.type === 'error') {
        console.error(`error: ${f.code ?? 'error'}: ${f.message ?? 'server error'}`);
        finish(1);
        return;
      }
      if (f.id !== id) return;
      if (f.type === 'snapshot') {
        seen++;
        console.log(`snapshot ${name} seq=${f.seq}`);
        printData(f.data, opts.json);
      } else if (f.type === 'diff') {
        seen++;
        console.log(`diff ${name} seq=${f.seq}`);
        for (const line of formatPatch(f.patch)) console.log(`  ${line}`);
        if (opts.json) console.log(JSON.stringify({ patch: f.patch }));
      } else {
        return;
      }
      if (opts.count && seen >= opts.count) finish(0);
    });
    session.send({ type: 'subscribe', id, query: name, args: parsed.args });
  });
}
