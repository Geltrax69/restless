// Restless demo: a shared task board with no REST endpoints for app data.
//
// One live query ("tasks") and three actions ("create" | "toggle" | "delete").
// Every connected panel subscribes once; the server pushes JSON diffs.
// Open http://localhost:4731 in two tabs (or use the two built-in panels),
// kill one panel's connection, keep editing, then heal it and watch the
// offline outbox flush and the resume replay in the inspector.
//
// Auth is a demo token ("demo") so the auth path is exercised, not bypassed.

import { createServer, type IncomingMessage, type ServerResponse } from 'node:http';
import { readFile } from 'node:fs/promises';
import { existsSync } from 'node:fs';
import { dirname, extname, join, normalize } from 'node:path';
import { fileURLToPath } from 'node:url';
import { createRestlessServer } from '@geltraxgt/restless-server';

const here = dirname(fileURLToPath(import.meta.url)); // apps/demo/dist
const demoRoot = join(here, '..'); // apps/demo
const repoRoot = join(demoRoot, '..', '..');

export interface Task {
  id: string;
  title: string;
  done: boolean;
  createdAt: number;
  updatedAt: number;
}

let nextId = 7;
const tasks: Task[] = [
  { id: 't1', title: 'Subscribe to state, not endpoints', done: true, createdAt: 1, updatedAt: 1 },
  { id: 't2', title: 'Kill Client A, then add a task', done: false, createdAt: 2, updatedAt: 2 },
  { id: 't3', title: 'Heal A and watch the outbox flush', done: false, createdAt: 3, updatedAt: 3 },
  { id: 't4', title: 'Read the diff frames in the inspector', done: false, createdAt: 4, updatedAt: 4 },
  { id: 't5', title: 'Open this page in a second tab', done: false, createdAt: 5, updatedAt: 5 },
  { id: 't6', title: 'Run npm run bench and check the losses', done: false, createdAt: 6, updatedAt: 6 },
];

function board() {
  return {
    tasks: tasks.map((t) => ({ ...t })),
    count: tasks.length,
    open: tasks.filter((t) => !t.done).length,
    updatedAt: Date.now(),
  };
}

// Handler argument order is (ctx, args) per CONTRACT.md; stay tolerant of
// (args, ctx) so the demo keeps working if core settles the other way.
function splitCtxArgs(a: unknown, b: unknown): { ctx: any; args: any } {
  const looksCtx = (v: any) => v && typeof v === 'object' && ('user' in v || 'sessionId' in v);
  if (looksCtx(a)) return { ctx: a, args: b ?? {} };
  if (looksCtx(b)) return { ctx: b, args: a ?? {} };
  return { ctx: a ?? {}, args: b ?? a ?? {} };
}

const restless = createRestlessServer({
  auth: (token?: string) => (token === 'demo' ? { id: 'demo-user', name: 'Demo user' } : null),
  // Dev-only debug HTTP endpoint, OFF unless explicitly enabled:
  //   RESTLESS_DEBUG=1 npm run demo
  //   restless query tasks --url http://127.0.0.1:4731
  // Optional RESTLESS_DEBUG_TOKEN requires x-restless-debug-token.
  ...(process.env.RESTLESS_DEBUG === '1'
    ? { debug: { token: process.env.RESTLESS_DEBUG_TOKEN || undefined, user: { id: 'demo-user' } } }
    : {}),
});

restless.live('tasks', () => board());

restless.action('create', (a: unknown, b: unknown) => {
  const { args } = splitCtxArgs(a, b);
  const title = String(args?.title ?? '').trim().slice(0, 200);
  if (!title) throw new Error('title is required');
  const now = Date.now();
  const task: Task = { id: `t${nextId++}`, title, done: false, createdAt: now, updatedAt: now };
  tasks.push(task);
  return { task };
});

restless.action('toggle', (a: unknown, b: unknown) => {
  const { args } = splitCtxArgs(a, b);
  const task = tasks.find((t) => t.id === args?.id);
  if (!task) throw new Error(`no such task: ${args?.id}`);
  task.done = !task.done;
  task.updatedAt = Date.now();
  return { task: { ...task } };
});

restless.action('delete', (a: unknown, b: unknown) => {
  const { args } = splitCtxArgs(a, b);
  const i = tasks.findIndex((t) => t.id === args?.id);
  if (i < 0) throw new Error(`no such task: ${args?.id}`);
  const [removed] = tasks.splice(i, 1);
  return { removed: removed.id };
});

// --- static hosting: the page, plus the built client/protocol packages so
// the browser can import @geltraxgt/restless-client via an import map. ---
const MIME: Record<string, string> = {
  '.html': 'text/html; charset=utf-8',
  '.js': 'text/javascript; charset=utf-8',
  '.mjs': 'text/javascript; charset=utf-8',
  '.css': 'text/css; charset=utf-8',
  '.json': 'application/json',
  '.png': 'image/png',
  '.gif': 'image/gif',
  '.svg': 'image/svg+xml',
  '.map': 'application/json',
};

async function serveFile(res: ServerResponse, file: string): Promise<boolean> {
  try {
    const body = await readFile(file);
    res.writeHead(200, { 'content-type': MIME[extname(file)] ?? 'application/octet-stream' });
    res.end(body);
    return true;
  } catch {
    return false;
  }
}

const vendorRoots: Record<string, string> = {
  client: join(repoRoot, 'packages', 'client', 'dist'),
  protocol: join(repoRoot, 'packages', 'protocol', 'dist'),
};

const debugHandler = restless.debugHandler();
const httpServer = createServer(async (req: IncomingMessage, res: ServerResponse) => {
  if (await debugHandler(req, res)) return; // no-op unless RESTLESS_DEBUG=1
  const url = new URL(req.url ?? '/', 'http://localhost');
  const path = decodeURIComponent(url.pathname);

  if (path === '/health') {
    res.writeHead(200, { 'content-type': 'application/json' });
    res.end(JSON.stringify({ ok: true, tasks: tasks.length }));
    return;
  }
  if (path === '/' || path === '/index.html') {
    if (await serveFile(res, join(demoRoot, 'public', 'index.html'))) return;
  }
  const vendor = path.match(/^\/vendor\/(client|protocol)\/(.+)$/);
  if (vendor) {
    const root = vendorRoots[vendor[1]];
    const file = normalize(join(root, vendor[2]));
    if (file.startsWith(root) && (await serveFile(res, file))) return;
  }
  res.writeHead(404, { 'content-type': 'text/plain' });
  res.end('not found');
});

restless.attach(httpServer, '/restless');

const port = Number(process.env.PORT ?? 4731);
httpServer.listen(port, () => {
  const clientBuilt = existsSync(join(vendorRoots.client, 'src', 'index.js'));
  console.log(`Restless demo: http://localhost:${port}  (ws path /restless, token "demo")`);
  if (!clientBuilt) {
    console.log('note: @geltraxgt/restless-client dist not found — run `npm run build` first; ' +
      'the page will fall back to speaking the raw protocol.');
  }
});
