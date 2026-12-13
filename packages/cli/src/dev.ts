import { spawn } from 'node:child_process';
import { existsSync } from 'node:fs';
import { createServer } from 'node:http';
import { join, resolve } from 'node:path';
import { randomUUID } from 'node:crypto';
import { WebSocketServer, WebSocket } from 'ws';

/**
 * `restless dev [dir] [--port n]`
 * Runs ./server.mjs (or server.js) when present; otherwise starts a built-in
 * echo live server speaking the Restless frame shapes (hello/welcome,
 * subscribe/snapshot, action/ack+diff, ping/pong) so a client can be tried
 * with zero setup. The echo server is a dev aid, not the core server: no
 * auth, no resume buffer, single in-memory state.
 */
export async function cmdDev(dirArg: string | undefined, port: number): Promise<number> {
  const dir = resolve(dirArg ?? '.');
  const entry = ['server.mjs', 'server.js'].map((f) => join(dir, f)).find(existsSync);
  if (entry) {
    console.log(`restless dev: running ${entry} (PORT=${port})`);
    return runChild(entry, dir, port);
  }
  console.log('restless dev: no server.mjs found here.');
  console.log('  Scaffold an app with `restless init`, or run dev in a directory with server.mjs.');
  console.log('  Starting the built-in echo live server instead (Ctrl-C to stop).');
  return runEchoServer(port);
}

function runChild(entry: string, cwd: string, port: number): Promise<number> {
  return new Promise((resolvePromise) => {
    const child = spawn(process.execPath, [entry], {
      cwd,
      stdio: 'inherit',
      env: { ...process.env, PORT: String(port) },
    });
    const forward = (signal: NodeJS.Signals) => child.kill(signal);
    process.on('SIGINT', forward);
    process.on('SIGTERM', forward);
    child.on('error', (err) => {
      console.error(`error: failed to start ${entry}: ${err.message}`);
      resolvePromise(1);
    });
    child.on('exit', (code, signal) => {
      process.off('SIGINT', forward);
      process.off('SIGTERM', forward);
      resolvePromise(code ?? (signal ? 1 : 0));
    });
  });
}

function runEchoServer(port: number): Promise<number> {
  const state: { messages: unknown[] } = { messages: [] };
  let seq = 0;
  const subscribers = new Map<WebSocket, Map<string, string>>(); // socket -> subId -> query

  const http = createServer((req, res) => {
    if (req.url === '/healthz') {
      res.writeHead(200, { 'content-type': 'application/json' });
      res.end(JSON.stringify({ ok: true, echo: true, seq }));
      return;
    }
    res.writeHead(200, { 'content-type': 'text/html' });
    res.end(`<!doctype html><title>Restless echo dev server</title>
<h1>Restless echo live server</h1>
<p>Connect a WebSocket client to this origin and speak Restless frames:
<code>hello</code>, <code>subscribe</code> (any query returns
<code>{ messages: [...] }</code>), <code>action</code> (appends args to
messages and pushes a diff to subscribers), <code>ping</code>.</p>
<p>Scaffold a real app with <code>restless init</code>.</p>`);
  });

  const wss = new WebSocketServer({ server: http });
  wss.on('connection', (socket) => {
    const sessionId = randomUUID();
    subscribers.set(socket, new Map());
    const send = (frame: unknown) => {
      if (socket.readyState === WebSocket.OPEN) socket.send(JSON.stringify(frame));
    };
    socket.on('message', (raw) => {
      let frame: any;
      try { frame = JSON.parse(String(raw)); } catch {
        send({ type: 'error', code: 'bad_request', message: 'frame is not valid JSON' });
        return;
      }
      switch (frame.type) {
        case 'hello':
          send({ type: 'welcome', sessionId, seq, resumed: false });
          break;
        case 'subscribe':
          subscribers.get(socket)?.set(String(frame.id), String(frame.query ?? 'echo'));
          send({ type: 'snapshot', id: frame.id, query: frame.query, args: frame.args ?? {}, data: state, seq: ++seq });
          break;
        case 'unsubscribe':
          subscribers.get(socket)?.delete(String(frame.id));
          break;
        case 'action': {
          state.messages.push(frame.args ?? null);
          send({ type: 'ack', id: frame.id, result: { messages: state.messages.length }, seq: ++seq });
          for (const [peer, subs] of subscribers) {
            for (const subId of subs.keys()) {
              if (peer.readyState === WebSocket.OPEN) {
                peer.send(JSON.stringify({
                  type: 'diff', id: subId, seq: ++seq,
                  patch: [{ op: 'set', path: ['messages'], value: state.messages }],
                }));
              }
            }
          }
          break;
        }
        case 'ping':
          send({ type: 'pong', t: frame.t });
          break;
        default:
          send({ type: 'error', id: frame.id, code: 'bad_request', message: `unknown frame type: ${frame.type}` });
      }
    });
    socket.on('close', () => subscribers.delete(socket));
  });

  return new Promise((resolvePromise) => {
    http.once('error', (err) => {
      console.error(`error: echo server failed: ${err.message}`);
      resolvePromise(1);
    });
    http.listen(port, () => {
      const addr = http.address();
      const actual = typeof addr === 'object' && addr ? addr.port : port;
      console.log(`restless echo live server listening on http://localhost:${actual} (ws://localhost:${actual})`);
    });
    const shutdown = () => {
      wss.close();
      http.close(() => resolvePromise(0));
      // Do not hang forever on open sockets.
      setTimeout(() => resolvePromise(0), 500).unref();
    };
    process.once('SIGINT', shutdown);
    process.once('SIGTERM', shutdown);
  });
}
