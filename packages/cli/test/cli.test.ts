import { test } from 'node:test';
import assert from 'node:assert';
import { execFile, spawn, type ChildProcess } from 'node:child_process';
import { mkdtempSync, existsSync, readFileSync, writeFileSync, statSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { dirname, join } from 'node:path';
import { fileURLToPath } from 'node:url';
import { WebSocket, WebSocketServer } from 'ws';

// dist/test/cli.test.js -> package root is ../..
const pkgRoot = join(dirname(fileURLToPath(import.meta.url)), '..', '..');
const bin = join(pkgRoot, 'bin', 'restless.mjs');

function runCli(args: string[], cwd?: string): Promise<{ code: number; stdout: string; stderr: string }> {
  return new Promise((resolvePromise) => {
    execFile(process.execPath, [bin, ...args], { cwd, timeout: 20000 }, (err, stdout, stderr) => {
      resolvePromise({ code: err ? (err as any).code ?? 1 : 0, stdout, stderr });
    });
  });
}

function waitForOutput(child: ChildProcess, pattern: RegExp, timeoutMs = 15000): Promise<string> {
  return new Promise((resolvePromise, reject) => {
    let buf = '';
    const timer = setTimeout(() => reject(new Error(`timed out waiting for ${pattern}; got: ${buf}`)), timeoutMs);
    child.stdout?.on('data', (d) => {
      buf += d;
      if (pattern.test(buf)) { clearTimeout(timer); resolvePromise(buf); }
    });
    child.stderr?.on('data', (d) => { buf += d; });
    child.on('exit', (code) => {
      clearTimeout(timer);
      reject(new Error(`child exited (${code}) before ${pattern}; output: ${buf}`));
    });
  });
}

test('bin wrapper has shebang + exec bit and runs directly', async () => {
  const content = readFileSync(bin, 'utf8');
  assert.ok(content.startsWith('#!/usr/bin/env node'));
  assert.ok((statSync(bin).mode & 0o111) !== 0, 'bin/restless.mjs must be executable');
  const { code, stdout } = await new Promise<{ code: number; stdout: string }>((resolvePromise) => {
    execFile(bin, ['--help'], { timeout: 20000 }, (err, stdout) => {
      resolvePromise({ code: err ? (err as any).code ?? 1 : 0, stdout });
    });
  });
  assert.equal(code, 0);
  assert.match(stdout, /restless init/);
});

test('init scaffolds an example app and refuses to clobber', async () => {
  const tmp = mkdtempSync(join(tmpdir(), 'restless-init-'));
  const dir = join(tmp, 'my-app');
  const res = await runCli(['init', dir]);
  assert.equal(res.code, 0, res.stderr);
  for (const f of ['package.json', 'server.mjs', 'index.html', 'README.md']) {
    assert.ok(existsSync(join(dir, f)), `missing ${f}`);
  }
  assert.match(readFileSync(join(dir, 'server.mjs'), 'utf8'), /createRestlessServer/);
  assert.match(readFileSync(join(dir, 'server.mjs'), 'utf8'), /server\.live\('tasks'/);

  const again = await runCli(['init', dir]);
  assert.equal(again.code, 1);
  assert.match(again.stderr, /not empty/);

  const forced = await runCli(['init', dir, '--force']);
  assert.equal(forced.code, 0);
});

test('doctor reports node/deps/port and exits 0', async () => {
  const tmp = mkdtempSync(join(tmpdir(), 'restless-doctor-'));
  writeFileSync(join(tmp, 'package.json'), JSON.stringify({
    name: 'x', dependencies: { '@geltraxgt/restless-server': '*' },
  }));
  const res = await runCli(['doctor', '--port', '0'], tmp);
  assert.equal(res.code, 0, res.stdout + res.stderr);
  assert.match(res.stdout, /Node \d+\./);
  assert.match(res.stdout, /Restless deps declared: @geltraxgt\/restless-server/);
  assert.match(res.stdout, /doctor: all critical checks passed/);
});

test('inspect pretty-prints JSONL frames with summary; bad input fails', async () => {
  const tmp = mkdtempSync(join(tmpdir(), 'restless-inspect-'));
  const log = join(tmp, 'frames.jsonl');
  writeFileSync(log, [
    JSON.stringify({ type: 'hello', protocol: 1 }),
    JSON.stringify({ type: 'welcome', sessionId: 's1', seq: 0, resumed: false }),
    JSON.stringify({ type: 'snapshot', id: 'a', query: 'tasks', args: {}, data: [{ id: 1 }], seq: 1 }),
    JSON.stringify({ type: 'diff', id: 'a', seq: 2, patch: [{ op: 'set', path: [0, 'done'], value: true }] }),
    JSON.stringify({ type: 'error', code: 'forbidden', message: 'nope' }),
    '',
  ].join('\n'));
  const res = await runCli(['inspect', log]);
  assert.equal(res.code, 0, res.stderr);
  assert.match(res.stdout, /#3 snapshot id=a seq=1 query=tasks/);
  assert.match(res.stdout, /#4 diff id=a seq=2 patch=/);
  assert.match(res.stdout, /5 frame\(s\) hello=1 welcome=1 snapshot=1 diff=1 error=1/);

  const missing = await runCli(['inspect', join(tmp, 'nope.jsonl')]);
  assert.equal(missing.code, 1);

  const bad = join(tmp, 'bad.jsonl');
  writeFileSync(bad, '{"type":"ping","t":1}\nnot json\n');
  const badRes = await runCli(['inspect', bad]);
  assert.equal(badRes.code, 1);
  assert.match(badRes.stdout, /invalid JSON on line\(s\) 2/);
});

test('dev starts echo live server when no server.mjs; hello/subscribe/action work', async () => {
  const tmp = mkdtempSync(join(tmpdir(), 'restless-dev-'));
  const child = spawn(process.execPath, [bin, 'dev', tmp, '--port', '0'], { stdio: ['ignore', 'pipe', 'pipe'] });
  try {
    const out = await waitForOutput(child, /echo live server listening on http:\/\/localhost:(\d+)/);
    const port = Number(out.match(/localhost:(\d+)/)![1]);
    assert.ok(port > 0);

    const frames: any[] = [];
    const socket = new WebSocket(`ws://127.0.0.1:${port}`);
    await new Promise<void>((r) => socket.on('open', r));
    socket.on('message', (d) => frames.push(JSON.parse(String(d))));
    socket.send(JSON.stringify({ type: 'hello', protocol: 1 }));
    socket.send(JSON.stringify({ type: 'subscribe', id: 's1', query: 'echo', args: {} }));
    socket.send(JSON.stringify({ type: 'action', id: 'a1', name: 'say', args: { text: 'hi' }, idempotencyKey: 'k1' }));
    socket.send(JSON.stringify({ type: 'ping', t: 42 }));
    await new Promise((r) => setTimeout(r, 500));
    socket.close();

    const types = frames.map((f) => f.type);
    assert.ok(types.includes('welcome'), JSON.stringify(frames));
    assert.ok(types.includes('snapshot'));
    assert.ok(types.includes('ack'));
    assert.ok(types.includes('diff'));
    assert.ok(frames.some((f) => f.type === 'pong' && f.t === 42));
    const diff = frames.find((f) => f.type === 'diff');
    assert.deepEqual(diff.patch[0].value, [{ text: 'hi' }]);
  } finally {
    child.kill('SIGINT');
    await new Promise((r) => child.on('exit', r));
  }
});

test('dev runs ./server.mjs when present', async () => {
  const tmp = mkdtempSync(join(tmpdir(), 'restless-dev-app-'));
  writeFileSync(join(tmp, 'server.mjs'),
    `console.log('example server up on port ' + process.env.PORT); setTimeout(() => {}, 30000);\n`);
  const child = spawn(process.execPath, [bin, 'dev', tmp, '--port', '4567'], { stdio: ['ignore', 'pipe', 'pipe'] });
  try {
    const out = await waitForOutput(child, /example server up on port 4567/);
    assert.match(out, /running .*server\.mjs/);
  } finally {
    child.kill('SIGINT');
    await new Promise((r) => child.on('exit', r));
  }
});

test('replay re-sends only client frames and prints server replies', async () => {
  const received: any[] = [];
  const wss = new WebSocketServer({ port: 0 });
  wss.on('connection', (socket) => {
    socket.on('message', (d) => {
      const frame = JSON.parse(String(d));
      received.push(frame);
      if (frame.type === 'hello') socket.send(JSON.stringify({ type: 'welcome', sessionId: 's', seq: 0, resumed: false }));
      if (frame.type === 'action') socket.send(JSON.stringify({ type: 'ack', id: frame.id, result: 'done', seq: 1 }));
    });
  });
  await new Promise<void>((r) => wss.on('listening', r));
  const port = (wss.address() as any).port;
  const tmp = mkdtempSync(join(tmpdir(), 'restless-replay-'));
  const log = join(tmp, 'frames.jsonl');
  writeFileSync(log, [
    JSON.stringify({ type: 'hello', protocol: 1 }),
    JSON.stringify({ type: 'welcome', sessionId: 'old', seq: 0, resumed: false }),
    JSON.stringify({ type: 'subscribe', id: 's1', query: 'tasks', args: {} }),
    JSON.stringify({ type: 'snapshot', id: 's1', query: 'tasks', data: [], seq: 1 }),
    JSON.stringify({ type: 'action', id: 'a1', name: 'createTask', args: { title: 'x' }, idempotencyKey: 'k' }),
  ].join('\n'));
  try {
    const res = await runCli(['replay', log, `ws://127.0.0.1:${port}`, '--timeout', '400']);
    assert.equal(res.code, 0, res.stdout + res.stderr);
    assert.deepEqual(received.map((f) => f.type), ['hello', 'subscribe', 'action']);
    assert.match(res.stdout, /replaying 3 client frame/);
    assert.match(res.stdout, /<- welcome/);
    assert.match(res.stdout, /<- ack id=a1/);
    assert.match(res.stdout, /replay complete: sent 3, received 2/);
  } finally {
    await new Promise<void>((r) => wss.close(() => r()));
  }
});

test('unknown command and missing args exit 1; --version prints', async () => {
  assert.equal((await runCli(['frobnicate'])).code, 1);
  assert.equal((await runCli(['inspect'])).code, 1);
  assert.equal((await runCli(['replay', 'only-one'])).code, 1);
  const v = await runCli(['--version']);
  assert.equal(v.code, 0);
  assert.match(v.stdout.trim(), /^\d+\.\d+\.\d+$/);
});

test('query/action/tail against the demo server (ws + http debug), log export + replay', async (t) => {
  // dist/test/cli.test.js -> repo root is ../../../..
  const repoRoot = join(pkgRoot, '..', '..');
  const demoEntry = join(repoRoot, 'apps', 'demo', 'dist', 'server.js');
  if (!existsSync(demoEntry)) { t.skip('demo not built (run npm run build at repo root)'); return; }

  // Pick a free port, then hand it to the demo.
  const { createServer } = await import('node:net');
  const port = await new Promise<number>((resolvePromise) => {
    const probe = createServer();
    probe.listen(0, '127.0.0.1', () => {
      const p = (probe.address() as any).port;
      probe.close(() => resolvePromise(p));
    });
  });
  const child = spawn(process.execPath, [demoEntry], {
    env: { ...process.env, PORT: String(port), RESTLESS_DEBUG: '1' },
    stdio: ['ignore', 'pipe', 'pipe'],
  });
  const wsUrl = `ws://127.0.0.1:${port}/restless`;
  const httpUrl = `http://127.0.0.1:${port}`;
  try {
    await waitForOutput(child, /Restless demo:/);

    // query over WS
    let res = await runCli(['query', 'tasks', '--url', wsUrl, '--token', 'demo']);
    assert.equal(res.code, 0, res.stderr);
    const board = JSON.parse(res.stdout);
    assert.ok(Array.isArray(board.tasks) && board.tasks.length >= 6);

    // action over WS, then query sees it
    res = await runCli(['action', 'create', '{"title":"cli test task"}', '--url', wsUrl, '--token', 'demo']);
    assert.equal(res.code, 0, res.stderr);
    assert.equal(JSON.parse(res.stdout).task.title, 'cli test task');

    // query + action over the HTTP debug endpoint
    res = await runCli(['query', 'tasks', '--url', httpUrl, '--json']);
    assert.equal(res.code, 0, res.stderr);
    assert.ok(JSON.parse(res.stdout).data.tasks.some((x: any) => x.title === 'cli test task'));
    res = await runCli(['action', 'create', '--args', '{"title":"via debug http"}', '--url', httpUrl]);
    assert.equal(res.code, 0, res.stderr);
    assert.equal(JSON.parse(res.stdout).task.title, 'via debug http');

    // tail: snapshot, then a diff caused by a concurrent action; --log exports JSONL
    const tmp = mkdtempSync(join(tmpdir(), 'restless-tail-'));
    const logFile = join(tmp, 'frames.jsonl');
    const tailPromise = runCli([
      'tail', 'tasks', '--url', wsUrl, '--token', 'demo',
      '--count', '2', '--timeout', '10000', '--log', logFile,
    ]);
    await new Promise((r) => setTimeout(r, 700));
    const act = await runCli(['action', 'create', '{"title":"tail diff task"}', '--url', wsUrl, '--token', 'demo']);
    assert.equal(act.code, 0, act.stderr);
    const tail = await tailPromise;
    assert.equal(tail.code, 0, tail.stdout + tail.stderr);
    assert.match(tail.stdout, /snapshot tasks seq=\d+/);
    assert.match(tail.stdout, /diff tasks seq=\d+/);
    assert.match(tail.stdout, /[~+] tasks\[\d+\]/, 'pretty diff line');

    // Exported log: wrappers, token redacted, inspect + replay understand it.
    const logText = readFileSync(logFile, 'utf8');
    assert.ok(!logText.includes('"demo"'), 'hello token redacted in log');
    const entries = logText.trim().split('\n').map((l) => JSON.parse(l));
    assert.ok(entries.every((e: any) => e.frame && (e.dir === 'in' || e.dir === 'out')));
    const inspected = await runCli(['inspect', logFile]);
    assert.equal(inspected.code, 0, inspected.stderr);
    assert.match(inspected.stdout, /snapshot/);
    assert.match(inspected.stdout, / {4}[~+] tasks\[/, 'inspect expands diffs');

    const replayed = await runCli(['replay', logFile, wsUrl, '--token', 'demo', '--timeout', '500']);
    assert.equal(replayed.code, 0, replayed.stdout + replayed.stderr);
    assert.match(replayed.stdout, /<- welcome/);
    assert.match(replayed.stdout, /<- snapshot/);

    // Errors: wrong token, unknown query, bad args JSON, http tail.
    res = await runCli(['query', 'tasks', '--url', wsUrl, '--token', 'wrong']);
    assert.equal(res.code, 1);
    assert.match(res.stderr, /unauthorized/);
    res = await runCli(['query', 'nope', '--url', wsUrl, '--token', 'demo']);
    assert.equal(res.code, 1);
    assert.match(res.stderr, /not_found/);
    res = await runCli(['action', 'create', 'not-json', '--url', wsUrl, '--token', 'demo']);
    assert.equal(res.code, 1);
    assert.match(res.stderr, /not valid JSON/);
    res = await runCli(['tail', 'tasks', '--url', httpUrl]);
    assert.equal(res.code, 1);
    assert.match(res.stderr, /ws:\/\//);
    res = await runCli(['query', 'nope', '--url', httpUrl]);
    assert.equal(res.code, 1);
    assert.match(res.stderr, /not_found/);
  } finally {
    child.kill('SIGTERM');
    await new Promise((r) => child.on('exit', r));
  }
});

test('inspect pretty-prints diff ops (set/delete/splice) and unwraps log wrappers', async () => {
  const tmp = mkdtempSync(join(tmpdir(), 'restless-pretty-'));
  const log = join(tmp, 'frames.jsonl');
  writeFileSync(log, [
    JSON.stringify({ ts: 1, dir: 'out', frame: { type: 'hello', protocol: 1, token: '[redacted]' } }),
    JSON.stringify({
      ts: 2, dir: 'in',
      frame: {
        type: 'diff', id: 'a', seq: 3,
        patch: [
          { op: 'set', path: ['tasks', 0, 'done'], value: true },
          { op: 'delete', path: ['tasks', 1] },
          { op: 'splice', path: ['tasks'], index: 2, deleteCount: 0, items: [{ id: 't9' }] },
          { op: 'splice', path: ['tasks'], index: 0, deleteCount: 1, items: [] },
          { op: 'set', path: [], value: { fresh: true } },
        ],
      },
    }),
  ].join('\n'));
  const res = await runCli(['inspect', log]);
  assert.equal(res.code, 0, res.stderr);
  assert.match(res.stdout, /~ tasks\[0\]\.done = true/);
  assert.match(res.stdout, /- tasks\[1\]/);
  assert.match(res.stdout, /\+ tasks\[2\] \+= \[\{"id":"t9"\}\]/);
  assert.match(res.stdout, /- tasks\[0\] \(-1 item\)/);
  assert.match(res.stdout, /~ \$ = \{"fresh":true\}/);
  assert.match(res.stdout, /2 frame\(s\) hello=1 diff=1/);
});
