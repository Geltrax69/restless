import { readFileSync } from 'node:fs';
import { WebSocket } from 'ws';
import { parseLog, formatFrame } from './inspect.js';

const CLIENT_TYPES = new Set(['hello', 'subscribe', 'unsubscribe', 'action', 'ping']);

/**
 * `restless replay <logfile> <ws-url> [--delay ms] [--timeout ms]`
 * Re-sends the client frames from a JSONL frame log, in order, printing
 * server frames as they arrive. Server frames in the log are skipped.
 */
export async function cmdReplay(
  file: string | undefined,
  url: string | undefined,
  delayMs: number,
  timeoutMs: number,
  token?: string,
): Promise<number> {
  if (!file || !url) {
    console.error('usage: restless replay <logfile> <ws-url> [--delay ms] [--timeout ms]');
    return 1;
  }
  let text: string;
  try {
    text = readFileSync(file, 'utf8');
  } catch (err) {
    console.error(`error: cannot read ${file}: ${(err as Error).message}`);
    return 1;
  }
  const { frames, badLines } = parseLog(text);
  if (badLines.length) {
    console.error(`error: invalid JSON on line(s) ${badLines.join(', ')}`);
    return 1;
  }
  const clientFrames = frames
    .filter((f) => f && CLIENT_TYPES.has(String(f.type)))
    .map((f) => {
      // Frame logs redact hello tokens; --token puts a real one back.
      if (f!.type === 'hello' && token !== undefined) return { ...f, token };
      if (f!.type === 'hello' && f!.token === '[redacted]') {
        const { token: _redacted, ...rest } = f!;
        return rest;
      }
      return f;
    });
  if (clientFrames.length === 0) {
    console.error('error: log contains no client frames (hello/subscribe/unsubscribe/action/ping)');
    return 1;
  }

  return new Promise((resolvePromise) => {
    const socket = new WebSocket(url);
    let received = 0;
    let settled = false;
    const done = (code: number) => {
      if (settled) return;
      settled = true;
      try { socket.close(); } catch { /* already closed */ }
      resolvePromise(code);
    };
    const connectTimer = setTimeout(() => {
      console.error(`error: timed out connecting to ${url}`);
      done(1);
    }, Math.max(timeoutMs, 1000));

    socket.on('error', (err) => {
      clearTimeout(connectTimer);
      console.error(`error: websocket error: ${err.message}`);
      done(1);
    });
    socket.on('message', (raw) => {
      received++;
      try {
        console.log(`<- ${formatFrame(JSON.parse(String(raw)), received - 1).replace(/^#\d+ /, '')}`);
      } catch {
        console.log(`<- ${String(raw)}`);
      }
    });
    socket.on('open', async () => {
      clearTimeout(connectTimer);
      console.log(`replaying ${clientFrames.length} client frame(s) to ${url}`);
      for (const frame of clientFrames) {
        if (socket.readyState !== WebSocket.OPEN) break;
        console.log(`-> ${formatFrame(frame!, 0).replace(/^#1 /, '')}`);
        socket.send(JSON.stringify(frame));
        if (delayMs > 0) await new Promise((r) => setTimeout(r, delayMs));
      }
      // Give the server a window to answer, then finish.
      setTimeout(() => {
        console.log(`replay complete: sent ${clientFrames.length}, received ${received}`);
        done(0);
      }, timeoutMs);
    });
  });
}
