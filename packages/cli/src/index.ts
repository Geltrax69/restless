#!/usr/bin/env node
/**
 * @geltraxgt/restless-cli — `restless` bin.
 * Commands: init, dev, doctor, inspect, replay, query, action, tail. All actually run;
 * init/doctor/inspect/dev/replay are covered by child_process tests.
 */
import { readFileSync } from 'node:fs';
import { fileURLToPath, pathToFileURL } from 'node:url';
import { dirname, join } from 'node:path';
import { cmdInit } from './init.js';
import { cmdDoctor } from './doctor.js';
import { cmdInspect } from './inspect.js';
import { cmdDev } from './dev.js';
import { cmdReplay } from './replay.js';
import { cmdQuery, cmdAction, cmdTail, defaultUrl, type RemoteOptions } from './remote.js';

export { cmdInit, cmdDoctor, cmdInspect, cmdDev, cmdReplay, cmdQuery, cmdAction, cmdTail };

const USAGE = `restless — live state protocol CLI

Usage:
  restless init [dir] [--force]        Scaffold an example app (default: ./restless-app)
  restless dev [dir] [--port <n>]      Run ./server.mjs if present, else the built-in echo live server
  restless doctor [--port <n>]         Check Node version, deps, and port availability
  restless inspect <logfile>           Pretty-print a JSONL frame log (diffs expanded)
  restless replay <logfile> <ws-url>   Re-send client frames from a log [--delay ms] [--timeout ms] [--token t]
  restless query <name> [args-json]    Run a live query once, print its data (curl for Restless)
  restless action <name> [args-json]   Run an action once, print its result
  restless tail <query> [args-json]    Subscribe and print snapshot + pretty diffs [--count n]
                                       query/action/tail flags: [--url ws://…|http://…] [--token t]
                                       [--args '<json>'] [--json] [--log frames.jsonl] [--timeout ms]
                                       http --url = dev debug endpoint, or bridge routes with
                                       [--bridge] [--api-key k] [--debug-token t]. Default url:
                                       $RESTLESS_URL or ws://127.0.0.1:4731/restless (the demo)
  restless --help                      Show this help
  restless --version                   Show version
`;

function version(): string {
  try {
    const here = dirname(fileURLToPath(import.meta.url)); // dist/src
    const pkg = JSON.parse(readFileSync(join(here, '..', '..', 'package.json'), 'utf8'));
    return String(pkg.version ?? '0.1.0');
  } catch {
    return '0.1.0';
  }
}

interface Parsed { positional: string[]; flags: Map<string, string | true> }

function parseArgs(argv: string[]): Parsed {
  const positional: string[] = [];
  const flags = new Map<string, string | true>();
  for (let i = 0; i < argv.length; i++) {
    const arg = argv[i];
    if (arg.startsWith('--')) {
      const eq = arg.indexOf('=');
      if (eq > 0) flags.set(arg.slice(2, eq), arg.slice(eq + 1));
      else if (['port', 'delay', 'timeout', 'url', 'token', 'args', 'log', 'count', 'api-key', 'debug-token'].includes(arg.slice(2)) && argv[i + 1] !== undefined) {
        flags.set(arg.slice(2), argv[++i]);
      } else flags.set(arg.slice(2), true);
    } else positional.push(arg);
  }
  return { positional, flags };
}

function numFlag(flags: Map<string, string | true>, name: string, fallback: number): number {
  const v = flags.get(name);
  const n = typeof v === 'string' ? Number(v) : NaN;
  return Number.isFinite(n) && n >= 0 ? n : fallback;
}

export async function run(argv: string[]): Promise<number> {
  const [command, ...rest] = argv;
  if (!command || command === '--help' || command === '-h' || command === 'help') {
    console.log(USAGE);
    return 0;
  }
  if (command === '--version' || command === '-v' || command === 'version') {
    console.log(version());
    return 0;
  }
  const { positional, flags } = parseArgs(rest);
  if (flags.has('help')) { console.log(USAGE); return 0; }
  const port = numFlag(flags, 'port', Number(process.env.PORT ?? 3000));

  switch (command) {
    case 'init':
      return cmdInit(positional[0], flags.has('force'));
    case 'dev':
      return cmdDev(positional[0], port);
    case 'doctor':
      return cmdDoctor(port);
    case 'inspect':
      return cmdInspect(positional[0]);
    case 'replay':
      return cmdReplay(positional[0], positional[1],
        numFlag(flags, 'delay', 0), numFlag(flags, 'timeout', 1000),
        typeof flags.get('token') === 'string' ? String(flags.get('token')) : undefined);
    case 'query':
    case 'action':
    case 'tail': {
      const str = (n: string) => typeof flags.get(n) === 'string' ? String(flags.get(n)) : undefined;
      const opts: RemoteOptions = {
        url: str('url') ?? defaultUrl(),
        token: str('token') ?? process.env.RESTLESS_TOKEN,
        apiKey: str('api-key'),
        debugToken: str('debug-token'),
        bridge: flags.has('bridge'),
        json: flags.has('json'),
        logFile: str('log'),
        timeoutMs: numFlag(flags, 'timeout', command === 'tail' ? 0 : 5000),
      };
      const argsRaw = str('args') ?? positional[1];
      if (command === 'query') return cmdQuery(positional[0], argsRaw, opts);
      if (command === 'action') return cmdAction(positional[0], argsRaw, opts);
      const count = numFlag(flags, 'count', 0);
      return cmdTail(positional[0], argsRaw, { ...opts, count: count > 0 ? count : undefined });
    }
    default:
      console.error(`error: unknown command "${command}"\n\n${USAGE}`);
      return 1;
  }
}

export async function main(argv: string[] = process.argv.slice(2)): Promise<void> {
  try {
    process.exitCode = await run(argv);
  } catch (err) {
    console.error(`error: ${(err as Error).message}`);
    process.exitCode = 1;
  }
}

// Run when executed directly (node dist/src/index.js); the committed
// bin/restless.mjs wrapper imports and calls main() explicitly.
const invokedAs = process.argv[1];
if (invokedAs && import.meta.url === pathToFileURL(invokedAs).href) {
  void main();
}
