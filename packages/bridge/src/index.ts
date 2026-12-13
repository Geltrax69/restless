/**
 * @geltraxgt/restless-bridge — REST outward face for a Restless server.
 *
 * The bridge deliberately depends on a small structural interface
 * ({@link BridgeServer}) instead of importing @geltraxgt/restless-server, so it can be
 * built and tested before/independently of the core server package, and so
 * any object with the same shape can be bridged.
 *
 * Integration wiring (once the core server lands) is one line if the server
 * exposes `query`/`act`, or via {@link adaptServer} if it exposes handler
 * registries instead:
 *
 * ```ts
 * import { createBridge } from '@geltraxgt/restless-bridge';
 * const bridge = createBridge(server, { apiKeys: { 'secret': { scopes: ['*'] } } });
 * http.createServer(bridge.handler()).listen(8080);
 * ```
 */
import type { IncomingMessage, ServerResponse } from 'node:http';
import { createServer, type Server } from 'node:http';
import { createHmac, randomUUID, timingSafeEqual } from 'node:crypto';

/** Context passed to query/action/webhook handlers invoked via the bridge. */
export interface BridgeContext {
  user?: unknown;
  apiKey?: string;
  scopes: string[];
  sessionId?: string;
  source: 'bridge' | 'webhook' | 'openapi';
  /** Publish live-query updates (bound to the server, when available). */
  publish: (query?: string) => void | Promise<void>;
}

/**
 * Minimal server interface the bridge needs. The core Restless server is
 * expected to satisfy this directly or through {@link adaptServer}.
 */
export interface RegistryEntryInfo {
  name: string;
  description?: string;
  inputSchema?: Record<string, unknown>;
  outputSchema?: Record<string, unknown>;
}

export interface BridgeServer {
  query(name: string, args: unknown, ctx: BridgeContext): unknown | Promise<unknown>;
  act(name: string, args: unknown, ctx: BridgeContext, idempotencyKey?: string): unknown | Promise<unknown>;
  publish?(query?: string): void | Promise<void>;
  /** Optional introspection for OpenAPI generation (@geltraxgt/restless-server provides all three). */
  liveNames?(): string[];
  actionNames?(): string[];
  registry?(): { live: RegistryEntryInfo[]; actions: RegistryEntryInfo[] };
}

export interface CorsOptions {
  /** Allowed origins: '*' (default when cors enabled) or an explicit list. */
  origins?: '*' | string[];
  methods?: string[];
  allowedHeaders?: string[];
  exposedHeaders?: string[];
  /** Echo the request origin (never '*') and send allow-credentials. */
  credentials?: boolean;
  maxAgeSec?: number;
}

export interface OpenApiOptions {
  title?: string;
  version?: string;
  description?: string;
  servers?: { url: string; description?: string }[];
  /** Where the spec JSON is served. Default '/openapi.json' ('/docs.json' is an alias). */
  docsPath?: string;
  /** Set false to not serve the spec (bridge.openApiSpec() still works). */
  enabled?: boolean;
  /**
   * Require a valid x-api-key for the docs routes. Default: true when
   * apiKeys are configured (the spec lists your query/action names),
   * false for an open bridge.
   */
  requireAuth?: boolean;
  /** Explicit query/action docs; merged over registry discovery (also the
   *  way to document an opaque BridgeServer with no introspection). */
  queries?: (string | RegistryEntryInfo)[];
  actions?: (string | RegistryEntryInfo)[];
}

export interface WebhookOptions {
  /** HMAC-SHA256 secret; deliveries must send a valid signature header. */
  secret?: string;
  /** Signature header name. Default 'x-restless-signature'. */
  signatureHeader?: string;
  /** Max age (sec) for timestamped signatures `t=…,v1=…`. Default 300. */
  toleranceSec?: number;
}

export interface ApiKeyConfig {
  scopes: string[];
  user?: unknown;
}

export interface RateLimitOptions {
  /** Token-bucket capacity (burst). Default 60. */
  capacity?: number;
  /** Tokens refilled per second. Default: capacity. */
  refillPerSec?: number;
  /** Alternative spelling: `max` requests per `windowMs`. */
  max?: number;
  windowMs?: number;
}

export interface BridgeOptions {
  /**
   * Map of API key -> config (or bare scope list). When non-empty, every
   * query/action request must send `x-api-key`; scopes are `query:<name>`,
   * `action:<name>`, `query:*`, `action:*`, or `*`.
   * When omitted/empty the bridge is open (local development only).
   */
  apiKeys?: Record<string, ApiKeyConfig | string[]>;
  /** Token-bucket rate limit per API key (per IP when unauthenticated). `false` disables. */
  rateLimit?: RateLimitOptions | false;
  /** Also require a valid x-api-key (scope `webhook:<name>`/`*`) on webhooks. Default false. */
  requireWebhookApiKey?: boolean;
  /** Max request body bytes. Default 1 MiB. */
  maxBodyBytes?: number;
  /** Max remembered webhook idempotency keys (FIFO eviction). Default 1000. */
  idempotencyCacheSize?: number;
  onError?: (err: unknown, req: IncomingMessage) => void;
  /**
   * CORS. Off by default (no CORS headers; browsers block cross-origin
   * reads). `true` allows any origin; pass CorsOptions to restrict.
   * Preflight (OPTIONS + Access-Control-Request-Method) is answered
   * before auth/rate-limiting.
   */
  cors?: boolean | CorsOptions;
  /** Per-webhook HMAC secrets, alternative to onWebhook(name, fn, {secret}). */
  webhookSecrets?: Record<string, string>;
  /** Default webhook signature header. Default 'x-restless-signature'. */
  webhookSignatureHeader?: string;
  /** OpenAPI 3 generation from the live/action registry + served spec JSON. */
  openapi?: OpenApiOptions;
}

export type WebhookHandler = (
  payload: unknown,
  ctx: BridgeContext & { idempotencyKey?: string; headers: IncomingMessage['headers'] },
) => unknown | Promise<unknown>;

export class BridgeError extends Error {
  code: string;
  status: number;
  constructor(code: string, message: string, status = 500) {
    super(message);
    this.name = 'BridgeError';
    this.code = code;
    this.status = status;
  }
}

const CODE_STATUS: Record<string, number> = {
  unauthorized: 401, forbidden: 403, not_found: 404, bad_request: 400,
  conflict: 409, version: 400, rate_limited: 429, payload_too_large: 413,
  internal: 500, method_not_allowed: 405,
};

type HandlerFn = (args: unknown, ctx: BridgeContext) => unknown | Promise<unknown>;
type RegistryEntry = HandlerFn | {
  fn?: HandlerFn; handler?: HandlerFn;
  authorize?: (ctx: BridgeContext, args: unknown) => boolean | Promise<boolean>;
  description?: string;
  inputSchema?: Record<string, unknown>;
  outputSchema?: Record<string, unknown>;
};
type Registry = Map<string, RegistryEntry> | Record<string, RegistryEntry>;

function registryLookup(reg: Registry | undefined, name: string) {
  if (!reg) return undefined;
  return reg instanceof Map ? reg.get(name) : reg[name];
}

async function invokeRegistry(reg: Registry | undefined, kind: string, name: string, args: unknown, ctx: BridgeContext) {
  const entry = registryLookup(reg, name);
  if (!entry) throw new BridgeError('not_found', `${kind} not found: ${name}`, 404);
  const fn = typeof entry === 'function' ? entry : entry.fn ?? entry.handler;
  if (!fn) throw new BridgeError('internal', `${kind} ${name} has no handler function`, 500);
  if (typeof entry !== 'function' && entry.authorize) {
    if (!(await entry.authorize(ctx, args))) {
      throw new BridgeError('forbidden', `forbidden: ${kind}:${name}`, 403);
    }
  }
  // Registry handlers are invoked as fn(args, ctx) — documented adapter contract.
  return fn(args, ctx);
}

/**
 * Adapt a server object to {@link BridgeServer}. Accepts, in order:
 * 1. `{ query(name,args,ctx), act(name,args,ctx), publish?() }` (also
 *    `runQuery`/`executeQuery` and `runAction`/`executeAction`/`callAction`).
 * 2. Handler registries (Maps or records) under `liveQueries|queries|liveHandlers`
 *    and `actions|actionHandlers` (or `live`/`action` when those are
 *    Maps/records rather than the contract registrar functions). Entries are
 *    `fn(args,ctx)` or `{ fn|handler, authorize? }`.
 *
 * A server exposing only the contract registrars `.live(name,fn)` /
 * `.action(name,fn)` cannot be queried from outside; adaptServer throws a
 * TypeError saying so instead of failing obscurely per-request. Integration
 * then needs the core server to expose query/act or its registries.
 */
export function adaptServer(server: unknown): BridgeServer {
  if (!server || typeof server !== 'object') {
    throw new TypeError('createBridge: server must be an object');
  }
  const s = server as Record<string, unknown>;
  const publish = typeof s.publish === 'function'
    ? (q?: string) => (s.publish as (q?: string) => void | Promise<void>).call(server, q)
    : undefined;

  const queryFn = ['query', 'runQuery', 'executeQuery'].find((k) => typeof s[k] === 'function');
  const actFn = ['act', 'runAction', 'executeAction', 'callAction'].find((k) => typeof s[k] === 'function');
  if (queryFn && actFn) {
    return {
      query: (name, args, ctx) => (s[queryFn] as Function).call(server, name, args, ctx),
      act: (name, args, ctx, idempotencyKey) =>
        (s[actFn] as Function).call(server, name, args, ctx, idempotencyKey),
      publish,
      ...(typeof s.liveNames === 'function'
        ? { liveNames: () => (s.liveNames as Function).call(server) as string[] } : {}),
      ...(typeof s.actionNames === 'function'
        ? { actionNames: () => (s.actionNames as Function).call(server) as string[] } : {}),
      ...(typeof s.registry === 'function'
        ? { registry: () => (s.registry as Function).call(server) } : {}),
    };
  }

  const liveReg = (s.liveQueries ?? s.queries ?? s.liveHandlers ??
    (typeof s.live === 'object' && s.live !== null ? s.live : undefined)) as Registry | undefined;
  const actionReg = (s.actions ?? s.actionHandlers ??
    (typeof s.action === 'object' && s.action !== null ? s.action : undefined)) as Registry | undefined;
  if (liveReg || actionReg) {
    const names = (reg: Registry | undefined) =>
      reg instanceof Map ? [...reg.keys()] : Object.keys(reg ?? {});
    const info = (reg: Registry | undefined): RegistryEntryInfo[] =>
      names(reg).map((name) => {
        const entry = registryLookup(reg, name);
        if (!entry || typeof entry === 'function') return { name };
        return {
          name,
          ...(entry.description !== undefined ? { description: entry.description } : {}),
          ...(entry.inputSchema !== undefined ? { inputSchema: entry.inputSchema } : {}),
          ...(entry.outputSchema !== undefined ? { outputSchema: entry.outputSchema } : {}),
        };
      });
    return {
      query: (name, args, ctx) => invokeRegistry(liveReg, 'query', name, args, ctx),
      act: (name, args, ctx) => invokeRegistry(actionReg, 'action', name, args, ctx),
      publish,
      liveNames: () => names(liveReg),
      actionNames: () => names(actionReg),
      registry: () => ({ live: info(liveReg), actions: info(actionReg) }),
    };
  }

  throw new TypeError(
    'createBridge: server exposes neither query()/act() nor live/action handler ' +
    'registries. The contract registrars .live(name,fn)/.action(name,fn) alone are ' +
    'not callable from the bridge; expose query/act or the registries, or pass a ' +
    'BridgeServer-shaped object.',
  );
}

interface Bucket { tokens: number; updated: number }

export interface Bridge {
  handler(): (req: IncomingMessage, res: ServerResponse) => void;
  /** Register a webhook inbox handler. Handler may mutate state, then call ctx.publish().
   *  Pass { secret } to require HMAC-SHA256 signed deliveries. */
  onWebhook(name: string, handler: WebhookHandler, opts?: WebhookOptions): Bridge;
  /** Register a local action (e.g. an OpenAPI stub) served by POST /actions/:name,
   *  taking precedence over the server's action of the same name. */
  registerAction(name: string, fn: HandlerFn, meta?: Omit<RegistryEntryInfo, 'name'>): Bridge;
  /** OpenAPI 3.0 spec generated from the live/action/webhook registry. */
  openApiSpec(): Record<string, unknown>;
  listen(port?: number): Promise<{ port: number; server: Server; close(): Promise<void> }>;
}


/* ------------------------------------------------------------------ */
/* Webhook HMAC signatures                                             */
/* ------------------------------------------------------------------ */

/**
 * Sign a webhook body for the `x-restless-signature` header.
 * Without a timestamp: `sha256=<hex hmac of body>`.
 * With one: `t=<unix-sec>,v1=<hex hmac of "<t>.<body>">` (replay window
 * enforced on verify). Senders outside this package can do the same
 * with any HMAC-SHA256 implementation.
 */
export function signWebhookPayload(
  secret: string,
  body: string | Buffer,
  timestampSec?: number,
): string {
  const payload = timestampSec !== undefined
    ? `${timestampSec}.${Buffer.isBuffer(body) ? body.toString('utf8') : body}`
    : body;
  const hex = createHmac('sha256', secret).update(payload).digest('hex');
  return timestampSec !== undefined ? `t=${timestampSec},v1=${hex}` : `sha256=${hex}`;
}

/** Constant-time verification of a signature header against the raw body. */
export function verifyWebhookSignature(
  secret: string,
  body: string | Buffer,
  header: string | undefined,
  opts: { toleranceSec?: number; nowSec?: number } = {},
): boolean {
  if (!header || typeof header !== 'string') return false;
  let presented: string | undefined;
  let timestamp: number | undefined;
  if (header.includes('=')) {
    for (const part of header.split(',')) {
      const eq = part.indexOf('=');
      if (eq < 0) continue;
      const k = part.slice(0, eq).trim();
      const v = part.slice(eq + 1).trim();
      if (k === 'sha256' || k === 'v1') presented = v;
      if (k === 't') timestamp = Number(v);
    }
  } else {
    presented = header.trim(); // bare hex
  }
  if (!presented || !/^[0-9a-fA-F]+$/.test(presented)) return false;
  if (timestamp !== undefined) {
    if (!Number.isFinite(timestamp)) return false;
    const tolerance = opts.toleranceSec ?? 300;
    const now = opts.nowSec ?? Math.floor(Date.now() / 1000);
    if (Math.abs(now - timestamp) > tolerance) return false;
  }
  const payload = timestamp !== undefined
    ? `${timestamp}.${Buffer.isBuffer(body) ? body.toString('utf8') : body}`
    : body;
  const expected = createHmac('sha256', secret).update(payload).digest();
  const given = Buffer.from(presented, 'hex');
  return given.length === expected.length && timingSafeEqual(given, expected);
}

/* ------------------------------------------------------------------ */
/* OpenAPI 3 generation (registry -> spec)                             */
/* ------------------------------------------------------------------ */

export interface GenerateOpenApiInput {
  live?: RegistryEntryInfo[];
  actions?: RegistryEntryInfo[];
  webhooks?: { name: string; signed?: boolean }[];
  title?: string;
  version?: string;
  description?: string;
  servers?: { url: string; description?: string }[];
  /** Include the x-api-key security scheme + per-operation security. */
  apiKeyAuth?: boolean;
}

const ANY_OBJECT = { type: 'object', additionalProperties: true } as const;

function operationId(prefix: string, name: string): string {
  return `${prefix}_${name.replace(/[^A-Za-z0-9_]/g, '_')}`;
}

/**
 * Generate an OpenAPI 3.0 document for the bridge routes. Schemas come
 * from registry metadata when handlers declared them; otherwise args
 * and data are documented honestly as arbitrary JSON objects (the
 * bridge does no runtime schema validation).
 */
export function generateOpenAPI(input: GenerateOpenApiInput = {}): Record<string, unknown> {
  const security = input.apiKeyAuth ? [{ ApiKeyAuth: [] }] : undefined;
  const errorResponse = {
    description: 'Error (consistent shape on every route)',
    content: { 'application/json': { schema: { $ref: '#/components/schemas/Error' } } },
  };
  const dataResponse = (entry: RegistryEntryInfo) => ({
    description: 'OK',
    content: {
      'application/json': {
        schema: {
          type: 'object', required: ['data'],
          properties: { data: entry.outputSchema ?? ANY_OBJECT },
        },
      },
    },
  });
  const paths: Record<string, unknown> = {
    '/healthz': {
      get: {
        operationId: 'healthz', summary: 'Liveness probe', security: [],
        responses: {
          200: {
            description: 'OK',
            content: { 'application/json': { schema: { type: 'object', properties: { ok: { type: 'boolean' } } } } },
          },
        },
      },
    },
  };
  for (const entry of [...(input.live ?? [])].sort((a, b) => a.name.localeCompare(b.name))) {
    paths[`/queries/${entry.name}`] = {
      get: {
        operationId: operationId('query', entry.name),
        summary: entry.description ?? `Run live query "${entry.name}" once`,
        ...(security ? { security } : {}),
        parameters: [{
          name: 'args', in: 'query', required: false,
          description: 'Query args as a JSON string',
          schema: { type: 'string' },
          ...(entry.inputSchema ? { 'x-args-schema': entry.inputSchema } : {}),
        }],
        responses: { 200: dataResponse(entry), default: errorResponse },
      },
    };
  }
  for (const entry of [...(input.actions ?? [])].sort((a, b) => a.name.localeCompare(b.name))) {
    paths[`/actions/${entry.name}`] = {
      post: {
        operationId: operationId('action', entry.name),
        summary: entry.description ?? `Run action "${entry.name}"`,
        ...(security ? { security } : {}),
        parameters: [{
          name: 'Idempotency-Key', in: 'header', required: false,
          description: 'Dedupe key, forwarded to the server action',
          schema: { type: 'string' },
        }],
        requestBody: {
          required: false,
          content: { 'application/json': { schema: entry.inputSchema ?? ANY_OBJECT } },
        },
        responses: { 200: dataResponse(entry), default: errorResponse },
      },
    };
  }
  for (const hook of [...(input.webhooks ?? [])].sort((a, b) => a.name.localeCompare(b.name))) {
    paths[`/webhooks/${hook.name}`] = {
      post: {
        operationId: operationId('webhook', hook.name),
        summary: `Webhook inbox "${hook.name}"${hook.signed ? ' (HMAC-SHA256 signature required)' : ''}`,
        security: [],
        parameters: [
          {
            name: 'Idempotency-Key', in: 'header', required: false,
            description: 'Delivery dedupe key', schema: { type: 'string' },
          },
          ...(hook.signed ? [{
            name: 'x-restless-signature', in: 'header', required: true,
            description: '`sha256=<hex>` HMAC of the raw body, or `t=<unix>,v1=<hex>` over `<t>.<body>`',
            schema: { type: 'string' },
          }] : []),
        ],
        requestBody: {
          required: false,
          content: { 'application/json': { schema: ANY_OBJECT } },
        },
        responses: {
          200: {
            description: 'Accepted (deduped=true when this Idempotency-Key was already processed)',
            content: {
              'application/json': {
                schema: {
                  type: 'object',
                  properties: {
                    ok: { type: 'boolean' }, deduped: { type: 'boolean' }, data: ANY_OBJECT,
                  },
                },
              },
            },
          },
          default: errorResponse,
        },
      },
    };
  }
  return {
    openapi: '3.0.3',
    info: {
      title: input.title ?? 'Restless Bridge',
      version: input.version ?? '0.1.0',
      description: input.description ??
        'REST outward face of a Restless server: live queries and actions over HTTP. ' +
        'Generated from the live/action registry; schemas are present only where handlers declared them.',
    },
    ...(input.servers?.length ? { servers: input.servers } : {}),
    paths,
    components: {
      schemas: {
        Error: {
          type: 'object', required: ['error'],
          properties: {
            error: {
              type: 'object', required: ['code', 'message', 'status'],
              properties: {
                code: { type: 'string', example: 'not_found' },
                message: { type: 'string' },
                status: { type: 'integer', example: 404 },
                requestId: { type: 'string' },
              },
            },
          },
        },
      },
      ...(input.apiKeyAuth
        ? { securitySchemes: { ApiKeyAuth: { type: 'apiKey', in: 'header', name: 'x-api-key' } } }
        : {}),
    },
  };
}

export function createBridge(server: BridgeServer | unknown, options: BridgeOptions = {}): Bridge {
  const srv = adaptServer(server);
  const apiKeys = new Map<string, ApiKeyConfig>();
  for (const [key, cfg] of Object.entries(options.apiKeys ?? {})) {
    apiKeys.set(key, Array.isArray(cfg) ? { scopes: cfg } : cfg);
  }
  const maxBody = options.maxBodyBytes ?? 1024 * 1024;
  const idemLimit = options.idempotencyCacheSize ?? 1000;

  const rl = options.rateLimit === false ? null : (() => {
    const o = options.rateLimit ?? {};
    const capacity = o.capacity ?? o.max ?? 60;
    const refillPerSec = o.refillPerSec ??
      (o.max && o.windowMs ? (o.max / o.windowMs) * 1000 : capacity);
    return { capacity, refillPerSec, buckets: new Map<string, Bucket>() };
  })();

  const webhooks = new Map<string, { handler: WebhookHandler; opts: WebhookOptions }>();
  const localActions = new Map<string, { fn: HandlerFn; meta?: Omit<RegistryEntryInfo, 'name'> }>();
  const idem = new Map<string, Promise<unknown>>();
  const publish = (q?: string) => srv.publish?.(q);

  function checkRateLimit(bucketKey: string): number {
    if (!rl) return 0;
    const now = Date.now();
    let b = rl.buckets.get(bucketKey);
    if (!b) { b = { tokens: rl.capacity, updated: now }; rl.buckets.set(bucketKey, b); }
    b.tokens = Math.min(rl.capacity, b.tokens + ((now - b.updated) / 1000) * rl.refillPerSec);
    b.updated = now;
    if (b.tokens >= 1) { b.tokens -= 1; return 0; }
    return Math.max(1, Math.ceil((1 - b.tokens) / rl.refillPerSec));
  }

  function authenticate(req: IncomingMessage): { apiKey?: string; cfg?: ApiKeyConfig } {
    if (apiKeys.size === 0) return {};
    const presented = req.headers['x-api-key'];
    if (typeof presented !== 'string' || !presented) {
      throw new BridgeError('unauthorized', 'missing x-api-key header', 401);
    }
    const presentedBuf = Buffer.from(presented);
    for (const [key, cfg] of apiKeys) {
      const keyBuf = Buffer.from(key);
      if (keyBuf.length === presentedBuf.length && timingSafeEqual(keyBuf, presentedBuf)) {
        return { apiKey: key, cfg };
      }
    }
    throw new BridgeError('unauthorized', 'invalid x-api-key', 401);
  }

  function requireScope(cfg: ApiKeyConfig | undefined, kind: string, name: string) {
    if (!cfg) return;
    const ok = cfg.scopes.some((s) => s === '*' || s === `${kind}:*` || s === `${kind}:${name}`);
    if (!ok) throw new BridgeError('forbidden', `api key lacks scope ${kind}:${name}`, 403);
  }

  function send(res: ServerResponse, status: number, body: unknown, headers: Record<string, string> = {}) {
    res.writeHead(status, { 'content-type': 'application/json', ...headers });
    res.end(JSON.stringify(body ?? null));
  }

  /**
   * The one REST error shape, on every route and failure mode:
   * `{ error: { code, message, status, requestId } }` (+ x-request-id
   * header). Unknown errors are `internal`/500 with a generic message —
   * handler internals never leak.
   */
  function sendError(res: ServerResponse, err: unknown, req: IncomingMessage) {
    const requestId = String(res.getHeader('x-request-id') ?? '');
    const shape = (code: string, message: string, status: number) =>
      send(res, status, { error: { code, message, status, requestId } });
    if (err instanceof BridgeError) return shape(err.code, err.message, err.status);
    const e = err as { code?: string; status?: number; message?: string };
    if (e && typeof e.code === 'string' && e.code in CODE_STATUS) {
      return shape(e.code, e.message ?? e.code, e.status ?? CODE_STATUS[e.code]);
    }
    options.onError?.(err, req);
    return shape('internal', 'internal error', 500);
  }

  /* CORS: off unless configured. Returns headers to stamp on the
     response (also errors); preflight is answered in handle(). */
  function corsHeaders(req: IncomingMessage): Record<string, string> | null {
    if (!options.cors) return null;
    const cfg: CorsOptions = options.cors === true ? {} : options.cors;
    const origin = req.headers.origin;
    if (typeof origin !== 'string' || !origin) return {};
    const origins = cfg.origins ?? '*';
    const allowed = origins === '*' || origins.includes('*') || origins.includes(origin);
    if (!allowed) return { vary: 'Origin' }; // no ACAO: browser blocks the read
    const headers: Record<string, string> = {
      'access-control-allow-origin':
        cfg.credentials || origins !== '*' ? origin : '*',
      vary: 'Origin',
    };
    if (cfg.credentials) headers['access-control-allow-credentials'] = 'true';
    if (cfg.exposedHeaders?.length) {
      headers['access-control-expose-headers'] = cfg.exposedHeaders.join(', ');
    }
    return headers;
  }

  function openApiSpec(): Record<string, unknown> {
    const merge = (
      discovered: RegistryEntryInfo[],
      explicit: (string | RegistryEntryInfo)[] | undefined,
    ): RegistryEntryInfo[] => {
      const byName = new Map(discovered.map((e) => [e.name, e]));
      for (const e of explicit ?? []) {
        const info = typeof e === 'string' ? { name: e } : e;
        byName.set(info.name, { ...byName.get(info.name), ...info });
      }
      return [...byName.values()];
    };
    let live: RegistryEntryInfo[] = [];
    let actions: RegistryEntryInfo[] = [];
    try {
      const reg = srv.registry?.();
      if (reg) { live = reg.live ?? []; actions = reg.actions ?? []; }
      else {
        live = (srv.liveNames?.() ?? []).map((name) => ({ name }));
        actions = (srv.actionNames?.() ?? []).map((name) => ({ name }));
      }
    } catch { /* introspection is best-effort; explicit lists still document */ }
    actions = merge(actions, [...localActions.entries()].map(([name, l]) => ({ name, ...l.meta })));
    const oa = options.openapi ?? {};
    return generateOpenAPI({
      live: merge(live, oa.queries),
      actions: merge(actions, oa.actions),
      webhooks: [...webhooks.entries()].map(([name, w]) => ({
        name,
        signed: Boolean(w.opts.secret ?? options.webhookSecrets?.[name]),
      })),
      title: oa.title, version: oa.version, description: oa.description,
      servers: oa.servers, apiKeyAuth: apiKeys.size > 0,
    });
  }

  async function readBody(req: IncomingMessage): Promise<Buffer> {
    const chunks: Buffer[] = [];
    let total = 0;
    for await (const chunk of req) {
      total += (chunk as Buffer).length;
      if (total > maxBody) throw new BridgeError('payload_too_large', `body exceeds ${maxBody} bytes`, 413);
      chunks.push(chunk as Buffer);
    }
    return Buffer.concat(chunks);
  }

  async function readJsonBody(req: IncomingMessage): Promise<unknown> {
    const buf = await readBody(req);
    if (buf.length === 0) return {};
    try { return JSON.parse(buf.toString('utf8')); } catch {
      throw new BridgeError('bad_request', 'request body is not valid JSON', 400);
    }
  }

  async function handle(req: IncomingMessage, res: ServerResponse) {
    res.setHeader('x-request-id',
      typeof req.headers['x-request-id'] === 'string' ? req.headers['x-request-id'] : randomUUID());
    const cors = corsHeaders(req);
    if (cors) for (const [k, v] of Object.entries(cors)) res.setHeader(k, v);
    const method = req.method ?? 'GET';

    // CORS preflight: before auth/rate-limit, no body.
    if (cors && method === 'OPTIONS' && req.headers['access-control-request-method']) {
      const cfg: CorsOptions = typeof options.cors === 'object' ? options.cors : {};
      if (res.getHeader('access-control-allow-origin')) {
        res.setHeader('access-control-allow-methods',
          (cfg.methods ?? ['GET', 'POST', 'OPTIONS']).join(', '));
        res.setHeader('access-control-allow-headers',
          cfg.allowedHeaders?.join(', ') ??
          (typeof req.headers['access-control-request-headers'] === 'string'
            ? req.headers['access-control-request-headers']
            : 'content-type, x-api-key, idempotency-key, x-restless-signature'));
        res.setHeader('access-control-max-age', String(cfg.maxAgeSec ?? 600));
      }
      res.writeHead(204);
      res.end();
      return;
    }

    let url: URL;
    let parts: string[];
    try {
      url = new URL(req.url ?? '/', 'http://bridge.local');
      parts = url.pathname.split('/').filter(Boolean).map(decodeURIComponent);
    } catch {
      throw new BridgeError('bad_request', 'malformed request URL', 400);
    }

    if (parts.length === 1 && parts[0] === 'healthz' && method === 'GET') {
      return send(res, 200, { ok: true });
    }

    // Served OpenAPI docs JSON (generated from the registry).
    const oa = options.openapi ?? {};
    const docsPath = (oa.docsPath ?? '/openapi.json').replace(/\/$/, '');
    if (oa.enabled !== false && method === 'GET' &&
        (url.pathname === docsPath || url.pathname === '/docs.json')) {
      const requireAuth = oa.requireAuth ?? apiKeys.size > 0;
      if (requireAuth) authenticate(req); // any valid key; names are not public by default
      return send(res, 200, openApiSpec());
    }
    const [kind, name] = parts;
    if (parts.length !== 2 || !['queries', 'actions', 'webhooks'].includes(kind)) {
      throw new BridgeError('not_found', `no such route: ${method} ${url.pathname}`, 404);
    }
    const expectedMethod = kind === 'queries' ? 'GET' : 'POST';
    if (method !== expectedMethod) {
      res.setHeader('allow', expectedMethod);
      throw new BridgeError('method_not_allowed', `${kind} requires ${expectedMethod}`, 405);
    }

    const isWebhook = kind === 'webhooks';
    const auth = !isWebhook || options.requireWebhookApiKey
      ? authenticate(req)
      : { apiKey: undefined as string | undefined, cfg: undefined as ApiKeyConfig | undefined };
    if (isWebhook && options.requireWebhookApiKey) requireScope(auth.cfg, 'webhook', name);
    if (!isWebhook) requireScope(auth.cfg, kind === 'queries' ? 'query' : 'action', name);

    const wait = checkRateLimit(auth.apiKey ?? req.socket.remoteAddress ?? 'unknown');
    if (wait > 0) {
      res.setHeader('retry-after', String(wait));
      throw new BridgeError('rate_limited', 'rate limit exceeded', 429);
    }

    const ctx: BridgeContext = {
      user: auth.cfg?.user,
      apiKey: auth.apiKey,
      scopes: auth.cfg?.scopes ?? ['*'],
      source: isWebhook ? 'webhook' : 'bridge',
      sessionId: typeof req.headers['x-session-id'] === 'string'
        ? req.headers['x-session-id'] : 'bridge',
      publish,
    };

    if (kind === 'queries') {
      let args: unknown = {};
      const raw = url.searchParams.get('args');
      if (raw !== null) {
        try { args = JSON.parse(raw); } catch {
          throw new BridgeError('bad_request', '?args= must be valid JSON', 400);
        }
      } else if ([...url.searchParams.keys()].length > 0) {
        args = Object.fromEntries(url.searchParams.entries());
      }
      const data = await srv.query(name, args, ctx);
      return send(res, 200, { data: data ?? null });
    }

    if (kind === 'actions') {
      const args = await readJsonBody(req);
      const local = localActions.get(name);
      const idemHeader = req.headers['idempotency-key'];
      const data = local
        ? await local.fn(args, ctx)
        : await srv.act(name, args, ctx,
            typeof idemHeader === 'string' && idemHeader ? idemHeader : undefined);
      return send(res, 200, { data: data ?? null });
    }

    const entry = webhooks.get(name);
    if (!entry) throw new BridgeError('not_found', `no webhook handler: ${name}`, 404);
    const handler = entry.handler;
    const buf = await readBody(req);
    const secret = entry.opts.secret ?? options.webhookSecrets?.[name];
    if (secret) {
      const headerName = (entry.opts.signatureHeader ??
        options.webhookSignatureHeader ?? 'x-restless-signature').toLowerCase();
      const presented = req.headers[headerName];
      const ok = verifyWebhookSignature(secret, buf,
        typeof presented === 'string' ? presented : undefined,
        { toleranceSec: entry.opts.toleranceSec });
      if (!ok) {
        throw new BridgeError('unauthorized', 'missing or invalid webhook signature', 401);
      }
    }
    let payload: unknown = {};
    if (buf.length > 0) {
      try { payload = JSON.parse(buf.toString('utf8')); }
      catch { payload = { raw: buf.toString('utf8') }; }
    }
    const idemKey = req.headers['idempotency-key'];
    const run = () => handler(payload, {
      ...ctx,
      idempotencyKey: typeof idemKey === 'string' ? idemKey : undefined,
      headers: req.headers,
    });

    if (typeof idemKey !== 'string' || !idemKey) {
      const data = await run();
      return send(res, 200, { ok: true, deduped: false, data: data ?? null });
    }
    const cacheKey = `${name}\n${idemKey}`;
    const existing = idem.get(cacheKey);
    if (existing) {
      const data = await existing;
      return send(res, 200, { ok: true, deduped: true, data: data ?? null },
        { 'x-idempotent-replay': 'true' });
    }
    const promise = Promise.resolve().then(run);
    idem.set(cacheKey, promise);
    if (idem.size > idemLimit) {
      const oldest = idem.keys().next().value;
      if (oldest !== undefined) idem.delete(oldest);
    }
    try {
      const data = await promise;
      return send(res, 200, { ok: true, deduped: false, data: data ?? null });
    } catch (err) {
      idem.delete(cacheKey); // failed deliveries may be retried
      throw err;
    }
  }

  const bridge: Bridge = {
    handler() {
      return (req, res) => {
        handle(req, res).catch((err) => {
          if (!res.headersSent) sendError(res, err, req);
          else res.end();
        });
      };
    },
    onWebhook(name, handler, opts = {}) { webhooks.set(name, { handler, opts }); return bridge; },
    registerAction(name, fn, meta) { localActions.set(name, { fn, meta }); return bridge; },
    openApiSpec,
    listen(port = 0) {
      const server = createServer(bridge.handler());
      return new Promise((resolve, reject) => {
        server.once('error', reject);
        server.listen(port, () => {
          const addr = server.address();
          resolve({
            port: typeof addr === 'object' && addr ? addr.port : port,
            server,
            close: () => new Promise<void>((r) => server.close(() => r())),
          });
        });
      });
    },
  };
  return bridge;
}

/* ------------------------------------------------------------------ */
/* OpenAPI import: paths -> action stubs calling the upstream via fetch */
/* ------------------------------------------------------------------ */

export interface OpenAPISpec {
  servers?: { url: string }[];
  paths?: Record<string, Record<string, { operationId?: string }>>;
}

export interface OpenAPIOperationMapping {
  operationId?: string;
  method?: string;
  path?: string;
  pathParams?: string[];
  queryParams?: string[];
}

export interface OpenAPIMapping {
  baseUrl?: string;
  headers?: Record<string, string> | ((ctx: BridgeContext) => Record<string, string>);
  fetch?: typeof fetch;
  /** Explicit action-name -> operation mapping. Omitted: every operationId becomes an action. */
  operations?: Record<string, OpenAPIOperationMapping>;
}

export interface ImportedOpenAPI {
  actions: Record<string, HandlerFn>;
  register(target: { registerAction(name: string, fn: HandlerFn): unknown } |
    { action(name: string, fn: HandlerFn): unknown }): void;
}

/**
 * Minimal, honest OpenAPI import: each mapped operation becomes an action
 * stub `(args, ctx) => Promise<upstream JSON>`. Path params come from args
 * by name; for GET/DELETE remaining args become the query string; otherwise
 * remaining args (minus queryParams) become the JSON body. No schema
 * validation, no auth flows beyond static/function headers, no pagination
 * handling — that is the documented scope.
 */
export function importOpenAPI(spec: OpenAPISpec, mapping: OpenAPIMapping = {}): ImportedOpenAPI {
  const baseUrl = (mapping.baseUrl ?? spec.servers?.[0]?.url ?? '').replace(/\/$/, '');
  if (!baseUrl) throw new TypeError('importOpenAPI: mapping.baseUrl or spec.servers[0].url is required');
  const doFetch = mapping.fetch ?? fetch;

  const byId = new Map<string, { method: string; path: string }>();
  const all: { operationId?: string; method: string; path: string }[] = [];
  for (const [path, item] of Object.entries(spec.paths ?? {})) {
    for (const [method, op] of Object.entries(item ?? {})) {
      if (!['get', 'post', 'put', 'patch', 'delete'].includes(method.toLowerCase())) continue;
      const entry = { operationId: op?.operationId, method: method.toUpperCase(), path };
      all.push(entry);
      if (op?.operationId) byId.set(op.operationId, entry);
    }
  }

  const ops: Record<string, OpenAPIOperationMapping> = mapping.operations ??
    Object.fromEntries(all.filter((o) => o.operationId)
      .map((o) => [o.operationId!, { operationId: o.operationId }]));

  const actions: Record<string, HandlerFn> = {};
  for (const [actionName, m] of Object.entries(ops)) {
    const located = m.method && m.path
      ? { method: m.method.toUpperCase(), path: m.path }
      : byId.get(m.operationId ?? actionName);
    if (!located) {
      throw new TypeError(`importOpenAPI: operation not found for action "${actionName}" ` +
        `(operationId=${m.operationId ?? actionName})`);
    }
    const { method, path } = located;
    const templateParams = [...path.matchAll(/\{([^}]+)\}/g)].map((x) => x[1]);
    const pathParams = m.pathParams ?? templateParams;
    const queryParams = m.queryParams ?? [];

    actions[actionName] = async (rawArgs, ctx) => {
      const args = (rawArgs && typeof rawArgs === 'object'
        ? { ...(rawArgs as object) } : {}) as Record<string, unknown>;
      let resolvedPath = path;
      for (const p of templateParams) {
        if (args[p] === undefined) throw new BridgeError('bad_request', `missing path param: ${p}`, 400);
        resolvedPath = resolvedPath.replace(`{${p}}`, encodeURIComponent(String(args[p])));
      }
      const consumed = new Set([...pathParams, ...templateParams]);
      const query = new URLSearchParams();
      for (const q of queryParams) {
        if (args[q] !== undefined) query.set(q, String(args[q]));
        consumed.add(q);
      }
      const rest = Object.fromEntries(Object.entries(args).filter(([k]) => !consumed.has(k)));
      let body: string | undefined;
      if (method === 'GET' || method === 'DELETE') {
        for (const [k, v] of Object.entries(rest)) {
          if (v !== undefined) query.set(k, typeof v === 'string' ? v : JSON.stringify(v));
        }
      } else if (Object.keys(rest).length > 0) {
        body = JSON.stringify(rest);
      }
      const qs = query.toString();
      const headers: Record<string, string> = {
        ...(typeof mapping.headers === 'function' ? mapping.headers(ctx) : mapping.headers ?? {}),
      };
      if (body) headers['content-type'] = headers['content-type'] ?? 'application/json';
      const res = await doFetch(`${baseUrl}${resolvedPath}${qs ? `?${qs}` : ''}`, { method, headers, body });
      const text = await res.text();
      let data: unknown = null;
      if (text) { try { data = JSON.parse(text); } catch { data = text; } }
      if (!res.ok) {
        throw new BridgeError(
          res.status === 404 ? 'not_found' : res.status === 401 ? 'unauthorized' :
          res.status === 403 ? 'forbidden' : res.status === 409 ? 'conflict' : 'internal',
          `upstream ${method} ${resolvedPath} -> ${res.status}: ${text.slice(0, 200)}`,
          res.status,
        );
      }
      return data;
    };
  }

  return {
    actions,
    register(target) {
      for (const [name, fn] of Object.entries(actions)) {
        if ('registerAction' in target && typeof target.registerAction === 'function') {
          target.registerAction(name, fn);
        } else if ('action' in target && typeof target.action === 'function') {
          target.action(name, fn);
        } else {
          throw new TypeError('importOpenAPI.register: target needs registerAction() or action()');
        }
      }
    },
  };
}
