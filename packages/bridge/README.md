# @geltraxgt/restless-bridge

REST outward face for a Restless server: expose live queries and actions over
plain HTTP, receive webhooks, and import an existing OpenAPI service as actions.

## Server interface (adapter)

The bridge has **no runtime dependencies** and does not import
`@geltraxgt/restless-server`. It codes against a small structural interface:

```ts
interface BridgeServer {
  query(name: string, args: unknown, ctx: BridgeContext): unknown | Promise<unknown>;
  act(name: string, args: unknown, ctx: BridgeContext): unknown | Promise<unknown>;
  publish?(query?: string): void | Promise<void>;
}
```

`createBridge(server, options)` runs `adaptServer(server)` internally, which
also accepts handler registries (`liveQueries`/`queries`/`liveHandlers` and
`actions`/`actionHandlers` Maps or records of `fn(args, ctx)` or
`{ fn|handler, authorize? }`). A server exposing only the contract registrars
`.live(name, fn)` / `.action(name, fn)` cannot be queried from outside, so
`adaptServer` throws a `TypeError` saying exactly that — integration with the
core server needs it to expose `query`/`act` or its registries (one-line wiring
either way). Tests use a fake implementing `BridgeServer`.

## Usage

```ts
import { createServer } from 'node:http';
import { createBridge, importOpenAPI } from '@geltraxgt/restless-bridge';

const bridge = createBridge(server, {
  apiKeys: {
    'read-only-key': { scopes: ['query:tasks'] },
    'full-key': { scopes: ['*'], user: { id: 'svc' } },
  },
  rateLimit: { capacity: 60, refillPerSec: 10 }, // token bucket per API key
  cors: { origins: ['https://app.example'] },     // off by default; true = any origin
  openapi: { title: 'Tasks API', version: '1.0.0' },
});

bridge.onWebhook('stripe', async (payload, ctx) => {
  // mutate state, then push diffs to live clients:
  await ctx.publish('tasks');
  return { received: true };
});

importOpenAPI(spec, {
  baseUrl: 'https://api.example.com',
  operations: { getUser: { operationId: 'getUser' } },
}).register(bridge);

createServer(bridge.handler()).listen(8080);
// or: await bridge.listen(8080)
```

## Routes

| Route | Auth | Notes |
|---|---|---|
| `GET /queries/:name?args=<json>` | `x-api-key`, scope `query:<name>`/`query:*`/`*` | Without `?args=`, other query params become string args. Returns `{ data }`. |
| `POST /actions/:name` | `x-api-key`, scope `action:<name>`/`action:*`/`*` | JSON body is the args. Returns `{ data }`. Locally registered actions (OpenAPI stubs) take precedence. |
| `POST /webhooks/:name` | open by default (`requireWebhookApiKey: true` to gate; HMAC secret per webhook) | `Idempotency-Key` header dedupes deliveries (bounded FIFO cache, in-flight too); duplicates return the original result with `x-idempotent-replay: true`. Failed handlers evict the key so retries reprocess. Returns `{ ok, deduped, data }`. |
| `GET /openapi.json` (alias `/docs.json`) | valid `x-api-key` when keys configured (`openapi.requireAuth` to override) | OpenAPI 3.0 spec generated from the live/action registry. `openapi: { enabled: false }` unserves it; `bridge.openApiSpec()` always works. |
| `GET /healthz` | open | `{ ok: true }` |

Errors are one shape on every route:
`{ error: { code, message, status, requestId } }` (+ `x-request-id`
header), protocol codes mapped to HTTP statuses (`unauthorized` 401,
`forbidden` 403, `not_found` 404, `bad_request` 400,
`method_not_allowed` 405, `conflict` 409, `rate_limited` 429 +
`Retry-After`, `payload_too_large` 413, `internal` 500 with a generic
message — handler internals never leak).
With no `apiKeys` configured the bridge is open — local development only.

## OpenAPI generation, CORS, webhook signatures

- **OpenAPI 3 out**: generated from the server registry
  (`server.registry()` / `liveNames()`+`actionNames()` / handler
  registries), local `registerAction` stubs, and webhooks; merge or
  document an opaque server via `openapi: { queries, actions }`.
  Handler `description`/`inputSchema`/`outputSchema` (server
  `live`/`action` opts, registry entries, `registerAction` meta) become
  summaries/schemas; undeclared args/data are honestly
  `{type: object, additionalProperties: true}` — no runtime validation.
  `generateOpenAPI(input)` is exported as a pure function.
- **CORS**: off by default. `cors: true` allows any origin (`*`);
  `cors: { origins: [...], credentials, methods, allowedHeaders,
  exposedHeaders, maxAgeSec }` restricts. Preflight is answered before
  auth/rate-limiting; disallowed origins get no
  `Access-Control-Allow-Origin`; credentials mode echoes the origin.
- **Webhook HMAC**: `onWebhook(name, fn, { secret })` or
  `webhookSecrets: { name: secret }` requires header
  `x-restless-signature` (configurable) to be `sha256=<hex>` HMAC-SHA256
  of the raw body, or timestamped `t=<unix>,v1=<hex>` over
  `<t>.<body>` (5-minute window, `toleranceSec`). Verified
  constant-time before parsing/dedupe; failures are 401.
  `signWebhookPayload` / `verifyWebhookSignature` are exported for
  senders and tests.
- Action `Idempotency-Key` is forwarded to `server.act(..., key)`;
  `x-session-id` becomes `ctx.sessionId` (default `'bridge'`).

## OpenAPI import — honest scope

`importOpenAPI(spec, mapping)` turns mapped operations into action stubs that
call the upstream via `fetch`: path params from args by name, remaining args
become the query string (GET/DELETE) or JSON body (otherwise, minus
`queryParams`). Omitting `mapping.operations` derives one action per
`operationId`. Upstream non-2xx propagates its status. **Not** included: schema
validation, auth flows beyond static/function headers, pagination, retries.
