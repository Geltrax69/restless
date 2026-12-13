# @restless/bridge

REST outward face for a Restless server: expose live queries and actions over
plain HTTP, receive webhooks, and import an existing OpenAPI service as actions.

## Server interface (adapter)

The bridge has **no runtime dependencies** and does not import
`@restless/server`. It codes against a small structural interface:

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
import { createBridge, importOpenAPI } from '@restless/bridge';

const bridge = createBridge(server, {
  apiKeys: {
    'read-only-key': { scopes: ['query:tasks'] },
    'full-key': { scopes: ['*'], user: { id: 'svc' } },
  },
  rateLimit: { capacity: 60, refillPerSec: 10 }, // token bucket per API key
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
| `POST /webhooks/:name` | open by default (`requireWebhookApiKey: true` to gate) | `Idempotency-Key` header dedupes deliveries (bounded FIFO cache, in-flight too); duplicates return the original result with `x-idempotent-replay: true`. Failed handlers evict the key so retries reprocess. Returns `{ ok, deduped, data }`. |
| `GET /healthz` | open | `{ ok: true }` |

Errors are `{ error: { code, message } }` with protocol codes mapped to HTTP
statuses (`unauthorized` 401, `forbidden` 403, `not_found` 404,
`bad_request` 400, `conflict` 409, `rate_limited` 429 + `Retry-After`,
`payload_too_large` 413, `internal` 500 with a generic message).
With no `apiKeys` configured the bridge is open — local development only.

## OpenAPI import — honest scope

`importOpenAPI(spec, mapping)` turns mapped operations into action stubs that
call the upstream via `fetch`: path params from args by name, remaining args
become the query string (GET/DELETE) or JSON body (otherwise, minus
`queryParams`). Omitting `mapping.operations` derives one action per
`operationId`. Upstream non-2xx propagates its status. **Not** included: schema
validation, auth flows beyond static/function headers, pagination, retries.
