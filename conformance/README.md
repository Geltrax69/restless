# Restless protocol conformance vectors

Language-neutral test vectors for the wire protocol in
[`SPEC.md`](../SPEC.md), plus a runner that replays them over **raw
WebSocket frames**. The Restless client library is never involved: the
runner speaks JSON frames with the `ws` library directly, so a pass
means the *wire* behaves as specified, not that our client agrees with
our server. Any other implementation of `SPEC.md` (another language, a
rewrite) can be checked the same way.

## Running

```sh
npm ci            # once, at the repo root
npm run conformance
```

The runner starts a fresh reference server (the fixture below) per
vector on an ephemeral port. If `packages/server/dist` is missing it
builds `@geltraxgt/restless-server` first; if `node_modules` is
missing it stops and tells you to run `npm ci`. Exit code is non-zero
if any vector fails, with the mismatching frame printed.

Options:

```sh
node conformance/run.mjs --only resume-replay     # one vector
node conformance/run.mjs --url ws://127.0.0.1:8080/restless
node conformance/run.mjs --vectors path/to/other-vectors.json
node conformance/run.mjs --timeout 5000           # per-expect timeout, ms
```

`--url` runs the vectors against an external server instead of the
reference fixture. That server must provide the fixture surface below,
and vectors assume **fresh fixture state** (counter at 0) — reset it
between vectors or stateful vectors will fail on leftover state.

## The fixture

Vectors are written against this exact application surface. The runner
implements it with `@geltraxgt/restless-server`; another implementation
must provide the same thing for the vectors to apply.

- **Auth:** token `good-token` → user `{ id: "u1", role: "user" }`;
  token `admin-token` → `{ id: "root", role: "admin" }`; anything else
  (including no token) is rejected with `unauthorized` + close 4401.
- **Live queries:**
  - `counter` → `{ count, items }`, initially `{ count: 0, items: [] }`
  - `whoami` → `{ user: <authenticated user id> }`
  - `secret` → `{ value: 42 }`, `authorize`: admin role only
- **Actions:**
  - `increment` with args `{ by? }` (default 1): `count += by`,
    appends `"item-<count>"` to `items`, returns `{ count }`
  - `fail`: always fails with error code `conflict`

## Vector format

Vectors live in [`vectors/protocol-v1.json`](vectors/protocol-v1.json)
(schema: [`schema.json`](schema.json)). A vector is an ordered script
of steps over named raw connections:

```jsonc
{
  "id": "ping-pong",
  "title": "Ping is answered with pong echoing t exactly",
  "spec": "SPEC.md: ping/pong",
  "steps": [
    { "connect": "c1" },
    { "send": { "conn": "c1", "frame": { "type": "hello", "protocol": 1, "token": "good-token" } } },
    { "expect": { "conn": "c1", "frame": { "type": "welcome" } } },
    { "send": { "conn": "c1", "frame": { "type": "ping", "t": 1734000000000 } } },
    { "expect": { "conn": "c1", "frame": { "type": "pong", "t": 1734000000000 } } }
  ]
}
```

| Step | Meaning |
|---|---|
| `connect` | Open a raw WebSocket under this name (replacing any previous connection with that name). |
| `disconnect` | Close that connection and wait for the close to complete. |
| `send` | Send `frame` as one JSON text message. Whole-string `"$name"` values are replaced by captured variables (`"$$"` escapes a literal `$`). |
| `expect` | Consume the next frame on the connection and match it (see matchers). |
| `expectSet` | Consume N frames and match them against N matchers **in any order** — for places where `SPEC.md` leaves ordering open (ack vs. the diffs it caused; welcome vs. resume replay). |
| `expectNone` | Assert no frame arrives on the connection within `ms`. |
| `expectClose` | Wait for the server to close the connection; optionally assert the close `code`. |
| `assertPatch` | Apply the captured `patch` to the captured `from` document (patch semantics from `SPEC.md`, implemented in the runner) and assert the result deep-equals `to`. |
| `sleepMs` | Wait. |

### Matchers

Dynamic fields (session ids, sequence numbers) are matched with
matcher nodes instead of literals. A plain value must deep-equal; a
plain object matches as a **subset** (extra fields in the actual frame
are allowed, so additive protocol fields don't break vectors); a plain
array matches element-for-element at the same length. An object with
any `$`-prefixed key is a matcher node:

| Matcher | Matches |
|---|---|
| `{ "$any": true }` | anything (field must exist) |
| `{ "$absent": true }` | the field must not be present |
| `{ "$type": "string" }` | JSON type: `string` / `number` / `boolean` / `object` / `array` / `null` |
| `{ "$nonEmpty": true }` | non-empty string or array |
| `{ "$length": 2 }` | array of exactly this length |
| `{ "$contains": <matcher> }` | array with at least one element matching |
| `{ "$oneOf": [<matcher>, …] }` | any of the alternatives |
| `{ "$not": <value> }` | anything except this value |
| `{ "$gt": n }` / `$gte` / `$lt` / `$lte` | numeric comparison |
| `{ "$capture": "name", … }` | captures the actual value as `$name` for later steps; combines with other matcher keys |
| `{ "$ref": "name" }` | deep-equals the captured `$name` |
| `{ "$gtRef": "name" }` / `$gteRef` / `$ltRef` / `$lteRef` | numeric comparison against captured `$name` |

Captures are collected before references are checked within a single
frame, so one frame can both capture and reference (e.g.
`welcome.seq` must be `>=` the `seq` captured inside
`welcome.snapshots[0]`).

## Coverage

20 vectors: plain and capability-negotiated handshake, auth ok / bad
token / missing token, version mismatch, frame-before-hello,
subscribe → snapshot, unknown query, forbidden query, piggybacked
hello snapshot, diff apply (mutation from a second connection),
action → ack, action → error, unknown action, duplicate idempotent
action (same result, handler runs once), ping/pong, resume replay
(disconnect → mutate → reconnect with `sessionId` + `lastSeq`),
resume with an unknown session, and unsubscribe stopping diffs.

Not covered yet: batch/compressed frames, bulk-snapshot substitution,
edge boot (`bootSeq`), HTTP bootstrap, backpressure coalescing, and
the companion packages (edge/blob/bridge) — those need either
negotiated-capability vectors with larger payloads or HTTP steps in
the format.

One ordering note: `SPEC.md` describes resume as "replays the missed
frames, then answers `welcome`", while the reference server sends
`welcome` first and the replay after it. The resume vector therefore
uses `expectSet` and accepts either order; whichever order is
intended, the spec text and the implementation should be reconciled.
