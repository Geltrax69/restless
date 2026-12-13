# Restless Mandala — the 9×9 goal chart

Inspired by Shohei Ohtani's famous goal chart (the Mandala / Harada
method): one goal in the centre, eight pillars around it that the goal
depends on, and eight concrete actions around each pillar. 81 cells.
Nothing vague survives being written into a cell.

This is how Restless is being built, what supports it, and — honestly —
what is done, what is in progress, and what is still roadmap.

**Status key:** ✅ done · 🔧 in progress · 🗺 roadmap

## The centre

| | | |
|---|---|---|
| **Core** 🔧 | **Client** ✅ | **Server** 🔧 |
| **Edge** 🔧 | **🎯 Restless replaces REST + cache + polling** | **Blob** ✅ |
| **Bridge** 🔧 | **Trust** 🔧 | **Adoption** 🔧 |

The goal is not "a nicer WebSocket library". The goal is deleting three
things from every app we build: REST endpoints for our own frontend,
the client cache and its invalidation bugs, and polling. The eight
pillars are what that goal stands on. If a pillar is weak, the centre
falls — so each pillar gets its own 3×3 below.

## 1. Core — the protocol itself 🔧

| | | |
|---|---|---|
| ✅ JSON frames over WebSocket, debuggable | ✅ Snapshot then diffs, sequence numbers | ✅ Own diff/applyPatch, pure + tested |
| ✅ Typed errors, frame validators | **CORE** | ✅ Idempotency keys on every action |
| 🔧 Cold start: piggyback auth+subscribe in hello | 🔧 Bulk rewrites: coalescing + compressed snapshot | 🗺 Binary frame option + compression negotiation |

Why it matters: the wire format is the contract everything else signs.
JSON first because debuggability beats bytes until a benchmark proves
otherwise; the bulk and cold-start fixes are in the current fix
programme, measured before/after.

## 2. Client — frontend deletes code ✅

| | | |
|---|---|---|
| ✅ `live()` local replica, always current | ✅ React `useLive` hook | ✅ Offline outbox, survives reload |
| ✅ Reconnect + resume replay | **CLIENT** | ✅ Optimistic updates with rollback |
| 🗺 Presence/awareness primitives | 🗺 Framework adapters beyond React | 🔧 Boot from Edge snapshot + diff catchup |

Why it matters: adoption is won in the frontend. The pitch is deleted
code — no fetch, no cache, no invalidation, no polling timers.

## 3. Server — truth lives here 🔧

| | | |
|---|---|---|
| ✅ `live()` / `action()` registry | ✅ Auth hook + per-handler authorize | ✅ Backpressure diff coalescing |
| ✅ Resume ring buffer | **SERVER** | ✅ Express/Fastify adapters |
| 🔧 Multi-node: pub/sub fan-out across instances | 🔧 Externalised session/idempotency store | 🗺 Per-subscription recompute scheduling |

Why it matters: single-process is the honest v1 limit. Multi-node is
the difference between "demo" and "deploy it behind a load balancer",
so it is in the fix programme, not wished away.

## 4. Edge — public content, CDN-fast 🔧

| | | |
|---|---|---|
| ✅ Signed content-addressed snapshot chunks | ✅ ETag / 304 | ✅ Cache-Control + stale-while-revalidate |
| ✅ HMAC tamper verification | **EDGE** | 🔧 Auto-publish public queries on change |
| 🔧 Snapshot URL advertised in hello | 🗺 Edge relay node, self-hostable | 🗺 Diff-chunk streaming from edge |

Why it matters: sockets cannot be CDN-cached, so public queries
compile to Git-style content-addressed chunks instead of pretending.
This is the supporting invention for the place REST was right.

## 5. Blob — files without the pain ✅

| | | |
|---|---|---|
| ✅ Chunked resumable uploads | ✅ sha256 content addressing | ✅ Dedupe by hash |
| ✅ Resume after disconnect + restart | **BLOB** | ✅ Range downloads |
| ✅ `blob:sha256:…` refs inside state | 🗺 Garbage collection of unreferenced blobs | 🗺 Auth on blob handler + S3 adapter |

Why it matters: large binaries never belong in diffs. State holds a
reference; bytes move once, resumably, and identical files cost once.

## 6. Bridge — REST at the border 🔧

| | | |
|---|---|---|
| ✅ REST outward: queries + actions over HTTP | ✅ API keys + scopes + rate limit | ✅ Idempotent webhook inbox → diffs |
| ✅ OpenAPI import (minimal) | **BRIDGE** | 🔧 OpenAPI generation from registry |
| 🔧 CORS support | 🔧 Webhook HMAC signature verification | 🗺 More importers (GraphQL, gRPC) |

Why it matters: third parties speak REST; that is not changing.
Restless inside, REST at the border — partners and scripts keep HTTP,
our frontend never touches it.

## 7. Trust — tested, measured, honest 🔧

| | | |
|---|---|---|
| ✅ 69 tests: unit + integration + conformance | ✅ Chaos tests: disconnect, duplicate, resume | ✅ Benchmark vs REST polling + full-payload |
| ✅ Low-internet benchmark (2G/3G shaped) | **TRUST** | ✅ Losses published in README |
| 🔧 Debugging: curl-like CLI + frame-log replay | 🔧 Fix programme: before/after benchmarks | 🗺 Hosted frame-log inspector |

Why it matters: a protocol nobody can debug or verify is a liability.
Every claim in the README has a number behind it, including the ones
where Restless loses.

## 8. Adoption — usable by strangers 🔧

| | | |
|---|---|---|
| ✅ Five-minute quickstart + live demo | ✅ Migrate-from-REST guide | ✅ MIT, fully open source, self-hostable |
| ✅ CLI: init / dev / doctor / inspect / replay | **ADOPTION** | 🔧 Use it in a real app of ours |
| 🗺 npm publish + versioning discipline | 🗺 Examples: chat, dashboard, collab | 🗺 Second implementation (Python server) |

Why it matters: Torvalds built Git because Linux needed it. Restless
earns its supporting tools the same way — by being used, then fixing
what use reveals.

## Status, honestly

- **Done:** core protocol, client, server, blob, bridge basics, CLI,
  demo, benchmarks (loopback + low-internet), conformance/chaos tests.
- **In progress (fix programme):** cold-start handshake, bulk-rewrite
  bytes, debugging CLI/inspector, Edge auto-publish + boot-from-edge,
  multi-node pub/sub + externalised stores, Bridge OpenAPI/CORS/
  webhook signatures. Each fix lands as an issue → PR → green CI →
  before/after benchmark.
- **Roadmap:** binary frames, presence, blob GC/auth, npm publish,
  real-app adoption, second implementation.

## How this chart is used

When a weakness is found, it goes into a cell, becomes an issue, gets
a fix, a test, and a benchmark — then the cell flips to ✅. When a new
supporting piece is needed (the Git-for-Linux move), it becomes a
pillar action first, not a surprise. Update this file in the same PR
that changes a cell's status.
