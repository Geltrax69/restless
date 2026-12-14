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
| **Core** ✅ | **Client** ✅ | **Server** ✅ |
| **Edge** ✅ | **🎯 Restless replaces REST + cache + polling** | **Blob** ✅ |
| **Bridge** ✅ | **Trust** ✅ | **Adoption** 🔧 |

The goal is not "a nicer WebSocket library". The goal is deleting three
things from every app we build: REST endpoints for our own frontend,
the client cache and its invalidation bugs, and polling. The eight
pillars are what that goal stands on. If a pillar is weak, the centre
falls — so each pillar gets its own 3×3 below.

## 1. Core — the protocol itself ✅

| | | |
|---|---|---|
| ✅ JSON frames over WebSocket, debuggable | ✅ Snapshot then diffs, sequence numbers | ✅ Own diff/applyPatch, pure + tested |
| ✅ Typed errors, frame validators | **CORE** | ✅ Idempotency keys on every action |
| ✅ Cold start: piggyback hello + HTTP bootstrap — first-visible 632 ms on 2G (was 2,977; polling 2,299), 206 ms 3G, 103 ms slow-4G | ✅ Bulk rewrites: coalescing + compression + snapshot substitution — 10,874 → 990 B/mutation/reader (polling 1,300); 50-action burst = 2 emits | 🗺 Binary frame option + compression negotiation |

Why it matters: the wire format is the contract everything else signs.
JSON first because debuggability beats bytes until a benchmark proves
otherwise; the bulk and cold-start fixes landed in the fix programme
(issues #15–#20), measured before/after in
[bench/fixes-results.json](../bench/fixes-results.json). Honest
remnant: piggyback alone still loses slow-4G cold start to one
polling GET — the parallel HTTP bootstrap is what wins every profile,
at ~1.8× piggyback's wire bytes.

## 2. Client — frontend deletes code ✅

| | | |
|---|---|---|
| ✅ `live()` local replica, always current | ✅ React `useLive` hook | ✅ Offline outbox, survives reload |
| ✅ Reconnect + resume replay | **CLIENT** | ✅ Optimistic updates with rollback |
| 🗺 Presence/awareness primitives | 🗺 Framework adapters beyond React | ✅ Boot from Edge snapshot + diff catchup by publisher seq (`bootSeq` in welcome frame) |

Why it matters: adoption is won in the frontend. The pitch is deleted
code — no fetch, no cache, no invalidation, no polling timers.

## 3. Server — truth lives here ✅

| | | |
|---|---|---|
| ✅ `live()` / `action()` registry | ✅ Auth hook + per-handler authorize | ✅ Backpressure diff coalescing |
| ✅ Resume ring buffer | **SERVER** | ✅ Express/Fastify adapters |
| ✅ Multi-node: pub/sub fan-out — action→visible on other node 7 ms median/p95 (shared in-memory stores) | ✅ Externalised session/idempotency/pubsub stores + Redis adapter — **live Redis UNVERIFIED** (adapter mock-tested only) | 🗺 Per-subscription recompute scheduling |

Why it matters: multi-node was the difference between "demo" and
"deploy it behind a load balancer". Pluggable stores now fan publish
notices across nodes, dedupe idempotency keys across nodes (handler
ran once for the same key on both nodes) and resume sessions across
nodes. Live Redis remains UNVERIFIED until run against a real server;
edge publisher seq and server `rev` are still per-node clocks.

## 4. Edge — public content, CDN-fast ✅

| | | |
|---|---|---|
| ✅ Signed content-addressed snapshot chunks | ✅ ETag / 304 + br/gzip negotiation — 100-task snapshot 964 B br, revalidate 304 / 0 B ([bench/cdn-results.json](../bench/cdn-results.json)) | ✅ Cache-Control + stale-while-revalidate |
| ✅ HMAC tamper verification | **EDGE** | ✅ Auto-publish public queries on every change |
| ✅ Snapshot URL advertised in hello; boot + diff catchup — 12,326 B snapshot ~1 ms loopback origin, ETag revalidation 304 / 0 B | 🗺 Edge relay node, self-hostable | 🗺 Diff-chunk streaming from edge |

Why it matters: sockets cannot be CDN-cached, so public queries
compile to Git-style content-addressed chunks instead of pretending.
This is the supporting invention for the place REST was right.
Honest remnant: cold-cache edge boot on 2G (2,386 ms, measured before
edge br/gzip negotiation landed) still loses to
piggyback+compression — it wins when the snapshot is CDN/browser
cached or rendered before the socket opens; the compressed cold-cache
2G figure has not been re-measured, so no new number is claimed.
Multi-node edge publishing is last-writer-wins, uncoordinated.

## 5. Blob — files without the pain ✅

| | | |
|---|---|---|
| ✅ Chunked resumable uploads | ✅ sha256 content addressing | ✅ Dedupe by hash |
| ✅ Resume after disconnect + restart | **BLOB** | ✅ Range downloads |
| ✅ `blob:sha256:…` refs inside state | 🗺 Garbage collection of unreferenced blobs | 🗺 Auth on blob handler + S3 adapter |

Why it matters: large binaries never belong in diffs. State holds a
reference; bytes move once, resumably, and identical files cost once.

## 6. Bridge — REST at the border ✅

| | | |
|---|---|---|
| ✅ REST outward: queries + actions over HTTP | ✅ API keys + scopes + rate limit | ✅ Idempotent webhook inbox → diffs |
| ✅ OpenAPI import (minimal) | **BRIDGE** | ✅ OpenAPI generation from registry — 5 paths in 12 ms |
| ✅ CORS support | ✅ Webhook HMAC signature verification | 🗺 More importers (GraphQL, gRPC) |

Why it matters: third parties speak REST; that is not changing.
Restless inside, REST at the border — partners and scripts keep HTTP,
our frontend never touches it. Bridge HTTP query/action measured
~1 ms median loopback.

## 7. Trust — tested, measured, honest ✅

| | | |
|---|---|---|
| ✅ 131 tests: unit + integration + conformance | ✅ Chaos tests: disconnect, duplicate, resume | ✅ Benchmark vs REST polling + full-payload |
| ✅ Low-internet benchmark (2G/3G shaped) | **TRUST** | ✅ Losses published in README |
| ✅ Debugging: `restless query/action/tail` curl-like CLI (127–138 ms incl. Node spawn; tail first frame 123 ms) + dev debug endpoint, frame log with tokens redacted | ✅ Fix programme done: issues #15–#20 closed, before/after benchmarks published | 🗺 Hosted frame-log inspector |

Why it matters: a protocol nobody can debug or verify is a liability.
Every claim in the README has a number behind it, including the ones
where Restless loses.

## 8. Adoption — usable by strangers 🔧

| | | |
|---|---|---|
| ✅ Five-minute quickstart + live demo | ✅ Migrate-from-REST guide | ✅ MIT, fully open source, self-hostable |
| ✅ CLI: init / dev / doctor / inspect / replay | **ADOPTION** | ✅ Use it in a real app of ours: [PulseBoard](https://github.com/GeltraxGT/pulseboard) — live board, persistence, CDN public snapshot, E2E notes |
| 🔧 npm publish-ready: `@geltraxgt/restless-*`, tag release workflow, pack check, [RELEASING.md](../RELEASING.md) — first publish is the owner's step ([#29](https://github.com/GeltraxGT/restless/issues/29): npm org + `NPM_TOKEN` + tag), not done yet | 🗺 Examples: chat, dashboard, collab (PulseBoard covers the board case) | ✅ Language independence step 1: SPEC audited to actual wire ([#34](https://github.com/GeltraxGT/restless/issues/34)), 20 raw-WebSocket conformance vectors ([#35](https://github.com/GeltraxGT/restless/issues/35)), [language docs](languages/README.md) Node/TS·Go·Rust·Java·Python·C/C++; step 2 done: [restless-go](https://github.com/GeltraxGT/restless-go) and [restless-python](https://github.com/GeltraxGT/restless-python) SDKs from SPEC alone, E2E vs reference server (Python: stdlib-only, install from git, not on PyPI yet) |

Why it matters: Torvalds built Git because Linux needed it. Restless
earns its supporting tools the same way — by being used, then fixing
what use reveals. PulseBoard is that use: its disadvantages list drove
the persistence, cold-start, CDN-compression and vendored-refresh work,
and it vendors the built packages (`npm run refresh-vendor`) until the
first npm publish lets it switch to registry dependencies.

## Status, honestly

- **Done:** core protocol, client, server, edge, blob, bridge, CLI,
  demo, benchmarks (loopback + low-internet + fixes before/after),
  conformance/chaos tests — **131 tests**. Edge snapshots negotiate
  br/gzip (964 B br for a 100-task board, revalidate 304 / 0 B), and
  PulseBoard runs on Restless as a real app.
- **Fix programme complete (issues #15–#20 closed):** cold-start
  piggyback + HTTP bootstrap (2G first-visible 2,977 → 632 ms, beats
  polling's 2,299 ms), bulk coalescing/compression/snapshot
  substitution (10,874 → 990 B/mutation/reader vs polling 1,300 B),
  curl-like debug CLI + frame log, Edge auto-publish + boot-from-edge
  with diff catchup, multi-node stores/pubsub (7 ms cross-node
  fan-out; **live Redis UNVERIFIED**, adapter mock-tested), Bridge
  OpenAPI generation + CORS + webhook HMAC.
- **In progress:** adoption — packages are npm publish-ready
  (`@geltraxgt/restless-*`, tag-triggered release workflow, pack check,
  [RELEASING.md](../RELEASING.md)); the first publish itself remains
  the owner's step ([#29](https://github.com/GeltraxGT/restless/issues/29):
  create the npm `geltraxgt` org, add the `NPM_TOKEN` secret, push the
  `v0.1.0` tag). Until then consumers vendor the build, as PulseBoard
  does. Adoption stays 🔧 until the packages are actually on npm.
- **Roadmap:** binary frames, presence, blob GC/auth + S3, more
  examples, Rust client proof, PyPI release of restless-python,
  coordinated multi-node
  edge publishing, per-subscription recompute scheduling.
- **Remaining losses, stated:** piggyback alone loses slow-4G cold
  start to one polling GET (bootstrap wins, at more wire bytes);
  polling bytes keep dropping as its interval grows while staleness
  grows; cold-cache edge boot loses on 2G; live Redis UNVERIFIED.

## How this chart is used

When a weakness is found, it goes into a cell, becomes an issue, gets
a fix, a test, and a benchmark — then the cell flips to ✅. When a new
supporting piece is needed (the Git-for-Linux move), it becomes a
pillar action first, not a surprise. Update this file in the same PR
that changes a cell's status.
