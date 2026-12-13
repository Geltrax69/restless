# SPEC audit — issue #34 (Worker A)

Audited `SPEC.md` against the actual wire behaviour in
`packages/protocol`, `packages/server`, and `packages/client` at
`main` `57309f7`, using the stranger-implements-a-client test:
could someone implement a compatible client (or server) from
`SPEC.md` alone? Edge/Blob/Bridge got cheap spec notes only, per
scope. No code was changed and no wire behaviour was altered —
every fix below documents what the code already does.

## Behaviour that was only in code, now fixed in SPEC.md

1. **Resume wire order was documented backwards.** SPEC said the
   server replays missed frames, *then* answers `welcome`. The
   code sends `welcome` first (with piggyback snapshots/diffs
   inside, `welcome.seq` = session maximum) and replays after
   it, withholding snapshot/diff frames for re-snapshotted
   subscriptions. Also now documented: the exact resume-success
   condition (`oldestBufferedSeq - 1 <= lastSeq <= sessionSeq`,
   `lastSeq` required), fresh-session fallbacks, surviving
   subscriptions not listed in the piggyback, 4409 takeover,
   auth re-running on resume, and `authorize` *not* re-running
   on resume/recomputation.
2. **`seq` mechanics.** Fresh `welcome.seq` is 0; welcome/batch/
   compressed copy an inner seq and consume none; error/pong
   consume none; delivered seqs are strictly increasing but not
   contiguous; only logical snapshot/diff/ack frames enter the
   1000-frame (not byte) resume ring, including frames produced
   while disconnected.
3. **Field tables with required/optional** for every client and
   server frame, including presence rules that were previously
   guesswork: `resumeToken` only on extended hellos,
   `capabilities` iff the hello carried one, `snapshots` iff it
   carried `subscriptions` (possibly `[]`), `diffs`/
   `subscriptionErrors` only when non-empty, `welcome.rev` only
   for negotiated sessions with snapshots/diffs (and it is the
   max over snapshots *and* diffs — the protocol package comment
   says snapshots only), `edgeSnapshotUrl` even for plain hellos.
4. **Validation exactness.** Unknown fields ignored; unknown
   client frame types get `bad_request` (socket stays open);
   frames before hello / duplicate hello get `bad_request` and
   the connection survives; `args` is any JSON value, defaults
   to `{}`; handler `undefined` becomes `null`; ids/names may
   be empty strings; only `idempotencyKey` must be non-empty;
   `lastSeq` may be fractional/negative; `hello.protocol` must
   be the number `1` (`"1"` is `bad_request`, not `version`).
5. **Capability negotiation table**, including: piggybacked
   subscriptions are processed whether or not
   `capabilities.piggyback` is true; `compression: true` is
   accepted as well as `"zlib"`; batch window clamping; the
   seven always-present negotiated fields; `rev` only on
   negotiated sessions (the counter still advances for everyone).
6. **Connection state machine + close-code table** (4406/4401/
   4400/4409/1013/1001/1000 with reasons), client fatal-vs-retry
   rule, reconnect backoff (250 ms → 5 s, no jitter), no hello
   timeout/heartbeat/frame-size limit, exact upgrade pathname,
   no subprotocol/permessage-deflate, per-connection client
   frames handled strictly in arrival order.
7. **Ordering guarantees**, including diffs-before-ack (SPEC
   previously said not to assume ack last), batch queue-position
   coalescing, errors flushing the batch queue, and the two
   seq-order exceptions (welcome-before-replay, `bootSeq` diff
   overtaking a queued batch) plus pong overtaking batches.
8. **Patch format exactness**: intermediate path segments must
   exist, `set` at `index === length` appends, root delete is
   invalid, splice `deleteCount` clamps, numeric segment into an
   object coerces, empty patch only for already-current
   `bootSeq` catchup, and the differ's generation rules
   (prefix/suffix trim, same-length elementwise, single splice,
   object delete-then-set order). Diverged-replica recovery
   (re-subscribe) is now stated.
9. **Idempotency scope and lifecycle**: scope is
   `(user.id ?? user.sub ?? sessionId, action name, key)`, args
   not included, in-flight duplicates wait, failures not
   cached, `authorize` runs before dedupe, duplicate ack gets a
   new seq and still triggers a publish pass, FIFO eviction at
   1000 with no TTL, shared-store TTL/pending/conflict numbers.
10. **Auth/authorize exactness**: no-auth mode, `false`/`null`/
    `undefined`/throw rejection vs `0`/`""` accepted, ctx
    session ids per entry point (`bootstrap`/`edge`/`debug`/
    `programmatic`), authorize throw mapping, and where
    authorize does/doesn't run. Live-query failure during
    recomputation sends nothing; at subscribe time it errors
    and leaves a previous same-id subscription untouched.
11. **Backpressure numbers**: strict-greater thresholds
    (1 MiB coalesce, 16 MiB close 1013), 10 ms poll,
    `coalesceMaxMs` force-send, snapshots/acks/errors/pongs not
    backpressure-checked, pending diff replayed at next hello.
12. **Client outbox semantics**: always-outbox-first, FIFO
    re-send with same ids/keys on every reconnect, removal only
    on ack/error, persisted shape/key, restored-entry ack/error
    handling, no call timeout, `close()` behaviour. Optimistic
    overlay mechanics (authoritative state underneath, compose
    order, emit suppression) likewise.
13. **HTTP bootstrap wire**: exact path/methods/statuses, 64 KiB
    cap, Bearer-over-body precedence, no id dedupe, malformed
    entry error without id, `bootSeq` ignored, per-snapshot
    rev, error shape, CORS/Vary/no-store headers, br/gzip
    negotiation with q-values and 406, and that HTTP br/gzip is
    unrelated to the WebSocket zlib `compressed` frame (whose
    threshold/size comparison/base64 details are now pinned).
14. **Limits/defaults table** for every wire-relevant server
    option, plus the absence of subscribe-count/rate/frame-size
    limits.
15. **Debug endpoint wire** (routes, shapes, token headers,
    auth bypass, frame-log redaction/format) — previously one
    sentence.
16. **Versioning correction**: no range negotiation; new
    server→client frame types are ignorable by the reference
    client, new client→server types are not (server replies
    `bad_request`).

## Cheap notes added for Edge / Blob / Bridge

- Edge: `{hash, chunk, signature}` envelope, snapshot/diff chunk
  fields, canonical JSON definition, GET/HEAD only, mount
  prefixes, per-encoding ETags, br/gzip/identity negotiation +
  406, flat `{error: "<code>", message}` error shape.
- Blob: full route table with statuses, upload-status and
  complete-result shapes, chunk offset semantics, Range/206/
  416/304 behaviour, flat error shape and code→status map.
- Bridge: `{data}` query/action shapes, query-param args
  fallback, webhook `{ok, deduped, data}` + replay header +
  `{raw}` non-JSON bodies, `/healthz`, `/docs.json` alias,
  `x-api-key` scopes, `x-session-id`, `x-request-id`, 429 +
  `Retry-After`, body cap.

## Remaining findings (not fully spec'd — follow-up candidates)

- **Multi-node internals** are only pointed at
  (`docs/multi-node.md`): the pub/sub notice format
  (`{v:1, origin, query?, args?}`), the stored-session record
  shape, and Redis key layout are wire-adjacent (another
  implementation sharing the stores would need them) but are
  not in SPEC.md. Token-only resume not consulting the shared
  session store is noted in the Resume section.
- **CLI frame-log/replay format** is mentioned via the debug
  endpoint; the `--log` JSONL redaction is the same shape, but
  `inspect`/`replay` acceptance rules are not spec'd.
- **Bridge OpenAPI generation** output shape and
  `importOpenAPI` mapping semantics remain README/code-only;
  only the served routes are noted.
- **Edge diff chunks** (`publishDiff`) have no client-side
  consumer in the reference client (boot uses snapshot chunks
  only); the chunk shape is noted but no apply/chain rules are
  spec'd.
- **Blob upload expiry/GC**: none exists in code (uploads
  persist until complete/abort); not stated in SPEC.
- React binding (`useLive`) semantics are client-library API,
  not wire; out of scope here.

## Clear bugs / hazards found (noted, NOT fixed — no code changes in this PR)

1. **Negotiated capabilities can serialize `null` numbers.**
   With `compressionThresholdBytes: Infinity` (the documented
   way to disable compression) or `bulkSnapshotRatio: Infinity`,
   `welcome.capabilities` contains
   `"compressionThresholdBytes": null` / `"bulkSnapshotRatio":
   null`, violating the `NegotiatedCapabilities` type and the
   field table. Suggest clamping/omitting or echoing a sentinel.
2. **`bootSeq` catchup diff bypasses the batch queue.** On a
   batching session, a subscribe-with-`bootSeq` diff is sent
   immediately, overtaking earlier queued snapshot/ack/diff
   frames. Seq order is preserved numerically but delivery
   order is not; a client applying in delivery order (as spec'd)
   sees the catchup before older queued frames for other
   subscriptions. Harmless for the same subscription (its base
   is the boot snapshot), surprising in general. `pong`
   similarly overtakes queued batches (harmless, no seq).
3. **Reference client resolves `connect()` and flushes its
   outbox on `welcome`, before replay is applied.** Queued
   actions can execute before the client has applied replayed
   diffs, and `connect()` resolution does not mean "caught up".
   Documented in SPEC; worth an explicit decision on whether
   that's the intended contract.
4. **`authorize` is never re-checked** for surviving
   subscriptions (resume, recomputation, publish). Revoked
   access keeps receiving diffs until unsubscribe/disconnect
   past the session TTL. Documented; may be intended
   (performance), but it is a security-relevant semantic that
   deserves an explicit owner decision.
5. **Piggyback capability flag is advisory only** — the server
   establishes `hello.subscriptions` even when
   `capabilities.piggyback` is false/absent. Documented as-is;
   either enforce or bless.
6. **Client drops diffs for unknown/no-data subscriptions but
   still advances `lastSeq`**, so a diverged replica cannot
   recover via resume (the gap is recorded as applied); only a
   fresh subscribe heals it. The applyPatch-failure path does
   re-subscribe; the no-server-data path does not.
7. **No hello timeout, heartbeat, or max frame size** in the
   reference server (`ws` defaults only) — a slow-loris /
   oversized-frame exposure worth a deliberate limit.
8. **Bootstrap duplicate subscription ids** each produce a
   snapshot (piggyback dedupes last-wins); a malformed
   bootstrap entry's error has no `id`, so clients cannot
   correlate it. Inconsistent with piggyback semantics.
9. **Error message leakage**: non-`RestlessError` handler throws
   carry their `message` to the wire as `internal` (and
   authorize throws as `forbidden`). The bridge deliberately
   genericises unknown errors; the core protocol does not.
10. **`welcome.rev` protocol comment** in
    `packages/protocol/src/index.ts` says "highest rev among
    snapshots"; the code includes diffs. Comment-only fix for a
    code PR (out of scope here: SPEC.md + this file only).

## Unclear / owner calls

- Whether findings 2–5 above are intended contract or bugs to
  fix in code (each would be a wire-visible change, so none was
  made silently here).
- Whether multi-node store/pubsub formats should be promoted
  into SPEC.md as a versioned internal wire, or stay
  implementation detail behind `docs/multi-node.md`.
