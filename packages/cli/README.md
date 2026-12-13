# @geltraxgt/restless-cli

The `restless` bin. Every command actually runs; `init`/`doctor`/`inspect`
(and `dev`/`replay`) are tested via `child_process` against the real bin.

```sh
restless init [dir] [--force]      # scaffold an example app (server.mjs + index.html)
restless dev [dir] [--port <n>]    # run ./server.mjs if present, else built-in echo live server
restless doctor [--port <n>]       # check Node >= 20, package.json/deps, node_modules, port
restless inspect <logfile>         # pretty-print a JSONL frame log with per-type summary
restless replay <logfile> <ws-url> # re-send client frames from a log, print server replies
                                   #   [--delay ms] [--timeout ms] [--token t]
restless query <name> [args-json]  # run a live query once against a running server, print data
restless action <name> [args-json] # run an action once, print result
restless tail <query> [args-json]  # subscribe; print snapshot + pretty diffs [--count n]
                                   # query/action/tail: [--url ws://…|http://…] [--token t]
                                   #   [--args '<json>'] [--json] [--log frames.jsonl] [--timeout ms]
                                   #   http --url = dev debug endpoint; bridge routes with
                                   #   [--bridge] [--api-key k] [--debug-token t]
                                   #   default url: $RESTLESS_URL or ws://127.0.0.1:4731/restless
restless --help | --version
```

Notes:

- The bin is a committed wrapper, `bin/restless.mjs` (shebang + exec bit in
  git), which imports the built `dist/src/index.js`. Run `npm run build` first
  in a fresh clone. `node dist/src/index.js …` also works (shebang preserved).
- `dev` with no `server.mjs` prints guidance and starts an echo live server
  speaking the Restless frame shapes (`hello`/`welcome`,
  `subscribe`/`snapshot`, `action`/`ack` + `diff`, `ping`/`pong`) over `ws`,
  with a guidance page at `GET /` and `GET /healthz`. It is a dev aid, not the
  core server: no auth, no resume buffer, one in-memory state.
- `init` scaffolds against the `@geltraxgt/restless-server` contract API
  (`createRestlessServer`, `.live`, `.action`, `.listen`) and refuses to
  overwrite a non-empty directory without `--force`.
- `inspect` exits 1 if any line is invalid JSON (line numbers reported)
  and expands diff patches (`~ tasks[0].done = true`, `- tasks[1]`,
  `+ tasks[2] += […]`); `replay` sends only client frames (`hello`,
  `subscribe`, `unsubscribe`, `action`, `ping`) and skips server frames.
- `query`/`action`/`tail` speak the wire protocol directly, so they work
  against any running server (e.g. the demo: `--token demo`). With an
  `http://` `--url` they use the server's dev-only debug endpoint
  (`/__restless/debug`, off unless the server enabled it) or, with
  `--bridge`, the bridge REST routes. `tail` is WebSocket-only.
  `--log frames.jsonl` appends every frame both ways as
  `{ts, dir, frame}` JSONL with the hello token redacted — feed it to
  `inspect`, or `replay --token …` to re-send it.
