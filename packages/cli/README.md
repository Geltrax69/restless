# @restless/cli

The `restless` bin. Every command actually runs; `init`/`doctor`/`inspect`
(and `dev`/`replay`) are tested via `child_process` against the real bin.

```sh
restless init [dir] [--force]      # scaffold an example app (server.mjs + index.html)
restless dev [dir] [--port <n>]    # run ./server.mjs if present, else built-in echo live server
restless doctor [--port <n>]       # check Node >= 20, package.json/deps, node_modules, port
restless inspect <logfile>         # pretty-print a JSONL frame log with per-type summary
restless replay <logfile> <ws-url> # re-send client frames from a log, print server replies
                                   #   [--delay ms] [--timeout ms]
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
- `init` scaffolds against the `@restless/server` contract API
  (`createRestlessServer`, `.live`, `.action`, `.listen`) and refuses to
  overwrite a non-empty directory without `--force`.
- `inspect` exits 1 if any line is invalid JSON (line numbers reported);
  `replay` sends only client frames (`hello`, `subscribe`, `unsubscribe`,
  `action`, `ping`) and skips server frames in the log.
