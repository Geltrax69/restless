# Releasing Restless to npm

Packages publish as `@geltraxgt/restless-{protocol,server,client,edge,blob,bridge,cli}`
(scoped, public). Publishing happens only from
`.github/workflows/release.yml` on a version tag, with npm provenance.
Nothing in this repo can publish until the owner completes step 1–3 —
there is deliberately no token anywhere in the repo.

## Owner steps (one time)

1. **Create the npm account and org.** Sign up at
   <https://www.npmjs.com/signup> (username of your choice), enable
   2FA, then create an organization named exactly **`geltraxgt`** at
   <https://www.npmjs.com/org/create> (free plan is fine — public
   packages under an org are free). The scope in every `package.json`
   is `@geltraxgt/...`, so the org name must match exactly. As of
   2026-12-13 the name was unclaimed; if it is taken by the time you
   read this, pick another scope and rename `@geltraxgt/restless-*`
   throughout (search-replace) before tagging.
2. **Mint an automation token.** npmjs.com → avatar → Access Tokens →
   Generate New Token → **Granular Access Token** (or classic
   "Automation"): read/write, scoped to the `@geltraxgt` org/packages.
   Automation/granular tokens bypass the 2FA prompt in CI, which is
   what the workflow needs.
3. **Add the token as a GitHub secret.** GeltraxGT/restless → Settings
   → Secrets and variables → Actions → New repository secret:
   name **`NPM_TOKEN`**, value = the token from step 2. Never commit
   it, never paste it into an issue or PR.

## Cutting a release (every time)

1. Bump `version` in **all seven** `packages/*/package.json` to the
   same new version (and the internal `@geltraxgt/restless-*` dependency
   ranges if the major/minor moved). The workflow refuses to publish
   if the tag and any package version disagree.
2. Sanity-check locally (optional but recommended):
   `npm install && npm run build && npm test && node scripts/pack-check.mjs`
   — the pack check dry-runs `npm pack` for every package and verifies
   tarball contents (dist + types + README + LICENSE only; no tests,
   sources, source maps, or secret-looking files) and prints sizes.
   You can also run the Release workflow manually from the Actions tab
   (workflow_dispatch) — that builds, tests and pack-checks without
   publishing.
3. Tag and push:
   `git tag v0.1.0 && git push origin v0.1.0`
   The workflow then builds, runs the full test suite, pack-checks,
   and publishes in dependency order (protocol first) with
   `npm publish --access public --provenance`.
4. Verify: `npm view @geltraxgt/restless-server` (and friends), then
   update consumers — e.g. PulseBoard can drop `vendor/restless/` and
   depend on the registry packages (see its `docs/DEPENDENCIES.md`).

## Notes

- `prepublishOnly` rebuilds each package, so a stale `dist/` cannot
  ship. `files` allowlists `dist/src` (+ `bin` for the CLI); tests and
  TypeScript sources never enter the tarball. tsc emits no source maps
  in this repo, so none ship.
- Provenance requires the public repo + `repository` field (already
  set per package, with `directory`) and the workflow's
  `id-token: write` permission (already set). Published packages will
  show the "built and signed on GitHub Actions" attestation on npm.
- A version, once published, can never be re-published or reused. If a
  release goes wrong mid-way (some packages published, some not), fix
  forward: bump to the next patch version everywhere and re-tag. Do
  not try to unpublish unless a secret leaked — then rotate the secret
  first and contact npm support.
- Internal dependencies use `^0.1.0` ranges: npm workspaces link them
  locally in this repo, and registry installs resolve the published
  siblings.
