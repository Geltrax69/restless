#!/usr/bin/env node
// Dry-run `npm pack` for every publishable package and verify tarball
// contents: only dist/src (+ bin for the CLI), README, LICENSE and
// package.json; types present; no source maps, tests, sources or
// secret-looking files. Prints packed/unpacked sizes. Exits 1 on any
// violation. Run after `npm run build`.
import { execFileSync } from 'node:child_process';
import { readFileSync } from 'node:fs';
import { join, dirname } from 'node:path';
import { fileURLToPath } from 'node:url';

const root = join(dirname(fileURLToPath(import.meta.url)), '..');
const PACKAGES = ['protocol', 'server', 'client', 'edge', 'blob', 'bridge', 'cli'];
const FORBIDDEN = [
  /\.map$/, /(^|\/)test\//, /\.env/, /credential/i,
  /secret/i, /\.pem$/, /\.key$/, /node_modules/, /package-lock\.json$/,
];
// TypeScript sources must not ship; .d.ts declarations must.
const isTsSource = (p) => p.endsWith('.ts') && !p.endsWith('.d.ts');

let failed = false;
for (const dir of PACKAGES) {
  const pkgDir = join(root, 'packages', dir);
  const pkg = JSON.parse(readFileSync(join(pkgDir, 'package.json'), 'utf8'));
  const out = execFileSync('npm', ['pack', '--dry-run', '--json'], {
    cwd: pkgDir, encoding: 'utf8',
  });
  const [info] = JSON.parse(out.slice(out.indexOf('[')));
  const paths = info.files.map((f) => f.path);
  const problems = [];
  for (const p of paths) {
    const allowed = p === 'package.json' || p === 'README.md' || p === 'LICENSE'
      || p.startsWith('dist/src/') || p.startsWith('bin/');
    if (!allowed) problems.push(`unexpected file in tarball: ${p}`);
    if (FORBIDDEN.some((re) => re.test(p)) || isTsSource(p)) problems.push(`forbidden file in tarball: ${p}`);
  }
  for (const required of ['package.json', 'README.md', 'LICENSE',
    pkg.types.replace(/^\.\//, ''), pkg.main.replace(/^\.\//, '')]) {
    if (!paths.includes(required)) problems.push(`missing from tarball: ${required}`);
  }
  for (const [sub, exp] of Object.entries(pkg.exports ?? {})) {
    for (const target of Object.values(exp)) {
      if (!paths.includes(target.replace(/^\.\//, ''))) {
        problems.push(`exports["${sub}"] target missing from tarball: ${target}`);
      }
    }
  }
  if (pkg.publishConfig?.access !== 'public') problems.push('publishConfig.access is not "public"');
  if (pkg.license !== 'MIT') problems.push('license is not MIT');
  const kb = (n) => `${(n / 1024).toFixed(1)} kB`;
  console.log(`${pkg.name}@${pkg.version}: ${paths.length} files, `
    + `packed ${kb(info.size)}, unpacked ${kb(info.unpackedSize)}`
    + (problems.length ? '' : '  OK'));
  for (const p of problems) { console.error(`  FAIL ${p}`); failed = true; }
}
process.exit(failed ? 1 : 0);
