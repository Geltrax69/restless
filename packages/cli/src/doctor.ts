import { existsSync, readFileSync } from 'node:fs';
import { createServer } from 'node:net';
import { join } from 'node:path';

function portFree(port: number): Promise<boolean> {
  return new Promise((resolvePromise) => {
    const srv = createServer();
    srv.once('error', () => resolvePromise(false));
    srv.listen(port, '127.0.0.1', () => srv.close(() => resolvePromise(true)));
  });
}

export async function cmdDoctor(port: number): Promise<number> {
  let failures = 0;
  const ok = (msg: string) => console.log(`  ok    ${msg}`);
  const warn = (msg: string) => console.log(`  warn  ${msg}`);
  const fail = (msg: string) => { failures++; console.log(`  FAIL  ${msg}`); };

  console.log('restless doctor');

  const major = Number(process.versions.node.split('.')[0]);
  if (major >= 20) ok(`Node ${process.versions.node} (>= 20 required)`);
  else fail(`Node ${process.versions.node} is too old; Restless needs Node >= 20`);

  ok(`platform ${process.platform}/${process.arch}`);

  const pkgPath = join(process.cwd(), 'package.json');
  if (existsSync(pkgPath)) {
    try {
      const pkg = JSON.parse(readFileSync(pkgPath, 'utf8'));
      ok(`package.json found (${pkg.name ?? 'unnamed'})`);
      const deps = { ...pkg.dependencies, ...pkg.devDependencies };
      const restlessDeps = Object.keys(deps).filter((d) => d.startsWith('@geltraxgt/restless-'));
      if (restlessDeps.length) ok(`Restless deps declared: ${restlessDeps.join(', ')}`);
      else warn('no @geltraxgt/restless-* dependencies declared in package.json');
    } catch {
      fail('package.json exists but is not valid JSON');
    }
  } else {
    warn('no package.json in current directory (run `restless init` to scaffold an app)');
  }

  if (existsSync(join(process.cwd(), 'node_modules'))) ok('node_modules present');
  else warn('node_modules missing (run `npm install`)');

  if (existsSync(join(process.cwd(), 'server.mjs')) || existsSync(join(process.cwd(), 'server.js'))) {
    ok('example server found (server.mjs/server.js); `restless dev` will run it');
  } else {
    warn('no server.mjs in current directory; `restless dev` will start the built-in echo live server');
  }

  if (await portFree(port)) ok(`port ${port} is free`);
  else warn(`port ${port} is in use (pass --port <n> to dev/doctor)`);

  console.log(failures === 0 ? 'doctor: all critical checks passed' : `doctor: ${failures} critical check(s) failed`);
  return failures === 0 ? 0 : 1;
}
