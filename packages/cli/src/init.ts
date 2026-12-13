import { existsSync, mkdirSync, readdirSync, writeFileSync } from 'node:fs';
import { join, resolve } from 'node:path';

const SERVER_MJS = `// Example Restless app scaffolded by \`restless init\`.
// Uses the @geltraxgt/restless-server contract API: createRestlessServer, .live, .action, .listen.
import { createRestlessServer } from '@geltraxgt/restless-server';

const tasks = [{ id: 1, title: 'Try Restless', done: false }];
let nextId = 2;

const server = createRestlessServer({
  // Demo auth only: any client presenting this token is user "demo".
  auth: (token) => (token === 'demo' ? { user: 'demo' } : null),
});

server.live('tasks', () => tasks);

server.action('createTask', (args) => {
  const task = { id: nextId++, title: String(args?.title ?? 'Untitled'), done: false };
  tasks.push(task);
  return task;
});

server.action('toggleTask', (args) => {
  const task = tasks.find((t) => t.id === args?.id);
  if (task) task.done = !task.done;
  return task ?? null;
});

const port = Number(process.env.PORT ?? 3000);
const { port: actual } = await server.listen(port);
console.log('restless example listening on http://localhost:' + actual);
`;

const INDEX_HTML = `<!doctype html>
<html lang="en">
<head><meta charset="utf-8"><title>Restless example</title></head>
<body>
  <h1>Restless example</h1>
  <p>Live state demo scaffolded by <code>restless init</code>.
     Start the server with <code>npm run dev</code>, then connect a
     <code>@geltraxgt/restless-client</code> to <code>ws://localhost:3000</code>,
     subscribe to the <code>tasks</code> live query, and call the
     <code>createTask</code> / <code>toggleTask</code> actions.
     Open two tabs: both update from server-pushed diffs, no polling.</p>
</body>
</html>
`;

const README = `# Restless example app

Scaffolded by \`restless init\`.

\`\`\`sh
npm install
npm run dev        # or: restless dev
\`\`\`

- \`server.mjs\` — live \`tasks\` query + \`createTask\`/\`toggleTask\` actions
  (demo auth token: \`demo\`).
- \`index.html\` — starting point for the web UI; connect with
  \`@geltraxgt/restless-client\` to \`ws://localhost:3000\`.
`;

export function cmdInit(dirArg: string | undefined, force: boolean): number {
  const dir = resolve(dirArg ?? 'restless-app');
  if (existsSync(dir) && readdirSync(dir).length > 0 && !force) {
    console.error(`error: ${dir} already exists and is not empty (use --force to overwrite scaffold files)`);
    return 1;
  }
  mkdirSync(dir, { recursive: true });
  const files: Record<string, string> = {
    'package.json': JSON.stringify({
      name: 'restless-app',
      private: true,
      version: '0.1.0',
      type: 'module',
      scripts: { dev: 'node server.mjs' },
      dependencies: { '@geltraxgt/restless-server': '^0.1.0', '@geltraxgt/restless-client': '^0.1.0' },
    }, null, 2) + '\n',
    'server.mjs': SERVER_MJS,
    'index.html': INDEX_HTML,
    'README.md': README,
    '.gitignore': 'node_modules/\n.restless/\n*.log\n',
  };
  for (const [name, content] of Object.entries(files)) {
    writeFileSync(join(dir, name), content);
    console.log(`  create ${join(dir, name)}`);
  }
  console.log(`\nScaffolded Restless app in ${dir}\nNext:\n  cd ${dir}\n  npm install\n  npm run dev`);
  return 0;
}
