import { createServer } from 'vite';
import { dirname, resolve } from 'node:path';
import { fileURLToPath } from 'node:url';

const pkgRoot = resolve(dirname(fileURLToPath(import.meta.url)), '..');
// An optional bench module to run instead of all of them; it must export `main`.
const entry = process.argv[2] ?? 'bench/run.ts';

const server = await createServer({
  configFile: false,
  root: pkgRoot,
  server: { middlewareMode: true, hmr: false },
  appType: 'custom',
  optimizeDeps: { noDiscovery: true },
});

try {
  const mod = await server.ssrLoadModule(resolve(pkgRoot, entry));
  await mod.main();
} finally {
  await server.close();
}
