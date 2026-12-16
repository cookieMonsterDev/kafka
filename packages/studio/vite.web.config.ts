import { readdirSync, readFileSync, writeFileSync } from 'node:fs';
import { extname, join, resolve } from 'node:path';
import { brotliCompressSync, constants as zlibConstants, gzipSync } from 'node:zlib';
import { defineConfig, type Plugin, type PluginOption } from 'vite';
import react from '@vitejs/plugin-react';
import tailwindcss from '@tailwindcss/vite';

const COMPRESSIBLE_EXTENSIONS = new Set(['.js', '.css', '.html', '.svg', '.json']);
// Below this, a `.br`/`.gz` sibling wouldn't shrink the response meaningfully — it would just add
// two extra files to ship and a doomed content-negotiation branch to every request for it.
const MIN_COMPRESSIBLE_BYTES = 1024;

function listFiles(dir: string): string[] {
  return readdirSync(dir, { withFileTypes: true }).flatMap((entry) => {
    const full = join(dir, entry.name);
    return entry.isDirectory() ? listFiles(full) : [full];
  });
}

/**
 * Writes a `.br` and a `.gz` sibling next to every compressible build output over the size
 * threshold. `src/server/static.ts` negotiates the request's `Accept-Encoding` and serves whichever
 * (if either) it accepts, falling back to the identity file otherwise — this plugin only produces
 * the files that negotiation picks from.
 */
function precompressAssets(): Plugin {
  let outDir = '';
  return {
    name: 'studio-precompress-assets',
    apply: 'build',
    configResolved(config) {
      outDir = resolve(config.root, config.build.outDir);
    },
    closeBundle() {
      for (const file of listFiles(outDir)) {
        if (!COMPRESSIBLE_EXTENSIONS.has(extname(file))) continue;
        const contents = readFileSync(file);
        if (contents.byteLength < MIN_COMPRESSIBLE_BYTES) continue;

        writeFileSync(
          `${file}.br`,
          brotliCompressSync(contents, {
            params: {
              [zlibConstants.BROTLI_PARAM_QUALITY]: zlibConstants.BROTLI_MAX_QUALITY,
              [zlibConstants.BROTLI_PARAM_SIZE_HINT]: contents.byteLength,
            },
          }),
        );
        writeFileSync(`${file}.gz`, gzipSync(contents, { level: zlibConstants.Z_BEST_COMPRESSION }));
      }
    },
  };
}

/** The SPA's compile plugins, shared with the documentation demo build (`vite.demo.config.ts`). */
export function spaPlugins(): PluginOption[] {
  return [react({ compiler: true }), tailwindcss()];
}

// Builds the browser SPA served by the studio server (see src/server/static.ts). Kept as a
// separate config from vite.config.ts because the server bundle targets Node and externalizes
// core/config, while this one targets browsers and bundles everything it needs.
export default defineConfig({
  root: 'src/web',
  // Relative base lets one build serve under any `--base-path`; `src/server/static.ts` rewrites
  // `./` references in `index.html` to `${basePath}/` at serve time so deep links resolve too.
  base: './',
  plugins: [...spaPlugins(), precompressAssets()],
  build: {
    outDir: '../../dist/web',
    // `src/server/static.ts` answers a miss under `/assets/` with a 404 instead of the SPA, so a
    // stale chunk URL fails loudly. Keep the two in step.
    assetsDir: 'assets',
    emptyOutDir: true,
    sourcemap: true,
    target: 'es2022',
  },
  // The stream SharedWorker is created with `type: 'module'` (src/web/lib/streams/index.ts).
  worker: { format: 'es' },
});
