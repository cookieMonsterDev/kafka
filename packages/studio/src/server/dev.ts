import type { IncomingMessage, ServerResponse } from 'node:http';

const LIVE_RELOAD_PORT = 24678;

/**
 * Dev-mode fallback: proxies unmatched requests through Vite's own middleware, so `src/web` is
 * served with HMR instead of a `dist/web` build. `vite` is imported lazily — it's a
 * `devDependency`, and the published package must load fine without it (see {@link createStaticHandler}
 * for the production equivalent).
 */
export async function createDevMiddleware(
  webRoot: string,
  options: { readonly basePath?: string } = {},
): Promise<{
  readonly liveReloadOrigin: (host: string | undefined) => string | undefined;
  readonly middleware: (req: IncomingMessage, res: ServerResponse, url: URL) => Promise<boolean>;
  close(): Promise<void>;
}> {
  const { createServer } = await import('vite');
  const vite = await createServer({
    root: webRoot,
    ...(options.basePath ? { base: `${options.basePath}/` } : {}),
    server: { middlewareMode: true, ws: { port: LIVE_RELOAD_PORT } },
    appType: 'spa',
  });

  return {
    liveReloadOrigin(host) {
      // Vite connects to the page's hostname. Only copy a hostname into the policy, never a raw Host header.
      const hostname = /^([a-z0-9.-]+|\[[a-f0-9:]+\])(?::\d+)?$/i.exec(host ?? '')?.[1];
      return hostname === undefined ? undefined : `ws://${hostname}:${String(LIVE_RELOAD_PORT)}`;
    },
    middleware: (req, res) =>
      new Promise((resolve, reject) => {
        vite.middlewares(req, res, (error?: unknown) => {
          if (error) reject(error instanceof Error ? error : new Error('vite middleware failed'));
          // Vite's own middleware always ends the response itself (including its SPA fallback to
          // index.html), so reaching the `next()` callback with no error still counts as handled.
          else resolve(true);
        });
      }),
    close: () => vite.close(),
  };
}
