import { createHash } from 'node:crypto';
import type { Stats } from 'node:fs';
import { readFile, stat } from 'node:fs/promises';
import type { IncomingMessage, ServerResponse } from 'node:http';
import path from 'node:path';

/**
 * Checked in priority order against a precompressed `<file>.br`/`<file>.gz` sibling the web build
 * writes alongside each compressible asset (see `vite.web.config.ts`). Brotli first — it
 * compresses smaller than gzip for the same content, so it wins whenever the client advertises
 * both (as every modern browser does).
 */
const PRECOMPRESSED_ENCODINGS: readonly { readonly encoding: string; readonly suffix: string }[] = [
  { encoding: 'br', suffix: '.br' },
  { encoding: 'gzip', suffix: '.gz' },
];

/**
 * A minimal `Accept-Encoding` check: true unless the header explicitly disables `encoding` with
 * `;q=0`. Good enough for negotiating against exactly two candidates, in priority order — this is
 * not a general content-negotiation implementation.
 */
function acceptsEncoding(header: string | undefined, encoding: string): boolean {
  if (header === undefined) return false;
  return header.split(',').some((part) => {
    const [token, ...params] = part.trim().split(';');
    if (token !== encoding && token !== '*') return false;
    const qParam = params.find((param) => param.trim().startsWith('q='));
    if (qParam === undefined) return true;
    return Number(qParam.trim().slice(2)) > 0;
  });
}

const CONTENT_TYPES: Readonly<Record<string, string>> = {
  '.html': 'text/html; charset=utf-8',
  '.js': 'text/javascript; charset=utf-8',
  '.mjs': 'text/javascript; charset=utf-8',
  '.css': 'text/css; charset=utf-8',
  '.json': 'application/json; charset=utf-8',
  '.svg': 'image/svg+xml',
  '.png': 'image/png',
  '.ico': 'image/x-icon',
  '.map': 'application/json; charset=utf-8',
  '.woff2': 'font/woff2',
};

function contentTypeFor(filePath: string): string {
  return CONTENT_TYPES[path.extname(filePath)] ?? 'application/octet-stream';
}

function etagFor(size: number, mtimeMs: number): string {
  return `"${createHash('sha1')
    .update(`${String(size)}-${String(mtimeMs)}`)
    .digest('hex')}"`;
}

function etagForBuffer(body: Buffer): string {
  return `"${createHash('sha1').update(body).digest('hex')}"`;
}

function escapeHtmlAttribute(value: string): string {
  return value.replaceAll('&', '&amp;').replaceAll('"', '&quot;').replaceAll('<', '&lt;').replaceAll('>', '&gt;');
}

/**
 * Rewrites the built SPA shell's relative `./` asset URLs to `${basePath}/` and injects a
 * `<meta name="studio-base-path">` tag so deep links (`/kafka/topics/orders` or `/topics/orders`)
 * resolve assets and API calls under the active prefix without modifying the inline scripts or
 * loosening `base-uri 'none'` in the Content Security Policy.
 */
export function renderIndexHtml(html: string, basePath: string): string {
  const prefix = `${basePath}/`;
  const rewritten = html.replace(/(href|src)="\.\//g, `$1="${escapeHtmlAttribute(prefix)}`);
  const metaTag = `<meta name="studio-base-path" content="${escapeHtmlAttribute(basePath)}" />`;
  if (rewritten.includes('</head>')) {
    return rewritten.replace('</head>', `    ${metaTag}\n  </head>`);
  }
  return `${metaTag}${rewritten}`;
}

/** `build.assetsDir` in `vite.web.config.ts`, where every content-hashed chunk, stylesheet, and source map lands. */
const ASSETS_PREFIX = '/assets/';

/**
 * Whether a miss should 404 instead of falling back to the SPA: only inside the build's asset
 * directory, where a miss means a stale chunk URL. Judging by extension instead breaks deep links,
 * because a topic name can end in one (`/topics/orders.json`).
 */
function isBuildAssetPath(pathname: string): boolean {
  return pathname.startsWith(ASSETS_PREFIX);
}

async function statPrecompressedVariant(
  filePath: string,
  acceptEncodingHeader: string | undefined,
): Promise<{ readonly path: string; readonly encoding: string; readonly stats: Stats } | null> {
  for (const candidate of PRECOMPRESSED_ENCODINGS) {
    if (!acceptsEncoding(acceptEncodingHeader, candidate.encoding)) continue;
    try {
      const variantPath = filePath + candidate.suffix;
      const stats = await stat(variantPath);
      return { path: variantPath, encoding: candidate.encoding, stats };
    } catch {
      // No precompressed sibling for this encoding — try the next, then fall back to identity.
    }
  }
  return null;
}

async function serveIndexHtml(
  indexPath: string,
  basePath: string,
  res: ServerResponse,
  req: IncomingMessage,
): Promise<void> {
  const rawHtml = await readFile(indexPath, 'utf8');
  const body = Buffer.from(renderIndexHtml(rawHtml, basePath), 'utf8');
  const etag = etagForBuffer(body);

  if (req.headers['if-none-match'] === etag) {
    res.writeHead(304, { etag });
    res.end();
    return;
  }

  res.writeHead(200, {
    'content-type': 'text/html; charset=utf-8',
    'content-length': body.length,
    etag,
    'cache-control': 'no-cache',
  });
  res.end(body);
}

async function serveFile(filePath: string, res: ServerResponse, req: IncomingMessage): Promise<void> {
  const identityStats = await stat(filePath);
  const variant = await statPrecompressedVariant(filePath, req.headers['accept-encoding']);
  const stats = variant?.stats ?? identityStats;
  const etag = etagFor(stats.size, stats.mtimeMs);

  if (req.headers['if-none-match'] === etag) {
    res.writeHead(304, { etag });
    res.end();
    return;
  }

  // Read whole instead of streamed, before the headers so a read error is not sent as a broken 200.
  // Assets are small, and a `bun build --compile` binary serves them from its embedded filesystem,
  // where `createReadStream` fails with ENOENT (Bun 1.4) but `readFile` works. Streaming can return
  // once `scripts/smoke-binaries.mjs` passes with `createReadStream` on every Bun version CI builds with.
  const body = await readFile(variant?.path ?? filePath);
  res.writeHead(200, {
    'content-type': contentTypeFor(filePath),
    'content-length': body.length,
    etag,
    // Present whenever a precompressed variant *could* have been chosen, not only when it was —
    // a shared cache must know this response varies on the request header even on the identity path.
    vary: 'Accept-Encoding',
    ...(variant !== null ? { 'content-encoding': variant.encoding } : {}),
    // Filenames are content-hashed by the web build; a long-lived cache is safe for assets, but
    // index.html itself must always be revalidated so a new deploy is picked up immediately.
    'cache-control': path.basename(filePath) === 'index.html' ? 'no-cache' : 'public, max-age=31536000, immutable',
  });
  res.end(body);
}

export interface StaticHandlerOptions {
  /** Normalized base path prefix (`''` for root, or `'/kafka'`). */
  readonly basePath?: string;
}

/**
 * Serves the built SPA from `webRoot`. Returns a handler compatible with
 * {@link import('./create-server').CreateServerOptions.fallback}: `true` once it has written a
 * response, `false` to let the caller produce its own 404 (a missing file under `/assets/`, e.g. a
 * stale chunk URL — SPA-falling-back to `index.html` there would hide the real problem).
 */
export function createStaticHandler(
  webRoot: string,
  options: StaticHandlerOptions = {},
): (req: IncomingMessage, res: ServerResponse, url: URL) => Promise<boolean> {
  const basePath = options.basePath ?? '';
  const indexPath = path.join(webRoot, 'index.html');

  return async (req, res, url) => {
    let decodedPathname: string;
    try {
      decodedPathname = decodeURIComponent(url.pathname);
    } catch {
      return false;
    }

    const requested = path.normalize(path.join(webRoot, decodedPathname));
    // Reject path traversal outside webRoot (e.g. `/../../etc/passwd`) before touching the filesystem.
    if (!requested.startsWith(path.normalize(webRoot + path.sep)) && requested !== path.normalize(webRoot)) {
      return false;
    }

    if (requested === indexPath) {
      try {
        await serveIndexHtml(indexPath, basePath, res, req);
        return true;
      } catch {
        return false;
      }
    }

    try {
      const stats = await stat(requested);
      if (stats.isFile()) {
        await serveFile(requested, res, req);
        return true;
      }
    } catch {
      // Not a file (or doesn't exist) — fall through to the SPA-fallback logic below.
    }

    if (isBuildAssetPath(url.pathname)) return false;

    try {
      await serveIndexHtml(indexPath, basePath, res, req);
      return true;
    } catch {
      return false;
    }
  };
}
