import http, { type IncomingMessage, type ServerResponse } from 'node:http';
import type { AuthPolicy } from './auth';
import { checkRequestAuth, readProxyUser } from './auth';
import { mapErrorToApiError, stringifyJson } from './json';
import type { Handler } from './router';
import { Router } from './router';

export interface ApiError {
  readonly code: string;
  readonly message: string;
  readonly details?: unknown;
}

export interface AuditLogEntry {
  readonly method: string;
  readonly path: string;
  readonly status: number;
  readonly user: string | null;
}

/** Sends a JSON body with the given status. Bigint-safe — Kafka offsets are `bigint` everywhere. */
export function sendJson(res: ServerResponse, status: number, body: unknown): void {
  const payload = stringifyJson(body);
  res.writeHead(status, { 'content-type': 'application/json; charset=utf-8' });
  res.end(payload);
}

/** The one error shape every `/api/*` route uses on failure: `{ error: { code, message, details? } }`. */
export function sendError(res: ServerResponse, status: number, code: string, message: string, details?: unknown): void {
  const error: ApiError = details === undefined ? { code, message } : { code, message, details };
  sendJson(res, status, { error });
}

export interface CreateServerOptions {
  readonly router: Router;
  /** Vite's middleware uses a separate WebSocket for live reload. */
  readonly liveReloadOrigin?: (host: string | undefined) => string | undefined;
  /**
   * Fallback for any non-`/api/*` path the router didn't match — serves the built SPA (or, in dev
   * mode, proxies through Vite). Returning `false` means "I didn't handle this either", which becomes a 404.
   */
  readonly fallback?: (req: IncomingMessage, res: ServerResponse, url: URL) => boolean | Promise<boolean>;
  /** Session-token + origin/host allowlist policy. Omitted entirely by route-level unit tests that talk to the router directly. */
  readonly auth?: AuthPolicy;
  /** Rejects a matched mutating route with `403`, unless the route itself opted out via `allowInReadOnly`. */
  readonly readOnly?: boolean;
  /** Normalized base path prefix (`''` for root, or `'/kafka'` with leading slash and no trailing slash). */
  readonly basePath?: string;
  /** Called after a mutating route finishes when audit logging is enabled (e.g. `--auth proxy`). */
  readonly onAudit?: (entry: AuditLogEntry) => void;
}

function stripBasePath(rawUrl: URL, basePath: string): URL | 'redirect' | null {
  if (basePath === '') return rawUrl;
  if (rawUrl.pathname === basePath) return 'redirect';
  if (!rawUrl.pathname.startsWith(`${basePath}/`)) return null;
  const stripped = new URL(rawUrl.href);
  stripped.pathname = rawUrl.pathname.slice(basePath.length);
  return stripped;
}

async function handleRequest(req: IncomingMessage, res: ServerResponse, options: CreateServerOptions): Promise<void> {
  const method = req.method ?? 'GET';
  const rawUrl = new URL(req.url ?? '/', 'http://studio.internal');
  const basePath = options.basePath ?? '';

  try {
    // Container and Kubernetes probes hit `/healthz` directly even when Studio serves under a base path.
    if (basePath !== '' && rawUrl.pathname === '/healthz') {
      const healthMatch = options.router.match(method, '/healthz');
      if (healthMatch) {
        await healthMatch.handler(req, res, healthMatch.params, rawUrl);
        return;
      }
    }

    const url = stripBasePath(rawUrl, basePath);
    if (url === 'redirect') {
      if (method === 'GET' || method === 'HEAD') {
        res.writeHead(302, { location: `${basePath}/${rawUrl.search}` });
        res.end();
        return;
      }
      res.writeHead(404, { 'content-type': 'text/plain; charset=utf-8' });
      res.end('not found');
      return;
    }
    if (url === null) {
      res.writeHead(404, { 'content-type': 'text/plain; charset=utf-8' });
      res.end('not found');
      return;
    }

    if (options.auth) {
      const failure = checkRequestAuth(req, url, options.auth);
      if (failure) {
        sendError(res, failure.status, failure.code, failure.message);
        return;
      }
    }

    const match = options.router.match(method, url.pathname);
    if (match) {
      const shouldAudit = options.onAudit !== undefined && match.mutating && !match.allowInReadOnly;
      const emitAudit = (status: number): void => {
        if (!shouldAudit) return;
        options.onAudit?.({
          method,
          path: url.pathname,
          status,
          user: readProxyUser(req, options.auth?.userHeader),
        });
      };

      if (options.readOnly === true && match.mutating && !match.allowInReadOnly) {
        sendError(res, 403, 'read_only', 'the server is running in read-only mode');
        emitAudit(403);
        return;
      }

      try {
        await match.handler(req, res, match.params, url);
        emitAudit(res.statusCode);
      } catch (error) {
        if (res.headersSent) {
          res.end();
          emitAudit(res.statusCode);
          return;
        }
        const mapped = mapErrorToApiError(error);
        sendError(res, mapped.status, mapped.code, mapped.message, mapped.details);
        emitAudit(mapped.status);
      }
      return;
    }

    // Never handed to the fallback, which would answer it with the SPA shell.
    if (url.pathname.startsWith('/api/')) {
      sendError(res, 404, 'not_found', `no route for ${method} ${url.pathname}`);
      return;
    }

    if (options.fallback && (await options.fallback(req, res, url))) return;

    res.writeHead(404, { 'content-type': 'text/plain; charset=utf-8' });
    res.end('not found');
  } catch (error) {
    if (res.headersSent) {
      res.end();
      return;
    }
    const mapped = mapErrorToApiError(error);
    sendError(res, mapped.status, mapped.code, mapped.message, mapped.details);
  }
}

export function createStudioServer(options: CreateServerOptions): http.Server {
  const policy = [
    "default-src 'self'",
    // Pin the splash and scrollbar scripts. The tarball test checks their hashes after Vite builds the HTML.
    "script-src 'self' 'sha256-Tofre0gM6a2qNEOkFtUpIxXYAMQMrnVYbk293hz3+uo=' 'sha256-lL7aWpABO6xUMruR2LmGNizOCHeIQBqhriEgwOSTH4s='",
    // The splash, Radix overlays and xterm renderer all use inline styles.
    "style-src 'self' 'unsafe-inline'",
    "object-src 'none'",
    "base-uri 'none'",
    "frame-ancestors 'none'",
  ].join('; ');

  return http.createServer((req, res) => {
    const liveReload = options.liveReloadOrigin?.(req.headers.host);
    const connections = liveReload === undefined ? "connect-src 'self'" : `connect-src 'self' ${liveReload}`;
    res.setHeader('content-security-policy', `${policy}; ${connections}`);
    // WebKit expects a report group. Leave it without an endpoint so violations stay in the browser.
    res.setHeader('content-security-policy-report-only', "require-trusted-types-for 'script'; report-to studio");
    res.setHeader('x-frame-options', 'DENY');
    res.setHeader('x-content-type-options', 'nosniff');
    res.setHeader('referrer-policy', 'no-referrer');
    void handleRequest(req, res, options);
  });
}

export type { Handler };
