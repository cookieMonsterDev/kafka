import type { IncomingMessage, ServerResponse } from 'node:http';
import type { AddressInfo } from 'node:net';
import { beforeEach, describe, expect, it, vi } from 'vitest';
import { findFreePort } from '../testing/free-port';
import { rawHttpRequest } from '../testing/http-request';
import { createStudioServer, sendError, sendJson } from './create-server';
import { Router } from './router';

async function withServer<T>(
  server: ReturnType<typeof createStudioServer>,
  run: (baseUrl: string) => Promise<T>,
): Promise<T> {
  await new Promise<void>((resolve) => server.listen(0, '127.0.0.1', resolve));
  const { port } = server.address() as AddressInfo;
  try {
    return await run(`http://127.0.0.1:${String(port)}`);
  } finally {
    server.closeAllConnections();
    await new Promise<void>((resolve) => server.close(() => resolve()));
  }
}

/** A fallback that answers every request with an HTML page, as the SPA fallback does. */
function htmlFallback() {
  return vi.fn((_req: IncomingMessage, res: ServerResponse) => {
    res.writeHead(200, { 'content-type': 'text/html' });
    res.end('<html></html>');
    return true;
  });
}

describe('createStudioServer', () => {
  let router: Router;

  beforeEach(() => {
    router = new Router();
  });

  it('sends the browser security policy on the shell, API responses and errors', async () => {
    router.get('/api/health', (_req, res) => sendJson(res, 200, { status: 'ok' }));
    const server = createStudioServer({ router, fallback: htmlFallback() });

    await withServer(server, async (baseUrl) => {
      for (const path of ['/', '/api/health', '/api/missing']) {
        const response = await fetch(new URL(path, baseUrl));
        const directives = response.headers.get('content-security-policy')?.split('; ');
        expect(directives).toEqual(
          expect.arrayContaining([
            "default-src 'self'",
            "style-src 'self' 'unsafe-inline'",
            "connect-src 'self'",
            "object-src 'none'",
            "base-uri 'none'",
            "frame-ancestors 'none'",
          ]),
        );
        expect(directives).not.toContain("require-trusted-types-for 'script'");
        expect(response.headers.get('content-security-policy-report-only')?.split('; ')).toContain(
          "require-trusted-types-for 'script'",
        );
        expect(response.headers.get('x-frame-options')).toBe('DENY');
        expect(response.headers.get('x-content-type-options')).toBe('nosniff');
        expect(response.headers.get('referrer-policy')).toBe('no-referrer');
      }
    });
  });

  it('dispatches a matched route', async () => {
    router.get('/api/health', (_req, res) => sendJson(res, 200, { status: 'ok' }));
    const server = createStudioServer({ router });

    await withServer(server, async (baseUrl) => {
      const res = await fetch(`${baseUrl}/api/health`);
      expect(res.status).toBe(200);
      await expect(res.json()).resolves.toEqual({ status: 'ok' });
    });
  });

  it('passes route params through', async () => {
    router.get('/api/topics/:name', (_req, res, params) => sendJson(res, 200, { name: params.name }));
    const server = createStudioServer({ router });

    await withServer(server, async (baseUrl) => {
      const res = await fetch(`${baseUrl}/api/topics/orders`);
      await expect(res.json()).resolves.toEqual({ name: 'orders' });
    });
  });

  it('returns a json error envelope for an unmatched /api/* route', async () => {
    const server = createStudioServer({ router });

    await withServer(server, async (baseUrl) => {
      const res = await fetch(`${baseUrl}/api/nope`);
      expect(res.status).toBe(404);
      const body = (await res.json()) as { error: { code: string } };
      expect(body.error.code).toBe('not_found');
    });
  });

  it('returns a plain 404 for an unmatched non-api route with no fallback', async () => {
    const server = createStudioServer({ router });

    await withServer(server, async (baseUrl) => {
      const res = await fetch(`${baseUrl}/nope`);
      expect(res.status).toBe(404);
      expect(res.headers.get('content-type')).toContain('text/plain');
    });
  });

  it('falls through to the fallback handler when the router does not match', async () => {
    const fallback = htmlFallback();
    const server = createStudioServer({ router, fallback });

    await withServer(server, async (baseUrl) => {
      const res = await fetch(`${baseUrl}/some/spa/route`);
      expect(res.status).toBe(200);
      expect(fallback).toHaveBeenCalledOnce();
    });
  });

  it.each(['/api/nope', '/api/topics.json'])('never hands an unmatched %s to the fallback', async (apiPath) => {
    const fallback = htmlFallback();
    const server = createStudioServer({ router, fallback });

    await withServer(server, async (baseUrl) => {
      const res = await fetch(`${baseUrl}${apiPath}`);
      expect(res.status).toBe(404);
      const body = (await res.json()) as { error: { code: string } };
      expect(body.error.code).toBe('not_found');
      expect(fallback).not.toHaveBeenCalled();
    });
  });

  it('turns a synchronous handler throw into a 500 error envelope', async () => {
    router.get('/api/boom', () => {
      throw new Error('kaboom');
    });
    const server = createStudioServer({ router });

    await withServer(server, async (baseUrl) => {
      const res = await fetch(`${baseUrl}/api/boom`);
      expect(res.status).toBe(500);
      const body = (await res.json()) as { error: { code: string; message: string } };
      expect(body.error).toEqual({ code: 'internal_error', message: 'kaboom' });
    });
  });

  it('turns a rejected async handler into a 500 error envelope', async () => {
    router.get('/api/boom-async', async () => {
      await Promise.resolve();
      throw new Error('async kaboom');
    });
    const server = createStudioServer({ router });

    await withServer(server, async (baseUrl) => {
      const res = await fetch(`${baseUrl}/api/boom-async`);
      expect(res.status).toBe(500);
      const body = (await res.json()) as { error: { code: string } };
      expect(body.error.code).toBe('internal_error');
    });
  });

  it('rejects a matched mutating route with 403 when readOnly is set', async () => {
    router.post('/api/topics', (_req, res) => sendJson(res, 200, { ok: true }));
    const server = createStudioServer({ router, readOnly: true });

    await withServer(server, async (baseUrl) => {
      const res = await fetch(`${baseUrl}/api/topics`, { method: 'POST' });
      expect(res.status).toBe(403);
      const body = (await res.json()) as { error: { code: string } };
      expect(body.error.code).toBe('read_only');
    });
  });

  it('still allows a route explicitly marked allowInReadOnly', async () => {
    router.post('/api/profiles/active', (_req, res) => sendJson(res, 200, { ok: true }), { allowInReadOnly: true });
    const server = createStudioServer({ router, readOnly: true });

    await withServer(server, async (baseUrl) => {
      const res = await fetch(`${baseUrl}/api/profiles/active`, { method: 'POST' });
      expect(res.status).toBe(200);
    });
  });

  it('leaves GET requests alone when readOnly is set', async () => {
    router.get('/api/topics', (_req, res) => sendJson(res, 200, { ok: true }));
    const server = createStudioServer({ router, readOnly: true });

    await withServer(server, async (baseUrl) => {
      const res = await fetch(`${baseUrl}/api/topics`);
      expect(res.status).toBe(200);
    });
  });

  it('applies the auth policy to /api/* before the router even matches', async () => {
    router.get('/api/health', (_req, res) => sendJson(res, 200, { ok: true }));
    // Not `withServer`'s port 0: the auth policy has to know the bound port before the request
    // arrives, so it has to be chosen before `listen()` too.
    const port = await findFreePort();
    const server = createStudioServer({ router, auth: { host: '127.0.0.1', port, token: 'secret' } });

    await new Promise<void>((resolve) => server.listen(port, '127.0.0.1', resolve));
    try {
      const unauthenticated = await fetch(`http://127.0.0.1:${String(port)}/api/health`);
      expect(unauthenticated.status).toBe(401);
      expect(unauthenticated.headers.get('x-frame-options')).toBe('DENY');

      const authenticated = await fetch(`http://127.0.0.1:${String(port)}/api/health`, {
        headers: { 'x-kafka-studio-token': 'secret' },
      });
      expect(authenticated.status).toBe(200);
    } finally {
      server.closeAllConnections();
      await new Promise<void>((resolve) => server.close(() => resolve()));
    }
  });

  it('never applies the auth policy to non-API routes', async () => {
    const fallback = htmlFallback();
    const server = createStudioServer({ router, fallback, auth: { host: '127.0.0.1', port: 0, token: 'secret' } });

    await withServer(server, async (baseUrl) => {
      const res = await fetch(`${baseUrl}/`);
      expect(res.status).toBe(200);
    });
  });

  it('strips basePath, redirects the bare prefix, and keeps /healthz reachable at root and under basePath', async () => {
    router.get('/healthz', (_req, res) => sendJson(res, 200, { status: 'ok' }));
    router.get('/api/health', (_req, res) => sendJson(res, 200, { status: 'ok' }));
    const fallback = htmlFallback();
    const server = createStudioServer({ router, fallback, basePath: '/kafka' });

    await withServer(server, async (baseUrl) => {
      const rootProbe = await fetch(`${baseUrl}/healthz`);
      expect(rootProbe.status).toBe(200);
      await expect(rootProbe.json()).resolves.toEqual({ status: 'ok' });

      const prefixedProbe = await fetch(`${baseUrl}/kafka/healthz`);
      expect(prefixedProbe.status).toBe(200);

      const redirect = await fetch(`${baseUrl}/kafka?tab=topics`, { redirect: 'manual' });
      expect(redirect.status).toBe(302);
      expect(redirect.headers.get('location')).toBe('/kafka/?tab=topics');

      const api = await fetch(`${baseUrl}/kafka/api/health`);
      expect(api.status).toBe(200);

      const outside = await fetch(`${baseUrl}/other`);
      expect(outside.status).toBe(404);
    });
  });

  it('audits mutating routes including handler errors and read-only rejections with the sanitized proxy user header', async () => {
    const audited: unknown[] = [];
    router.post('/api/topics', (_req, res) => sendJson(res, 201, { topic: 'orders' }));
    router.delete('/api/topics/:name', () => {
      throw new Error('broker down');
    });
    router.get('/api/topics', (_req, res) => sendJson(res, 200, { topics: [] }));
    const server = createStudioServer({
      router,
      auth: { host: '0.0.0.0', port: 5757, mode: 'proxy', token: '', userHeader: 'X-Forwarded-User' },
      onAudit: (entry) => audited.push(entry),
    });

    await withServer(server, async (baseUrl) => {
      await rawHttpRequest(baseUrl, '/api/topics', { headers: { host: '127.0.0.1:5757' } });
      const created = await rawHttpRequest(baseUrl, '/api/topics', {
        method: 'POST',
        headers: { host: '127.0.0.1:5757', 'x-forwarded-user': 'alice@example.com' },
      });
      expect(created.status).toBe(201);
      const failed = await rawHttpRequest(baseUrl, '/api/topics/orders', {
        method: 'DELETE',
        headers: { host: '127.0.0.1:5757', 'x-forwarded-user': 'bob@example.com' },
      });
      expect(failed.status).toBe(500);
      expect(audited).toEqual([
        { method: 'POST', path: '/api/topics', status: 201, user: 'alice@example.com' },
        { method: 'DELETE', path: '/api/topics/orders', status: 500, user: 'bob@example.com' },
      ]);
    });

    const readOnlyAudited: unknown[] = [];
    const readOnlyServer = createStudioServer({
      router,
      readOnly: true,
      auth: { host: '0.0.0.0', port: 5757, mode: 'proxy', token: '', userHeader: 'X-Forwarded-User' },
      onAudit: (entry) => readOnlyAudited.push(entry),
    });
    await withServer(readOnlyServer, async (baseUrl) => {
      const blocked = await rawHttpRequest(baseUrl, '/api/topics', {
        method: 'POST',
        headers: { host: '127.0.0.1:5757', 'x-forwarded-user': 'carol@example.com' },
      });
      expect(blocked.status).toBe(403);
      expect(readOnlyAudited).toEqual([
        { method: 'POST', path: '/api/topics', status: 403, user: 'carol@example.com' },
      ]);
    });
  });
});

describe('sendError', () => {
  it('omits details when not given', () => {
    const write = vi.fn();
    const res = { writeHead: vi.fn(), end: write } as unknown as ServerResponse;
    sendError(res, 400, 'bad_request', 'nope');
    expect(write).toHaveBeenCalledWith(JSON.stringify({ error: { code: 'bad_request', message: 'nope' } }));
  });

  it('includes details when given', () => {
    const write = vi.fn();
    const res = { writeHead: vi.fn(), end: write } as unknown as ServerResponse;
    sendError(res, 400, 'bad_request', 'nope', { field: 'name' });
    expect(write).toHaveBeenCalledWith(
      JSON.stringify({ error: { code: 'bad_request', message: 'nope', details: { field: 'name' } } }),
    );
  });
});
