import type { AddressInfo } from 'node:net';
import { describe, expect, it } from 'vitest';
import { rawHttpRequest } from '../../testing/http-request';
import { SESSION_COOKIE_NAME, parsePublicUrl, type AuthPolicy } from '../auth';
import { createStudioServer } from '../create-server';
import { Router } from '../router';
import { registerAuthRoutes } from './auth';

async function withServer<T>(
  policy: AuthPolicy,
  options: { readonly readOnly?: boolean; readonly basePath?: string },
  run: (baseUrl: string) => Promise<T>,
): Promise<T> {
  const router = new Router();
  registerAuthRoutes(router, policy);
  const server = createStudioServer({
    router,
    auth: policy,
    readOnly: options.readOnly,
    basePath: options.basePath,
  });
  await new Promise<void>((resolve) => server.listen(0, '127.0.0.1', resolve));
  const { port } = server.address() as AddressInfo;
  try {
    return await run(`http://127.0.0.1:${String(port)}`);
  } finally {
    server.closeAllConnections();
    await new Promise<void>((resolve) => server.close(() => resolve()));
  }
}

function firstSetCookie(headers: Record<string, string | string[] | undefined>): string {
  const value = headers['set-cookie'];
  if (Array.isArray(value)) return value[0] ?? '';
  return value ?? '';
}

describe('registerAuthRoutes', () => {
  it('exchanges a valid token for an HttpOnly SameSite=Strict cookie even in read-only mode', async () => {
    const policy: AuthPolicy = {
      mode: 'token',
      host: '0.0.0.0',
      port: 5757,
      token: 'super-secret-token-value',
      basePath: '/kafka',
      publicUrls: [parsePublicUrl('https://kafka.example.com/kafka/')],
    };

    await withServer(policy, { readOnly: true, basePath: '/kafka' }, async (baseUrl) => {
      const headers = { host: 'kafka.example.com', origin: 'https://kafka.example.com' };

      const before = await rawHttpRequest(baseUrl, '/kafka/api/auth/session', { headers });
      expect(before.status).toBe(200);
      expect(before.headers['cache-control']).toBe('no-store');
      expect(before.json()).toEqual({ authenticated: false, authMode: 'token', user: null });

      const rejected = await rawHttpRequest(baseUrl, '/kafka/api/auth/session', {
        method: 'POST',
        headers: { ...headers, 'content-type': 'application/json' },
        body: JSON.stringify({ token: 'wrong' }),
      });
      expect(rejected.status).toBe(401);

      const exchanged = await rawHttpRequest(baseUrl, '/kafka/api/auth/session', {
        method: 'POST',
        headers: { ...headers, 'x-kafka-studio-token': policy.token },
      });
      expect(exchanged.status).toBe(200);
      const setCookie = firstSetCookie(exchanged.headers);
      expect(setCookie).toContain(`${SESSION_COOKIE_NAME}=`);
      expect(setCookie).toContain('HttpOnly');
      expect(setCookie).toContain('SameSite=Strict');
      expect(setCookie).toContain('Path=/kafka');
      expect(setCookie).toContain('Secure');

      const cookiePair = setCookie.split(';')[0] ?? '';
      const after = await rawHttpRequest(baseUrl, '/kafka/api/auth/session', {
        headers: { ...headers, cookie: cookiePair },
      });
      expect(after.json()).toEqual({ authenticated: true, authMode: 'token', user: null });

      const cleared = await rawHttpRequest(baseUrl, '/kafka/api/auth/session', {
        method: 'DELETE',
        headers,
      });
      expect(cleared.status).toBe(200);
      expect(firstSetCookie(cleared.headers)).toContain('Max-Age=0');
    });
  });

  it('reports proxy mode and the configured user header without requiring a token', async () => {
    const policy: AuthPolicy = {
      mode: 'proxy',
      host: '0.0.0.0',
      port: 5757,
      token: '',
      publicUrls: [parsePublicUrl('https://kafka.example.com')],
      userHeader: 'X-Forwarded-User',
    };

    await withServer(policy, {}, async (baseUrl) => {
      const res = await rawHttpRequest(baseUrl, '/api/auth/session', {
        headers: { host: 'kafka.example.com', 'x-forwarded-user': 'alice@example.com' },
      });
      expect(res.status).toBe(200);
      expect(res.json()).toEqual({
        authenticated: true,
        authMode: 'proxy',
        user: 'alice@example.com',
      });
    });
  });
});
