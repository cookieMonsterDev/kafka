import { mkdtempSync, rmSync, writeFileSync } from 'node:fs';
import type { ServerResponse } from 'node:http';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';
// A real top-level import (not the dynamic `await import('./index')` the last test needs for
// `vi.resetModules()`), so parsing this module's dependency graph — which now reaches into
// `@cookiemonsterdev/kafka-core` and `@cookiemonsterdev/kafka-config` — happens during this file's
// import phase, not inside the first test's own timeout window.
import { startStudio } from './index';
import type { Runtime } from './runtime';
import { findFreePort } from './testing/free-port';
import { rawHttpRequest } from './testing/http-request';

function fakeRuntime(overrides: Partial<Runtime> = {}): {
  runtime: Runtime;
  stdout: ReturnType<typeof vi.fn<(chunk: string) => boolean>>;
  stderr: ReturnType<typeof vi.fn<(chunk: string) => boolean>>;
} {
  const stdout = vi.fn<(chunk: string) => boolean>(() => true);
  const stderr = vi.fn<(chunk: string) => boolean>(() => true);
  const runtime: Runtime = {
    argv: [],
    cwd: '/nonexistent-test-cwd',
    env: {},
    platform: 'linux',
    stdout: { write: stdout },
    stderr: { write: stderr },
    now: () => new Date(),
    exit: () => {
      throw new Error('exit() should not be called by startStudio');
    },
    signal: new AbortController().signal,
    ...overrides,
  };
  return { runtime, stdout, stderr };
}

describe('startStudio', () => {
  it('binds to a free port, serves the built shell, and exposes health/cluster routes', async () => {
    const { runtime, stdout } = fakeRuntime();

    const studio = await startStudio({ host: '127.0.0.1', port: await findFreePort(), browser: 'none' }, runtime);
    try {
      expect(studio.url).toBe(`http://127.0.0.1:${String(studio.port)}/`);
      expect(stdout).toHaveBeenCalledWith(expect.stringContaining(studio.url));
      expect(stdout).toHaveBeenCalledWith(expect.stringContaining(`#token=${studio.token}`));

      const authHeaders = { 'x-kafka-studio-token': studio.token };

      // No token at all — every protected route rejects it, not just some of them.
      const unauthenticated = await fetch(new URL('/api/health', studio.url));
      expect(unauthenticated.status).toBe(401);

      const health = await fetch(new URL('/api/health', studio.url), { headers: authHeaders });
      expect(health.status).toBe(200);

      const cluster = await fetch(new URL('/api/cluster', studio.url), { headers: authHeaders });
      await expect(cluster.json()).resolves.toEqual({ connected: false });

      const profiles = await fetch(new URL('/api/profiles', studio.url), { headers: authHeaders });
      await expect(profiles.json()).resolves.toEqual({ active: null, profiles: {} });

      // The shell itself needs no token — that would be circular, since it's what delivers the
      // token (via the URL hash) to the browser in the first place.
      const shell = await fetch(new URL('/', studio.url));
      expect(shell.status).toBe(200);
      expect(shell.headers.get('content-type')).toContain('text/html');
    } finally {
      await studio.stop();
    }
  });

  it('rejects mutating requests with 403 in --read-only mode, but still allows switching profiles', async () => {
    const { runtime } = fakeRuntime();

    const studio = await startStudio(
      { host: '127.0.0.1', port: await findFreePort(), browser: 'none', readOnly: true },
      runtime,
    );
    try {
      const authHeaders = { 'x-kafka-studio-token': studio.token, 'content-type': 'application/json' };

      const create = await fetch(new URL('/api/topics', studio.url), {
        method: 'POST',
        headers: authHeaders,
        body: JSON.stringify({ topic: 'orders' }),
      });
      expect(create.status).toBe(403);
      const body = (await create.json()) as { error: { code: string } };
      expect(body.error.code).toBe('read_only');

      const switchProfile = await fetch(new URL('/api/profiles/active', studio.url), {
        method: 'POST',
        headers: authHeaders,
        body: JSON.stringify({ profile: null }),
      });
      expect(switchProfile.status).toBe(200);
    } finally {
      await studio.stop();
    }
  });

  it('warns loudly on stderr when bound to a non-loopback host', async () => {
    const { runtime, stderr } = fakeRuntime();

    const host = '0.0.0.0';
    const studio = await startStudio({ host, port: await findFreePort(host), browser: 'none' }, runtime);
    try {
      expect(stderr).toHaveBeenCalledWith(expect.stringContaining('WARNING'));
    } finally {
      await studio.stop();
    }
  });

  it('does not attempt to open a browser when browser is "none"', async () => {
    const { runtime } = fakeRuntime();

    const studio = await startStudio({ port: await findFreePort(), browser: 'none' }, runtime);
    try {
      // No direct spy on the module-private spawn call; absence of a thrown/unhandled rejection
      // plus the explicit "none" contract (covered in server/open-browser.test.ts) is the check.
      expect(studio.port).toBeGreaterThan(0);
    } finally {
      await studio.stop();
    }
  });

  it('stop() ends open SSE streams instead of waiting for the client to hang up', async () => {
    const studio = await startStudio(
      { host: '127.0.0.1', port: await findFreePort(), browser: 'none' },
      fakeRuntime().runtime,
    );
    const client = new AbortController();
    try {
      const url = new URL('/api/events', studio.url);
      const request = {
        headers: { 'x-kafka-studio-token': studio.token },
        signal: client.signal,
      };
      const streams = await Promise.all([fetch(url, request), fetch(url, request)]);
      expect(streams.map((stream) => stream.status)).toEqual([200, 200]);

      const timedOut = new Promise<'timeout'>((resolve) => setTimeout(() => resolve('timeout'), 2_000).unref());
      await expect(Promise.race([studio.stop().then(() => 'stopped' as const), timedOut])).resolves.toBe('stopped');
    } finally {
      client.abort();
    }
  });

  it('requires an explicit port to be free, rather than silently picking another one', async () => {
    const first = await startStudio(
      { host: '127.0.0.1', port: await findFreePort(), browser: 'none' },
      fakeRuntime().runtime,
    );
    try {
      await expect(
        startStudio({ host: '127.0.0.1', port: first.port, browser: 'none' }, fakeRuntime().runtime),
      ).rejects.toThrow(`port ${String(first.port)} is already in use`);
    } finally {
      await first.stop();
    }
  });

  it('routes through vite middleware instead of static files when KAFKA_STUDIO_DEV=1', async () => {
    const middlewares = vi.fn((_req, res: ServerResponse, next: (error?: unknown) => void) => {
      res.writeHead(200, { 'content-type': 'text/html' });
      res.end('<html>dev</html>');
      next();
    });
    const close = vi.fn(async () => {});
    vi.doMock('vite', () => ({ createServer: vi.fn(async () => ({ middlewares, close })) }));
    vi.resetModules();

    const { startStudio } = await import('./index');
    const { runtime } = fakeRuntime({ env: { KAFKA_STUDIO_DEV: '1' } });
    const studio = await startStudio({ port: await findFreePort(), browser: 'none' }, runtime);
    try {
      const res = await fetch(new URL('/', studio.url));
      expect(middlewares).toHaveBeenCalled();
      expect(res.headers.get('content-security-policy')).toContain("connect-src 'self' ws://127.0.0.1:24678");
      await expect(res.text()).resolves.toBe('<html>dev</html>');
    } finally {
      await studio.stop();
      vi.doUnmock('vite');
      vi.resetModules();
    }
    expect(close).toHaveBeenCalledOnce();
  });

  describe('the "studio" config-file section', () => {
    let dir: string;

    beforeEach(() => {
      dir = mkdtempSync(join(tmpdir(), 'studio-index-'));
    });

    afterEach(() => {
      rmSync(dir, { recursive: true, force: true });
    });

    it('falls back to port/host/readOnly from the config file when no flag was given', async () => {
      const configPort = await findFreePort();
      writeFileSync(
        join(dir, 'kafka.config.json'),
        JSON.stringify({ studio: { port: configPort, host: '127.0.0.1', readOnly: true, openBrowser: false } }),
      );
      const { runtime } = fakeRuntime({ cwd: dir });

      const studio = await startStudio({}, runtime);
      try {
        expect(studio.port).toBe(configPort);
        expect(studio.host).toBe('127.0.0.1');
        const health = await fetch(new URL('/api/health', studio.url), {
          headers: { 'x-kafka-studio-token': studio.token },
        });
        await expect(health.json()).resolves.toMatchObject({ readOnly: true });
      } finally {
        await studio.stop();
      }
    });

    it('an explicit option always wins over the config file', async () => {
      // Never bound: the explicit port below wins.
      const ignoredConfigPort = 59_111;
      writeFileSync(join(dir, 'kafka.config.json'), JSON.stringify({ studio: { port: ignoredConfigPort } }));
      const { runtime } = fakeRuntime({ cwd: dir });

      const explicitPort = await findFreePort();
      const studio = await startStudio({ port: explicitPort, host: '127.0.0.1', browser: 'none' }, runtime);
      try {
        expect(studio.port).toBe(explicitPort);
      } finally {
        await studio.stop();
      }
    });
  });

  describe('tunnel and self-hosted deployments', () => {
    let dir: string;

    beforeEach(() => {
      dir = mkdtempSync(join(tmpdir(), 'studio-hosted-'));
    });

    afterEach(() => {
      rmSync(dir, { recursive: true, force: true });
    });

    it('accepts requests through an HTTPS reverse proxy with --public-url and sets a Secure cookie', async () => {
      const port = await findFreePort('0.0.0.0');
      const { runtime, stdout, stderr } = fakeRuntime({
        env: { KAFKA_STUDIO_TOKEN: 'stable-shared-token-1234567890' },
      });
      const studio = await startStudio(
        {
          host: '0.0.0.0',
          port,
          browser: 'none',
          publicUrls: ['https://kafka.example.com'],
        },
        runtime,
      );
      try {
        expect(studio.url).toBe('https://kafka.example.com/');
        // Configured tokens must never be printed to startup logs.
        const banner = stdout.mock.calls.map(([chunk]) => chunk).join('');
        expect(banner).toContain('https://kafka.example.com/');
        expect(banner).not.toContain('stable-shared-token-1234567890');
        expect(stderr).not.toHaveBeenCalledWith(expect.stringContaining('WARNING'));

        const bindBase = `http://127.0.0.1:${String(port)}`;
        // Unauthenticated health probe works regardless of Host header.
        const probe = await rawHttpRequest(bindBase, '/healthz', { headers: { host: '10.0.0.9:5757' } });
        expect(probe.status).toBe(200);
        expect(probe.json()).toEqual({ status: 'ok' });

        // Wrong Host is rejected with 403 even on 0.0.0.0.
        const badHost = await rawHttpRequest(bindBase, '/api/health', {
          headers: { host: 'evil.example:5757', 'x-kafka-studio-token': studio.token },
        });
        expect(badHost.status).toBe(403);

        // Exchange token for an HttpOnly Secure cookie using the proxy's Host and Origin.
        const proxyHeaders = { host: 'kafka.example.com', origin: 'https://kafka.example.com' };
        const sessionRes = await rawHttpRequest(bindBase, '/api/auth/session', {
          method: 'POST',
          headers: { ...proxyHeaders, 'x-kafka-studio-token': studio.token },
        });
        expect(sessionRes.status).toBe(200);
        const rawSetCookie = sessionRes.headers['set-cookie'];
        const setCookie = Array.isArray(rawSetCookie) ? (rawSetCookie[0] ?? '') : (rawSetCookie ?? '');
        expect(setCookie).toContain('HttpOnly');
        expect(setCookie).toContain('SameSite=Strict');
        expect(setCookie).toContain('Secure');

        const cookie = setCookie.split(';')[0] ?? '';
        const authedRead = await rawHttpRequest(bindBase, '/api/health', {
          headers: { ...proxyHeaders, cookie },
        });
        expect(authedRead.status).toBe(200);

        const authedWrite = await rawHttpRequest(bindBase, '/api/profiles/active', {
          method: 'POST',
          headers: { ...proxyHeaders, cookie, 'content-type': 'application/json' },
          body: JSON.stringify({ profile: null }),
        });
        expect(authedWrite.status).toBe(200);
      } finally {
        await studio.stop();
      }
    });

    it('keeps a session cookie valid across a restart when the token comes from --token-file', async () => {
      const tokenPath = join(dir, 'studio.token');
      writeFileSync(tokenPath, 'persisted-token-across-restarts\n');

      const sharedPort = await findFreePort();
      const first = await startStudio(
        { host: '127.0.0.1', port: sharedPort, browser: 'none', tokenFile: tokenPath },
        fakeRuntime().runtime,
      );
      let cookie = '';
      try {
        const res = await fetch(`${first.url}api/auth/session`, {
          method: 'POST',
          headers: { 'x-kafka-studio-token': 'persisted-token-across-restarts' },
        });
        expect(res.status).toBe(200);
        cookie = (res.headers.get('set-cookie') ?? '').split(';')[0] ?? '';
        expect(cookie).toContain(`kafka_studio_session_${String(sharedPort)}=`);
      } finally {
        await first.stop();
      }

      const second = await startStudio(
        { host: '127.0.0.1', port: sharedPort, browser: 'none', tokenFile: tokenPath },
        fakeRuntime().runtime,
      );
      try {
        const res = await fetch(`${second.url}api/health`, { headers: { cookie } });
        expect(res.status).toBe(200);
      } finally {
        await second.stop();
      }
    });

    it('supports --auth proxy with --user-header, refuses to start without --public-url, and warns on non-loopback bind', async () => {
      await expect(
        startStudio(
          { host: '0.0.0.0', port: await findFreePort(), browser: 'none', auth: 'proxy' },
          fakeRuntime().runtime,
        ),
      ).rejects.toThrow('--auth proxy requires --public-url');

      const port = await findFreePort('0.0.0.0');
      const { runtime, stderr } = fakeRuntime();
      const studio = await startStudio(
        {
          host: '0.0.0.0',
          port,
          browser: 'none',
          auth: 'proxy',
          userHeader: 'X-Forwarded-User',
          publicUrls: ['https://kafka.example.com'],
        },
        runtime,
      );
      try {
        expect(studio.token).toBe('');
        expect(stderr).toHaveBeenCalledWith(expect.stringContaining('WARNING: binding to 0.0.0.0 with --auth proxy'));
        const bindBase = `http://127.0.0.1:${String(port)}`;
        const session = await rawHttpRequest(bindBase, '/api/auth/session', {
          headers: { host: 'kafka.example.com', 'x-forwarded-user': 'alice@example.com' },
        });
        expect(session.status).toBe(200);
        expect(session.json()).toEqual({
          authenticated: true,
          authMode: 'proxy',
          user: 'alice@example.com',
        });

        const topicsHealth = await rawHttpRequest(bindBase, '/api/health', {
          headers: { host: 'kafka.example.com' },
        });
        expect(topicsHealth.status).toBe(200);
      } finally {
        await studio.stop();
      }
    });

    it('allows a higher-precedence --auth token flag to override lower-precedence proxy env settings', async () => {
      const port = await findFreePort();
      const { runtime } = fakeRuntime({
        env: {
          KAFKA_STUDIO_AUTH: 'proxy',
          KAFKA_STUDIO_USER_HEADER: 'X-Forwarded-User',
          KAFKA_STUDIO_PUBLIC_URL: 'https://kafka.example.com',
        },
      });
      const studio = await startStudio({ host: '127.0.0.1', port, browser: 'none', auth: 'token' }, runtime);
      try {
        expect(studio.token.length).toBeGreaterThan(0);
      } finally {
        await studio.stop();
      }
    });

    it('serves Studio under a path prefix derived from --public-url and respects flags > env > config precedence', async () => {
      const configPort = await findFreePort();
      writeFileSync(
        join(dir, 'kafka.config.json'),
        JSON.stringify({ studio: { port: configPort, readOnly: false, basePath: '/ignored' } }),
      );
      const envPort = await findFreePort();
      const { runtime } = fakeRuntime({
        cwd: dir,
        env: {
          KAFKA_STUDIO_PORT: String(envPort),
          KAFKA_STUDIO_READ_ONLY: 'true',
          KAFKA_STUDIO_PUBLIC_URL: 'https://tools.example.com/kafka/',
          KAFKA_STUDIO_BASE_PATH: '/kafka/',
        },
      });

      const studio = await startStudio({ browser: 'none' }, runtime);
      try {
        expect(studio.port).toBe(envPort);
        expect(studio.basePath).toBe('/kafka');
        expect(studio.url).toBe('https://tools.example.com/kafka/');

        const bindBase = `http://127.0.0.1:${String(envPort)}`;
        const probe = await fetch(`${bindBase}/healthz`);
        expect(probe.status).toBe(200);

        const redirect = await fetch(`${bindBase}/kafka`, { redirect: 'manual' });
        expect(redirect.status).toBe(302);
        expect(redirect.headers.get('location')).toBe('/kafka/');

        const health = await rawHttpRequest(bindBase, '/kafka/api/health', {
          headers: { host: 'tools.example.com', 'x-kafka-studio-token': studio.token },
        });
        expect(health.status).toBe(200);
        expect(health.json()).toMatchObject({ readOnly: true });
      } finally {
        await studio.stop();
      }
    });
  });
});
