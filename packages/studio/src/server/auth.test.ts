import { describe, expect, it } from 'vitest';
import {
  SESSION_COOKIE_NAME,
  buildClearSessionCookieHeader,
  buildSessionCookieHeader,
  checkRequestAuth,
  deriveSessionCookieValue,
  generateSessionToken,
  hostSecurityWarning,
  isAllowedHostHeader,
  isAllowedOriginHeader,
  isLoopbackHost,
  isValidToken,
  normalizeBasePath,
  parseCookieHeader,
  parsePublicUrl,
  parseUserHeaderName,
  readProxyUser,
  requiresAuth,
  sessionCookieName,
  shouldUseSecureCookie,
  validateSessionToken,
  withSessionTokenHash,
} from './auth';

const POLICY = { host: '127.0.0.1', port: 5757, token: 'a'.repeat(64) };

function req(headers: Record<string, string | undefined>): { headers: Record<string, string | undefined> } {
  return { headers };
}

describe('generateSessionToken', () => {
  it('generates a long, url-safe, unique token each call', () => {
    const a = generateSessionToken();
    const b = generateSessionToken();
    expect(a).not.toBe(b);
    expect(a).toMatch(/^[0-9a-f]{64}$/);
  });
});

describe('normalizeBasePath', () => {
  it('normalizes root and subpath prefixes', () => {
    expect(normalizeBasePath('')).toBe('');
    expect(normalizeBasePath('/')).toBe('');
    expect(normalizeBasePath('/kafka')).toBe('/kafka');
    expect(normalizeBasePath('/kafka/')).toBe('/kafka');
    expect(normalizeBasePath('/tools/kafka/')).toBe('/tools/kafka');
  });

  it('rejects relative, traversal, duplicate-slash, and query/hash paths', () => {
    expect(() => normalizeBasePath('kafka')).toThrow(/must start with/);
    expect(() => normalizeBasePath('/kafka/../admin')).toThrow(/\.\./);
    expect(() => normalizeBasePath('/kafka//studio')).toThrow(/\/\//);
    expect(() => normalizeBasePath('/kafka?a=1')).toThrow(/unsupported/);
    expect(() => normalizeBasePath('/kafka#frag')).toThrow(/unsupported/);
    expect(() => normalizeBasePath('/kafka&whoami')).toThrow(/unsupported/);
  });
});

describe('parsePublicUrl', () => {
  it('parses http and https URLs with default ports, explicit ports, and path prefixes', () => {
    expect(parsePublicUrl('https://kafka.example.com')).toMatchObject({
      protocol: 'https:',
      hostname: 'kafka.example.com',
      port: 443,
      basePath: '',
      origin: 'https://kafka.example.com',
    });
    expect(parsePublicUrl('http://localhost:15790')).toMatchObject({
      protocol: 'http:',
      hostname: 'localhost',
      port: 15790,
      basePath: '',
    });
    expect(parsePublicUrl('https://tools.example.com/kafka/')).toMatchObject({
      protocol: 'https:',
      hostname: 'tools.example.com',
      port: 443,
      basePath: '/kafka',
      origin: 'https://tools.example.com',
    });
  });

  it('rejects non-http(s) URLs, credentials, queries, and hashes', () => {
    expect(() => parsePublicUrl('ftp://example.com')).toThrow(/http: or https:/);
    expect(() => parsePublicUrl('https://user:pass@example.com')).toThrow(/credentials/);
    expect(() => parsePublicUrl('https://example.com/?a=1')).toThrow(/query string or hash/);
    expect(() => parsePublicUrl('https://example.com/#token=1')).toThrow(/query string or hash/);
    expect(() => parsePublicUrl('not-a-url')).toThrow(/invalid public URL/);
  });
});

describe('parseUserHeaderName and readProxyUser', () => {
  it('validates HTTP header names', () => {
    expect(parseUserHeaderName('X-Forwarded-User')).toBe('X-Forwarded-User');
    expect(() => parseUserHeaderName('bad header')).toThrow(/invalid user header/);
    expect(() => parseUserHeaderName('')).toThrow(/invalid user header/);
  });

  it('reads and sanitizes the configured proxy user header', () => {
    expect(readProxyUser(req({ 'x-forwarded-user': ' alice@example.com ' }), 'X-Forwarded-User')).toBe(
      'alice@example.com',
    );
    expect(readProxyUser(req({ 'x-forwarded-user': 'alice\r\ninjected' }), 'X-Forwarded-User')).toBe('aliceinjected');
    expect(readProxyUser(req({}), 'X-Forwarded-User')).toBeNull();
    expect(readProxyUser(req({ 'x-forwarded-user': 'alice' }), undefined)).toBeNull();
  });
});

describe('validateSessionToken', () => {
  it('accepts arbitrary printable tokens and rejects empty or control-char values', () => {
    expect(validateSessionToken('s3cr3t;with=chars', 'test')).toBe('s3cr3t;with=chars');
    expect(() => validateSessionToken('', 'test')).toThrow(/must not be empty/);
    expect(() => validateSessionToken('bad\ntoken', 'test')).toThrow(/control characters/);
  });
});

describe('requiresAuth', () => {
  it('protects /api/* and the runtime bootstrap file', () => {
    expect(requiresAuth('/api/topics')).toBe(true);
    expect(requiresAuth('/__studio_runtime.json')).toBe(true);
  });

  it('leaves static assets and /healthz unprotected', () => {
    expect(requiresAuth('/')).toBe(false);
    expect(requiresAuth('/assets/main.js')).toBe(false);
    expect(requiresAuth('/healthz')).toBe(false);
  });
});

describe('isAllowedHostHeader', () => {
  it('accepts the exact bound host and port', () => {
    expect(isAllowedHostHeader('127.0.0.1:5757', POLICY)).toBe(true);
  });

  it('rejects a mismatched hostname — the DNS-rebinding shape this exists to catch', () => {
    expect(isAllowedHostHeader('evil.example:5757', POLICY)).toBe(false);
  });

  it('rejects a mismatched port', () => {
    expect(isAllowedHostHeader('127.0.0.1:9999', POLICY)).toBe(false);
  });

  it('treats loopback aliases as equivalent when bound to a loopback address', () => {
    expect(isAllowedHostHeader('localhost:5757', POLICY)).toBe(true);
  });

  it('rejects a missing or malformed Host header', () => {
    expect(isAllowedHostHeader(undefined, POLICY)).toBe(false);
    expect(isAllowedHostHeader('127.0.0.1:abc', POLICY)).toBe(false);
  });

  it('accepts any hostname when bound to all interfaces without publicUrls', () => {
    expect(isAllowedHostHeader('192.168.1.20:5757', { host: '0.0.0.0', port: 5757 })).toBe(true);
  });

  it('checks Host against configured publicUrls (tunnels, HTTP/80, HTTPS/443, Codespaces)', () => {
    const tunnelPolicy = { host: '127.0.0.1', port: 5757, publicUrls: [parsePublicUrl('http://localhost:15790')] };
    expect(isAllowedHostHeader('localhost:15790', tunnelPolicy)).toBe(true);
    expect(isAllowedHostHeader('127.0.0.1:15790', tunnelPolicy)).toBe(true);
    expect(isAllowedHostHeader('localhost:5757', tunnelPolicy)).toBe(false);

    const httpsPolicy = {
      host: '0.0.0.0',
      port: 5757,
      publicUrls: [parsePublicUrl('https://kafka.example.com'), parsePublicUrl('https://my-space-5757.app.github.dev')],
    };
    expect(isAllowedHostHeader('kafka.example.com', httpsPolicy)).toBe(true);
    expect(isAllowedHostHeader('kafka.example.com:443', httpsPolicy)).toBe(true);
    expect(isAllowedHostHeader('my-space-5757.app.github.dev', httpsPolicy)).toBe(true);
    expect(isAllowedHostHeader('kafka.example.com:80', httpsPolicy)).toBe(false);
    // Even with host 0.0.0.0, DNS rebinding is rejected once publicUrls is configured.
    expect(isAllowedHostHeader('evil.example:5757', httpsPolicy)).toBe(false);
  });
});

describe('isAllowedOriginHeader', () => {
  it('tolerates an absent Origin — same-origin requests often omit it', () => {
    expect(isAllowedOriginHeader(undefined, POLICY)).toBe(true);
  });

  it('accepts a matching Origin', () => {
    expect(isAllowedOriginHeader('http://127.0.0.1:5757', POLICY)).toBe(true);
  });

  it('rejects a present but foreign Origin', () => {
    expect(isAllowedOriginHeader('http://evil.example', POLICY)).toBe(false);
  });

  it('rejects a malformed Origin', () => {
    expect(isAllowedOriginHeader('not a url', POLICY)).toBe(false);
  });

  it('checks scheme, host, and port against configured publicUrls', () => {
    const httpsPolicy = { host: '0.0.0.0', port: 5757, publicUrls: [parsePublicUrl('https://kafka.example.com')] };
    expect(isAllowedOriginHeader('https://kafka.example.com', httpsPolicy)).toBe(true);
    expect(isAllowedOriginHeader('http://kafka.example.com', httpsPolicy)).toBe(false);
    expect(isAllowedOriginHeader('https://evil.example', httpsPolicy)).toBe(false);
  });
});

describe('session cookie helpers', () => {
  it('builds HttpOnly SameSite=Strict cookies with base path and optional Secure flag', () => {
    const httpCookie = buildSessionCookieHeader(POLICY.token, { basePath: '', secure: false });
    expect(httpCookie).toContain(`${SESSION_COOKIE_NAME}=${deriveSessionCookieValue(POLICY.token)}`);
    expect(httpCookie).toContain('HttpOnly');
    expect(httpCookie).toContain('SameSite=Strict');
    expect(httpCookie).toContain('Path=/');
    expect(httpCookie).not.toContain('Secure');

    const httpsSubpathCookie = buildSessionCookieHeader(POLICY.token, { basePath: '/kafka', secure: true });
    expect(httpsSubpathCookie).toContain('Path=/kafka');
    expect(httpsSubpathCookie).toContain('Secure');

    const cleared = buildClearSessionCookieHeader({ basePath: '/kafka', secure: true });
    expect(cleared).toContain('Max-Age=0');
    expect(cleared).toContain('Path=/kafka');
    expect(cleared).toContain('Secure');
  });

  it('sets Secure only for https public URLs', () => {
    const mixedPolicy = {
      host: '0.0.0.0',
      port: 5757,
      publicUrls: [parsePublicUrl('https://kafka.example.com'), parsePublicUrl('http://localhost:15790')],
    };
    expect(shouldUseSecureCookie(req({ host: 'kafka.example.com' }), mixedPolicy)).toBe(true);
    expect(shouldUseSecureCookie(req({ host: 'localhost:15790' }), mixedPolicy)).toBe(false);
    expect(shouldUseSecureCookie(req({ host: '127.0.0.1:5757' }), POLICY)).toBe(false);
  });

  it('scopes the cookie name to non-default ports so sibling local instances do not collide', () => {
    expect(sessionCookieName({ host: '127.0.0.1', port: 5757 })).toBe(`${SESSION_COOKIE_NAME}_5757`);
    expect(sessionCookieName({ host: '127.0.0.1', port: 5758 })).toBe(`${SESSION_COOKIE_NAME}_5758`);
    expect(
      sessionCookieName({ host: '127.0.0.1', port: 5757, publicUrls: [parsePublicUrl('http://localhost:15790')] }),
    ).toBe(`${SESSION_COOKIE_NAME}_15790`);
    expect(
      sessionCookieName({ host: '0.0.0.0', port: 5757, publicUrls: [parsePublicUrl('https://kafka.example.com')] }),
    ).toBe(SESSION_COOKIE_NAME);
  });

  it('parses cookies by name', () => {
    expect(parseCookieHeader('other=1; kafka_studio_session=abc; x=2', SESSION_COOKIE_NAME)).toBe('abc');
    expect(parseCookieHeader('other=1', SESSION_COOKIE_NAME)).toBeNull();
  });
});

describe('isValidToken', () => {
  it('accepts the token from the header', () => {
    expect(isValidToken(req({ 'x-kafka-studio-token': POLICY.token }), POLICY.token)).toBe(true);
  });

  it('accepts the derived session cookie', () => {
    const cookie = `${SESSION_COOKIE_NAME}=${deriveSessionCookieValue(POLICY.token)}`;
    expect(isValidToken(req({ cookie }), POLICY.token)).toBe(true);
  });

  it('rejects a token presented only in the query string', () => {
    expect(isValidToken(req({}), POLICY.token)).toBe(false);
  });

  it('rejects a wrong token or cookie', () => {
    expect(isValidToken(req({ 'x-kafka-studio-token': 'wrong' }), POLICY.token)).toBe(false);
    expect(isValidToken(req({ cookie: `${SESSION_COOKIE_NAME}=wrong` }), POLICY.token)).toBe(false);
  });

  it('rejects a missing token', () => {
    expect(isValidToken(req({}), POLICY.token)).toBe(false);
  });
});

describe('checkRequestAuth', () => {
  it('passes through routes that do not require auth, including /healthz with any Host', () => {
    expect(checkRequestAuth(req({}), new URL('http://x/'), POLICY)).toBeNull();
    expect(checkRequestAuth(req({ host: '10.0.0.5:5757' }), new URL('http://x/healthz'), POLICY)).toBeNull();
  });

  it('rejects a protected route with a forbidden host before even checking the token', () => {
    const result = checkRequestAuth(req({ host: 'evil.example:5757' }), new URL('http://x/api/health'), POLICY);
    expect(result).toMatchObject({ status: 403, code: 'forbidden_origin' });
  });

  it('rejects cross-site and same-site Sec-Fetch-Site requests', () => {
    for (const fetchSite of ['cross-site', 'same-site']) {
      const result = checkRequestAuth(
        req({ host: '127.0.0.1:5757', 'sec-fetch-site': fetchSite, 'x-kafka-studio-token': POLICY.token }),
        new URL('http://x/api/health'),
        POLICY,
      );
      expect(result).toMatchObject({ status: 403, code: 'forbidden_origin' });
    }
  });

  it('rejects mismatched Host and Origin across multiple public URLs', () => {
    const multiPolicy = {
      ...POLICY,
      publicUrls: [parsePublicUrl('https://a.example.com'), parsePublicUrl('https://b.example.com')],
    };
    const result = checkRequestAuth(
      req({ host: 'a.example.com', origin: 'https://b.example.com', 'x-kafka-studio-token': POLICY.token }),
      new URL('http://x/api/topics'),
      multiPolicy,
    );
    expect(result).toMatchObject({ status: 403, code: 'forbidden_origin' });
  });

  it('rejects a protected route with a missing token', () => {
    const result = checkRequestAuth(req({ host: '127.0.0.1:5757' }), new URL('http://x/api/health'), POLICY);
    expect(result).toMatchObject({ status: 401, code: 'unauthorized' });
  });

  it('allows /api/auth/session once Host and Origin pass so the route can handle token exchange', () => {
    expect(checkRequestAuth(req({ host: '127.0.0.1:5757' }), new URL('http://x/api/auth/session'), POLICY)).toBeNull();
    expect(
      checkRequestAuth(req({ host: 'evil.example:5757' }), new URL('http://x/api/auth/session'), POLICY),
    ).toMatchObject({ status: 403, code: 'forbidden_origin' });
  });

  it('allows a protected route with the right host and token or port-scoped cookie', () => {
    expect(
      checkRequestAuth(
        req({ host: '127.0.0.1:5757', 'x-kafka-studio-token': POLICY.token }),
        new URL('http://x/api/health'),
        POLICY,
      ),
    ).toBeNull();
    expect(
      checkRequestAuth(
        req({
          host: '127.0.0.1:5757',
          cookie: `${sessionCookieName(POLICY)}=${deriveSessionCookieValue(POLICY.token)}`,
        }),
        new URL('http://x/api/health'),
        POLICY,
      ),
    ).toBeNull();
    // Query-string tokens are never accepted.
    expect(
      checkRequestAuth(req({ host: '127.0.0.1:5757' }), new URL(`http://x/api/events?token=${POLICY.token}`), POLICY),
    ).toMatchObject({ status: 401, code: 'unauthorized' });
  });

  it('skips token checks in proxy mode while still enforcing Host and Origin', () => {
    const proxyPolicy = {
      mode: 'proxy' as const,
      host: '0.0.0.0',
      port: 5757,
      token: '',
      publicUrls: [parsePublicUrl('https://kafka.example.com')],
    };
    expect(
      checkRequestAuth(
        req({ host: 'kafka.example.com', origin: 'https://kafka.example.com' }),
        new URL('http://x/api/topics'),
        proxyPolicy,
      ),
    ).toBeNull();
    expect(checkRequestAuth(req({ host: 'evil.example' }), new URL('http://x/api/topics'), proxyPolicy)).toMatchObject({
      status: 403,
      code: 'forbidden_origin',
    });
  });
});

describe('withSessionTokenHash', () => {
  it('appends the token as a URL-encoded hash fragment', () => {
    expect(withSessionTokenHash('http://127.0.0.1:5757/', 'abc 123')).toBe('http://127.0.0.1:5757/#token=abc%20123');
  });
});

describe('hostSecurityWarning', () => {
  it('is silent for loopback hosts and when publicUrl is configured', () => {
    expect(hostSecurityWarning('127.0.0.1')).toBeNull();
    expect(hostSecurityWarning('localhost')).toBeNull();
    expect(hostSecurityWarning('0.0.0.0', { hasPublicUrl: true })).toBeNull();
  });

  it('warns for non-loopback hosts without publicUrl and always warns in proxy mode on non-loopback', () => {
    expect(hostSecurityWarning('0.0.0.0')).toMatch(/WARNING/);
    expect(hostSecurityWarning('0.0.0.0', { hasPublicUrl: true, authMode: 'proxy' })).toMatch(/WARNING.*--auth proxy/);
    expect(hostSecurityWarning('127.0.0.1', { hasPublicUrl: true, authMode: 'proxy' })).toBeNull();
    expect(isLoopbackHost('0.0.0.0')).toBe(false);
  });
});
