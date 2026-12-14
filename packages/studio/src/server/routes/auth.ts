import {
  SESSION_TOKEN_HEADER,
  buildClearSessionCookieHeader,
  buildSessionCookieHeader,
  constantTimeEqual,
  isValidToken,
  readProxyUser,
  sessionCookieName,
  shouldUseSecureCookie,
  type AuthPolicy,
} from '../auth';
import { sendError, sendJson } from '../create-server';
import { readJsonBody } from '../json';
import type { Router } from '../router';

async function readSubmittedToken(req: Parameters<typeof readJsonBody>[0]): Promise<string | null> {
  const fromHeader = req.headers[SESSION_TOKEN_HEADER];
  if (typeof fromHeader === 'string' && fromHeader.length > 0) return fromHeader;

  const body = await readJsonBody(req);
  if (typeof body === 'object' && body !== null && 'token' in body) {
    const candidate = (body as { token?: unknown }).token;
    if (typeof candidate === 'string' && candidate.length > 0) return candidate;
  }
  return null;
}

/**
 * Session bootstrap and cookie exchange for the browser UI:
 * - `GET /api/auth/session` reports whether the caller already holds a valid session (cookie, token
 *   header, or `--auth proxy`) and the proxy-authenticated user when configured.
 * - `POST /api/auth/session` exchanges a presented session token for an `HttpOnly; SameSite=Strict`
 *   cookie (`Secure` on `https:` public URLs) so reloads, new tabs, and SSE streams work without
 *   putting secrets in Web Storage or query strings.
 * - `DELETE /api/auth/session` clears the session cookie.
 */
export function registerAuthRoutes(router: Router, policy: AuthPolicy): void {
  const authMode = policy.mode ?? 'token';
  const cookieName = sessionCookieName(policy);

  router.get('/api/auth/session', (req, res) => {
    res.setHeader('cache-control', 'no-store');
    if (authMode === 'proxy') {
      sendJson(res, 200, {
        authenticated: true,
        authMode: 'proxy',
        user: readProxyUser(req, policy.userHeader),
      });
      return;
    }

    sendJson(res, 200, {
      authenticated: isValidToken(req, policy.token, cookieName),
      authMode: 'token',
      user: null,
    });
  });

  router.post(
    '/api/auth/session',
    async (req, res) => {
      res.setHeader('cache-control', 'no-store');
      if (authMode === 'proxy') {
        sendJson(res, 200, {
          authenticated: true,
          authMode: 'proxy',
          user: readProxyUser(req, policy.userHeader),
        });
        return;
      }

      const presented = await readSubmittedToken(req);
      if (presented === null || !constantTimeEqual(presented, policy.token)) {
        sendError(res, 401, 'unauthorized', 'missing or invalid session token');
        return;
      }

      res.setHeader(
        'set-cookie',
        buildSessionCookieHeader(policy.token, {
          basePath: policy.basePath,
          secure: shouldUseSecureCookie(req, policy),
          cookieName,
        }),
      );
      sendJson(res, 200, { authenticated: true, authMode: 'token', user: null });
    },
    { allowInReadOnly: true },
  );

  router.delete(
    '/api/auth/session',
    (req, res) => {
      res.setHeader('cache-control', 'no-store');
      res.setHeader(
        'set-cookie',
        buildClearSessionCookieHeader({
          basePath: policy.basePath,
          secure: shouldUseSecureCookie(req, policy),
          cookieName,
        }),
      );
      sendJson(res, 200, { authenticated: false, authMode, user: null });
    },
    { allowInReadOnly: true },
  );
}
