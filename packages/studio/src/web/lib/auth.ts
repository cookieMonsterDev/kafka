import { apiUrl } from './base-path';

const TOKEN_HEADER = 'x-kafka-studio-token';

export type SessionStatus = 'checking' | 'authenticated' | 'unauthenticated';
export type AuthMode = 'token' | 'proxy';

export interface SessionSnapshot {
  readonly status: SessionStatus;
  readonly authMode: AuthMode;
  readonly user: string | null;
  readonly errorCode: string | null;
  readonly errorMessage: string | null;
}

interface SessionResponse {
  readonly authenticated?: boolean;
  readonly authMode?: AuthMode;
  readonly user?: string | null;
}

interface ErrorEnvelope {
  readonly error?: { readonly code?: string; readonly message?: string };
}

/** Pulls `token=…` out of a URL hash fragment (e.g. `#token=abc123`). Pure — no DOM access, so it's unit-testable without a browser. */
export function parseTokenFromHash(hash: string): string | null {
  const params = new URLSearchParams(hash.startsWith('#') ? hash.slice(1) : hash);
  return params.get('token');
}

/**
 * Runs once, at module load, in a real browser: reads `#token=…` from the opened URL's hash and
 * immediately strips it from the visible URL before any navigation or request runs. The token is
 * exchanged once for an `HttpOnly; SameSite=Strict` cookie via `POST /api/auth/session` and then
 * discarded from JavaScript memory.
 */
function takeTokenFromLocation(): string | null {
  if (typeof window === 'undefined') return null;

  const fromHash = parseTokenFromHash(window.location.hash);
  if (fromHash === null) return null;

  const url = new URL(window.location.href);
  url.hash = '';
  window.history.replaceState(null, '', url.toString());
  return fromHash;
}

let pendingHashToken: string | null = takeTokenFromLocation();
let sessionSnapshot: SessionSnapshot =
  typeof window === 'undefined'
    ? { status: 'unauthenticated', authMode: 'token', user: null, errorCode: null, errorMessage: null }
    : { status: 'checking', authMode: 'token', user: null, errorCode: null, errorMessage: null };
let bootstrapPromise: Promise<void> | null = null;
const sessionListeners = new Set<() => void>();

function updateSession(next: SessionSnapshot): void {
  if (
    sessionSnapshot.status === next.status &&
    sessionSnapshot.authMode === next.authMode &&
    sessionSnapshot.user === next.user &&
    sessionSnapshot.errorCode === next.errorCode &&
    sessionSnapshot.errorMessage === next.errorMessage
  ) {
    return;
  }
  sessionSnapshot = next;
  for (const listener of sessionListeners) listener();
}

export function getSessionSnapshot(): SessionSnapshot {
  return sessionSnapshot;
}

export function isSessionExpired(): boolean {
  return sessionSnapshot.status === 'unauthenticated';
}

export function subscribeToSession(listener: () => void): () => void {
  sessionListeners.add(listener);
  return () => sessionListeners.delete(listener);
}

export function rejectSession(): void {
  updateSession({
    status: 'unauthenticated',
    authMode: sessionSnapshot.authMode,
    user: null,
    errorCode: null,
    errorMessage: null,
  });
}

/**
 * Bootstraps the browser session once: exchanges a `#token=` hash fragment for an `HttpOnly`
 * session cookie, or checks whether the browser already holds a valid cookie / proxy session.
 */
export function bootstrapSession(): Promise<void> {
  if (bootstrapPromise !== null) return bootstrapPromise;
  if (typeof window === 'undefined') return Promise.resolve();

  const token = pendingHashToken;
  pendingHashToken = null;

  bootstrapPromise = (async () => {
    try {
      const res =
        token !== null
          ? await fetch(apiUrl('/api/auth/session'), {
              method: 'POST',
              headers: { [TOKEN_HEADER]: token },
            })
          : await fetch(apiUrl('/api/auth/session'));
      if (!res.ok) {
        const envelope = (await res.json().catch(() => null)) as ErrorEnvelope | null;
        updateSession({
          status: 'unauthenticated',
          authMode: 'token',
          user: null,
          errorCode: envelope?.error?.code ?? (res.status === 403 ? 'forbidden_origin' : null),
          errorMessage: envelope?.error?.message ?? null,
        });
        return;
      }
      const body = (await res.json()) as SessionResponse;
      const authMode: AuthMode = body.authMode === 'proxy' ? 'proxy' : 'token';
      const user = typeof body.user === 'string' && body.user.length > 0 ? body.user : null;
      updateSession({
        status: body.authenticated === true ? 'authenticated' : 'unauthenticated',
        authMode,
        user,
        errorCode: null,
        errorMessage: null,
      });
    } catch {
      updateSession({
        status: 'unauthenticated',
        authMode: sessionSnapshot.authMode,
        user: null,
        errorCode: 'network_error',
        errorMessage: 'Could not reach the Studio server.',
      });
    }
  })();

  return bootstrapPromise;
}

/** Exchanges a user-entered session token for an `HttpOnly` session cookie. */
export async function signInWithToken(token: string): Promise<{ readonly ok: boolean; readonly message?: string }> {
  const trimmed = token.trim();
  if (trimmed.length === 0) return { ok: false, message: 'Enter a session token.' };

  try {
    const res = await fetch(apiUrl('/api/auth/session'), {
      method: 'POST',
      headers: { 'content-type': 'application/json' },
      body: JSON.stringify({ token: trimmed }),
    });
    if (!res.ok) {
      const body = (await res.json().catch(() => null)) as ErrorEnvelope | null;
      const message = body?.error?.message ?? 'Invalid session token.';
      if (res.status === 403 && body?.error?.code === 'forbidden_origin') {
        updateSession({
          status: 'unauthenticated',
          authMode: 'token',
          user: null,
          errorCode: 'forbidden_origin',
          errorMessage: message,
        });
      }
      return { ok: false, message };
    }
    const body = (await res.json()) as SessionResponse;
    const authMode: AuthMode = body.authMode === 'proxy' ? 'proxy' : 'token';
    const user = typeof body.user === 'string' && body.user.length > 0 ? body.user : null;
    updateSession({ status: 'authenticated', authMode, user, errorCode: null, errorMessage: null });
    return { ok: true };
  } catch {
    return { ok: false, message: 'Could not reach the Studio server.' };
  }
}

/**
 * The browser no longer retains the session token in JavaScript memory once it has been exchanged
 * for an `HttpOnly` cookie, so this returns `null` in the browser.
 */
export function getSessionToken(): string | null {
  return null;
}

/** Returns a `Headers` instance for API calls — same-origin requests authenticate via the `HttpOnly` session cookie. */
export function withAuthHeaders(init?: HeadersInit): Headers {
  return new Headers(init);
}
