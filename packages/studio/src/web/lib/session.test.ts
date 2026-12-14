import { afterEach, describe, expect, it, vi } from 'vitest';

afterEach(() => {
  vi.unstubAllGlobals();
  vi.resetModules();
});

describe('session state', () => {
  it('defaults to unauthenticated outside a browser environment', async () => {
    vi.resetModules();
    const { isSessionExpired } = await import('./auth');
    expect(isSessionExpired()).toBe(true);
  });

  it('exchanges a hash token for a session cookie, strips the hash, and notifies subscribers once on rejection', async () => {
    vi.resetModules();
    const replaceState = vi.fn();
    const fetchMock = vi.fn(() =>
      Promise.resolve(
        new Response(JSON.stringify({ authenticated: true, authMode: 'token', user: null }), {
          status: 200,
          headers: { 'content-type': 'application/json' },
        }),
      ),
    );
    vi.stubGlobal('window', {
      location: { hash: '#token=example', href: 'http://localhost:5757/#token=example' },
      history: { replaceState },
    });
    vi.stubGlobal('fetch', fetchMock);

    const {
      bootstrapSession,
      getSessionSnapshot,
      getSessionToken,
      isSessionExpired,
      rejectSession,
      subscribeToSession,
    } = await import('./auth');
    expect(replaceState).toHaveBeenCalledWith(null, '', 'http://localhost:5757/');
    expect(getSessionToken()).toBeNull();
    expect(getSessionSnapshot().status).toBe('checking');

    await bootstrapSession();
    expect(fetchMock).toHaveBeenCalledWith('/api/auth/session', {
      method: 'POST',
      headers: { 'x-kafka-studio-token': 'example' },
    });
    expect(getSessionSnapshot()).toEqual({
      status: 'authenticated',
      authMode: 'token',
      user: null,
      errorCode: null,
      errorMessage: null,
    });
    expect(isSessionExpired()).toBe(false);

    const listener = vi.fn();
    const unsubscribe = subscribeToSession(listener);
    rejectSession();
    rejectSession();
    expect(isSessionExpired()).toBe(true);
    expect(listener).toHaveBeenCalledOnce();
    unsubscribe();
  });

  it('checks an existing cookie or proxy session when the URL has no hash token', async () => {
    vi.resetModules();
    const fetchMock = vi.fn(() =>
      Promise.resolve(
        new Response(JSON.stringify({ authenticated: true, authMode: 'proxy', user: 'alice@example.com' }), {
          status: 200,
          headers: { 'content-type': 'application/json' },
        }),
      ),
    );
    vi.stubGlobal('window', {
      location: { hash: '', href: 'https://kafka.example.com/topics' },
      history: { replaceState: vi.fn() },
    });
    vi.stubGlobal('fetch', fetchMock);

    const { bootstrapSession, getSessionSnapshot } = await import('./auth');
    await bootstrapSession();
    expect(fetchMock).toHaveBeenCalledWith('/api/auth/session');
    expect(getSessionSnapshot()).toEqual({
      status: 'authenticated',
      authMode: 'proxy',
      user: 'alice@example.com',
      errorCode: null,
      errorMessage: null,
    });
  });

  it('records forbidden_origin errors so the UI can explain a Host/Origin mismatch', async () => {
    vi.resetModules();
    const fetchMock = vi.fn(() =>
      Promise.resolve(
        new Response(
          JSON.stringify({ error: { code: 'forbidden_origin', message: 'request origin or host is not allowed' } }),
          {
            status: 403,
            headers: { 'content-type': 'application/json' },
          },
        ),
      ),
    );
    vi.stubGlobal('window', {
      location: { hash: '', href: 'https://kafka.example.com/' },
      history: { replaceState: vi.fn() },
    });
    vi.stubGlobal('fetch', fetchMock);

    const { bootstrapSession, getSessionSnapshot } = await import('./auth');
    await bootstrapSession();
    expect(getSessionSnapshot()).toMatchObject({
      status: 'unauthenticated',
      errorCode: 'forbidden_origin',
      errorMessage: 'request origin or host is not allowed',
    });
  });

  it('signs in with a manually entered token via POST /api/auth/session', async () => {
    vi.resetModules();
    const fetchMock = vi.fn(() =>
      Promise.resolve(
        new Response(JSON.stringify({ authenticated: true, authMode: 'token', user: null }), {
          status: 200,
          headers: { 'content-type': 'application/json' },
        }),
      ),
    );
    vi.stubGlobal('window', {
      location: { hash: '', href: 'https://kafka.example.com/' },
      history: { replaceState: vi.fn() },
    });
    vi.stubGlobal('fetch', fetchMock);

    const { getSessionSnapshot, signInWithToken } = await import('./auth');
    const result = await signInWithToken('my-hosted-token');
    expect(result).toEqual({ ok: true });
    expect(fetchMock).toHaveBeenCalledWith('/api/auth/session', {
      method: 'POST',
      headers: { 'content-type': 'application/json' },
      body: JSON.stringify({ token: 'my-hosted-token' }),
    });
    expect(getSessionSnapshot().status).toBe('authenticated');
  });
});
