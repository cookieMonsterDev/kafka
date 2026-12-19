// @vitest-environment happy-dom
import { createElement } from 'react';
import { cleanup, render, screen } from '@testing-library/react';
import { afterEach, describe, expect, it, vi } from 'vitest';
import { SessionBoundary } from './session-boundary';

afterEach(() => {
  cleanup();
  vi.restoreAllMocks();
});

describe('SessionBoundary accessibility', () => {
  it('allows password managers to autofill the session token input', async () => {
    vi.spyOn(globalThis, 'fetch').mockResolvedValue(
      new Response(JSON.stringify({ authenticated: false, authMode: 'token', user: null }), {
        status: 200,
        headers: { 'Content-Type': 'application/json' },
      }),
    );

    render(createElement(SessionBoundary, null, createElement('div', null, 'Protected')));

    const input = await screen.findByLabelText('Session token');
    expect(input.getAttribute('type')).toBe('password');
    expect(input.getAttribute('autocomplete')).toBe('current-password');
    expect(input.className).toContain('text-base');
    expect(input.className).toContain('md:text-sm');
  });
});
