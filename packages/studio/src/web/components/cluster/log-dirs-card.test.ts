// @vitest-environment happy-dom
import { createElement } from 'react';
import { QueryClient, QueryClientProvider } from '@tanstack/react-query';
import { cleanup, render, screen } from '@testing-library/react';
import { afterEach, describe, expect, it, vi } from 'vitest';
import { LogDirsCard } from './log-dirs-card';

afterEach(() => {
  cleanup();
  vi.restoreAllMocks();
});

describe('LogDirsCard', () => {
  it('renders formatted log dir metrics as single-line values inside a horizontal scroll region', async () => {
    vi.spyOn(globalThis, 'fetch').mockResolvedValue(
      new Response(
        JSON.stringify({
          logDirs: [
            {
              brokerId: 1,
              path: '/var/lib/kafka/data',
              totalBytes: '536870912000',
              usableBytes: '410169376768',
              usedBytes: '126701535232',
              isCordoned: false,
            },
          ],
        }),
        { status: 200, headers: { 'Content-Type': 'application/json' } },
      ),
    );

    const client = new QueryClient({ defaultOptions: { queries: { retry: false } } });
    render(createElement(QueryClientProvider, { client }, createElement(LogDirsCard)));

    const usedText = await screen.findByText('118.0 GB of 500.0 GB (24%)');
    expect(usedText.className).toContain('whitespace-nowrap');

    const region = screen.getByRole('region', {
      name: 'Log directories table, scroll horizontally for more columns',
    });
    expect(region.getAttribute('data-scroll-fade-left')).toBe('false');
    expect(region.getAttribute('data-scroll-fade-right')).toBe('false');
    client.clear();
  });
});
