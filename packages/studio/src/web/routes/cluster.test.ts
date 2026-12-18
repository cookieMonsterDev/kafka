// @vitest-environment happy-dom
import { createElement, type ReactNode } from 'react';
import type * as TanStackRouter from '@tanstack/react-router';
import { QueryClient, QueryClientProvider } from '@tanstack/react-query';
import { cleanup, render, screen } from '@testing-library/react';
import { afterEach, describe, expect, it, vi } from 'vitest';
import { Route } from './cluster.lazy';

vi.mock('@tanstack/react-router', async (importOriginal) => {
  const actual = await importOriginal<typeof TanStackRouter>();
  return {
    ...actual,
    Link: ({ to, children, className }: { to: string; children: ReactNode; className?: string }) =>
      createElement('a', { href: to, className }, children),
  };
});

afterEach(() => cleanup());

describe('ClusterOverview layout', () => {
  it('arranges the four KPI tiles in a 2-column mobile grid and 4-column desktop grid', () => {
    const ClusterOverview = Route.options.component;
    expect(ClusterOverview).toBeDefined();

    const client = new QueryClient({ defaultOptions: { queries: { retry: false, enabled: false } } });
    render(createElement(QueryClientProvider, { client }, createElement(ClusterOverview!)));

    const topicsLabel = screen.getByText('Topics', { selector: 'p' });
    const kpiGrid = topicsLabel.parentElement?.parentElement;
    expect(kpiGrid?.className).toContain('grid-cols-2');
    expect(kpiGrid?.className).toContain('gap-3');
    expect(kpiGrid?.className).toContain('lg:grid-cols-4');
    client.clear();
  });
});
