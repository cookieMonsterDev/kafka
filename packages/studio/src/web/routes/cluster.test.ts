// @vitest-environment happy-dom
import { createElement, type ReactNode } from 'react';
import type * as TanStackRouter from '@tanstack/react-router';
import { QueryClient, QueryClientProvider } from '@tanstack/react-query';
import { cleanup, render, screen, within } from '@testing-library/react';
import { afterEach, describe, expect, it, vi } from 'vitest';
import { clusterQueryKey, healthQueryKey } from '../lib/api';
import { groupQueryKeys } from '../lib/groups-api';
import { topicQueryKeys } from '../lib/topics-api';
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

  it('shows one status strip and an operational lag tile instead of the Cluster card and Studio uptime', () => {
    const ClusterOverview = Route.options.component;
    // Disabled: the seeded queries still render, and the log-dirs and API-versions cards never fetch.
    const client = new QueryClient({ defaultOptions: { queries: { retry: false, enabled: false } } });
    client.setQueryData(clusterQueryKey, { connected: true, brokerCount: 3, clusterId: 'abc123' });
    client.setQueryData(healthQueryKey, { status: 'ok', version: '1.0.0', readOnly: true, uptimeSeconds: 5 });
    client.setQueryData(topicQueryKeys.list(), {
      topics: [{ name: 'orders', partitionCount: 6, replicationFactor: 1 }],
    });
    client.setQueryData(groupQueryKeys.summaries(), {
      groups: [
        { groupId: 'quiet', protocolType: 'consumer', state: 'Empty', assigner: '', memberCount: 0, totalLag: null },
        {
          groupId: 'busy',
          protocolType: 'consumer',
          state: 'Stable',
          assigner: 'range',
          memberCount: 2,
          totalLag: '40',
        },
        {
          groupId: 'idle',
          protocolType: 'consumer',
          state: 'Stable',
          assigner: 'range',
          memberCount: 1,
          totalLag: '2',
        },
      ],
    });
    render(createElement(QueryClientProvider, { client }, createElement(ClusterOverview!)));

    const strip = screen.getByRole('region', { name: 'Cluster status' });
    expect(strip.textContent).toContain('Connected');
    expect(strip.textContent).toContain('abc123');
    expect(strip.textContent).toContain('Read-only');
    expect(screen.queryByText('Studio uptime')).toBeNull();
    expect(screen.queryByRole('navigation', { name: 'Cluster actions' })).toBeNull();
    expect(screen.getByText('Total consumer lag').nextElementSibling?.textContent).toBe('42');

    const rail = screen.getByRole('complementary', { name: 'Consumer lag' });
    expect(
      within(rail)
        .getAllByRole('link')
        .map((link) => link.textContent?.split(/\s/)[0]),
    ).toEqual(['busyStable', 'idleStable', 'quietEmpty']);
    client.clear();
  });
});
