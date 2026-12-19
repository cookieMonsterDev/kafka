// @vitest-environment happy-dom
import { createElement, Fragment, useRef } from 'react';
import { cleanup, render, screen, waitFor } from '@testing-library/react';
import userEvent from '@testing-library/user-event';
import {
  createMemoryHistory,
  createRootRoute,
  createRoute,
  createRouter,
  Outlet,
  RouterProvider,
} from '@tanstack/react-router';
import { QueryClient, QueryClientProvider } from '@tanstack/react-query';
import { afterEach, describe, expect, it } from 'vitest';
import { groupQueryKeys } from '../../lib/groups-api';
import { profilesQueryKey } from '../../lib/profiles-api';
import { topicQueryKeys } from '../../lib/topics-api';
import { CommandPalette, filterPaletteItems } from './command-palette';
import { useFocusMainOnNavigation } from './use-focus-main-on-navigation';

afterEach(() => cleanup());

/** The top bar's palette and a `main` landmark, wired as `AppShell` wires them. */
function Shell() {
  const mainRef = useRef<HTMLElement>(null);
  useFocusMainOnNavigation(mainRef);
  return createElement(
    Fragment,
    null,
    createElement(CommandPalette),
    createElement('main', { ref: mainRef, tabIndex: -1 }, createElement(Outlet)),
  );
}

function renderShell() {
  const rootRoute = createRootRoute({ component: Shell });
  const page = (path: string, heading: string) =>
    createRoute({ getParentRoute: () => rootRoute, path, component: () => createElement('h2', null, heading) });
  const router = createRouter({
    routeTree: rootRoute.addChildren([
      page('/', 'Cluster page'),
      page('/topics', 'Topics page'),
      page('/topics/$name', 'Topic detail page'),
      page('/groups/$groupId', 'Group detail page'),
    ]),
    history: createMemoryHistory({ initialEntries: ['/'] }),
  });
  // Seeded and never stale, so the palette indexes them without a request.
  const client = new QueryClient({ defaultOptions: { queries: { retry: false, staleTime: Infinity } } });
  client.setQueryData(topicQueryKeys.list(), {
    topics: [
      { name: 'orders', partitionCount: 3, replicationFactor: 1 },
      { name: 'payments', partitionCount: 1, replicationFactor: 1 },
    ],
  });
  client.setQueryData(groupQueryKeys.list(), {
    groups: [{ groupId: 'billing', protocolType: 'consumer' }],
  });
  client.setQueryData(profilesQueryKey, { active: null, profiles: {} });
  render(createElement(QueryClientProvider, { client }, createElement(RouterProvider, { router })));
}

const COMBOBOX_NAME = 'Search pages, topics, groups and actions';

describe('command palette focus', () => {
  it('returns focus to the palette button when Escape closes the palette', async () => {
    const user = userEvent.setup();
    renderShell();
    const opener = await screen.findByRole('button', { name: 'Jump to…' });

    opener.focus();
    await user.keyboard('{Enter}');
    const combobox = screen.getByRole('combobox', { name: COMBOBOX_NAME });
    await waitFor(() => expect(document.activeElement).toBe(combobox));
    expect(combobox.className).toContain('text-base');
    expect(combobox.className).toContain('md:text-sm');
    await user.keyboard('{Escape}');

    await waitFor(() => expect(document.activeElement).toBe(opener));
  });

  it('returns focus to the element focused before ⌘K opened the palette', async () => {
    const user = userEvent.setup();
    renderShell();
    const opener = await screen.findByRole('button', { name: 'Jump to…' });

    opener.focus();
    await user.keyboard('{Meta>}k{/Meta}');
    await waitFor(() => expect(document.activeElement).toBe(screen.getByRole('combobox', { name: COMBOBOX_NAME })));
    await user.keyboard('{Meta>}k{/Meta}');

    await waitFor(() => expect(document.activeElement).toBe(opener));
  });

  it('moves focus to main when the palette navigates to another page', async () => {
    const user = userEvent.setup();
    renderShell();
    (await screen.findByRole('button', { name: 'Jump to…' })).focus();

    await user.keyboard('{Enter}');
    await user.keyboard('Topics{Enter}');

    await screen.findByRole('heading', { name: 'Topics page' });
    await waitFor(() => expect(document.activeElement).toBe(screen.getByRole('main')));
  });
});

describe('command palette results', () => {
  it('lists pages, quick actions, topics and consumer groups under named sections', async () => {
    const user = userEvent.setup();
    renderShell();
    await user.click(await screen.findByRole('button', { name: 'Jump to…' }));

    const listbox = screen.getByRole('listbox', { name: 'Results' });
    expect(listbox.className).toContain('max-h-96');
    for (const section of ['Pages', 'Actions', 'Topics', 'Consumer groups']) {
      expect(screen.getByRole('group', { name: section })).toBeDefined();
    }
    expect(screen.queryByRole('group', { name: 'Profiles' })).toBeNull();
    expect(screen.getByRole('option', { name: 'Create topic' })).toBeDefined();
    expect(screen.getByRole('option', { name: /^billing/ })).toBeDefined();
  });

  it('opens a topic found by name', async () => {
    const user = userEvent.setup();
    renderShell();
    await user.click(await screen.findByRole('button', { name: 'Jump to…' }));

    await user.keyboard('paym');
    expect(screen.getAllByRole('option').map((option) => option.textContent)).toEqual(['payments1 partition']);
    await user.keyboard('{Enter}');

    await screen.findByRole('heading', { name: 'Topic detail page' });
  });
});

describe('filterPaletteItems', () => {
  const item = (section: 'Pages' | 'Topics', label: string) => ({ section, label });

  it('caps data sections but never pages', () => {
    const items = [
      ...Array.from({ length: 12 }, (_, index) => item('Pages', `page ${String(index)}`)),
      ...Array.from({ length: 12 }, (_, index) => item('Topics', `topic ${String(index)}`)),
    ];
    const kept = filterPaletteItems(items, '');
    expect(kept.filter((entry) => entry.section === 'Pages')).toHaveLength(12);
    expect(kept.filter((entry) => entry.section === 'Topics')).toHaveLength(8);
  });

  it('matches labels case-insensitively and keeps section order', () => {
    const items = [item('Topics', 'Orders'), item('Pages', 'Producer'), item('Topics', 'payments')];
    expect(filterPaletteItems(items, 'OR').map((entry) => entry.label)).toEqual(['Orders']);
    expect(filterPaletteItems(items, '').map((entry) => entry.label)).toEqual(['Producer', 'Orders', 'payments']);
  });
});
