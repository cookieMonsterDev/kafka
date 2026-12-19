// @vitest-environment happy-dom
import { createElement } from 'react';
import { QueryClient, QueryClientProvider } from '@tanstack/react-query';
import {
  createMemoryHistory,
  createRootRoute,
  createRoute,
  createRouter,
  Outlet,
  RouterProvider,
} from '@tanstack/react-router';
import { cleanup, render, screen, within } from '@testing-library/react';
import userEvent from '@testing-library/user-event';
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';
import { TerminalProvider } from '../terminal/terminal-context';
import { AppShell } from './app-shell';

function mockMatchMedia(matches: boolean): void {
  Object.defineProperty(window, 'matchMedia', {
    writable: true,
    value: vi.fn().mockImplementation((query: string) => ({
      matches,
      media: query,
      onchange: null,
      addEventListener: vi.fn(),
      removeEventListener: vi.fn(),
      addListener: vi.fn(),
      removeListener: vi.fn(),
      dispatchEvent: vi.fn(),
    })),
  });
}

function renderAppShell(initialPath: string, mobile = false) {
  mockMatchMedia(!mobile);
  const client = new QueryClient({ defaultOptions: { queries: { retry: false, enabled: false } } });
  const rootRoute = createRootRoute({
    component: () =>
      createElement(
        QueryClientProvider,
        { client },
        createElement(TerminalProvider, null, createElement(AppShell, null, createElement(Outlet))),
      ),
    notFoundComponent: () => createElement('h1', null, 'Page not found'),
  });
  const indexRoute = createRoute({
    getParentRoute: () => rootRoute,
    path: '/',
    component: () => createElement('h2', null, 'Cluster overview'),
  });
  const topicsRoute = createRoute({
    getParentRoute: () => rootRoute,
    path: '/topics',
    component: () => createElement('h2', null, 'Topic list'),
  });
  const topicDetailRoute = createRoute({
    getParentRoute: () => rootRoute,
    path: '/topics/$name',
    component: () => createElement('h2', null, 'Topic detail'),
  });
  const router = createRouter({
    routeTree: rootRoute.addChildren([indexRoute, topicsRoute, topicDetailRoute]),
    history: createMemoryHistory({ initialEntries: [initialPath] }),
  });
  render(createElement(RouterProvider, { router }));
  return client;
}

beforeEach(() => {
  localStorage.clear();
});

afterEach(() => {
  cleanup();
});

describe('AppShell accessibility', () => {
  it('renders the page h1 inside main rather than inside the topbar header', async () => {
    const client = renderAppShell('/topics');

    const main = await screen.findByRole('main');
    const banner = screen.getByRole('banner');

    const heading = within(main).getByRole('heading', { level: 1, name: 'Topics' });
    expect(heading.tagName).toBe('H1');
    expect(within(banner).queryByRole('heading', { level: 1 })).toBeNull();
    expect(within(banner).getByText('Topics').getAttribute('aria-current')).toBe('page');
    client.clear();
  });

  it('omits the shell h1 on unmatched routes so the not-found view owns the single h1', async () => {
    const client = renderAppShell('/does-not-exist');

    const main = await screen.findByRole('main');
    const headings = within(main).getAllByRole('heading', { level: 1 });
    expect(headings).toHaveLength(1);
    expect(headings[0]?.textContent).toBe('Page not found');
    client.clear();
  });

  it('gives the mobile navigation drawer a 44px close target and accessible description', async () => {
    const user = userEvent.setup();
    const client = renderAppShell('/topics', true);

    await user.click(await screen.findByRole('button', { name: 'Open navigation menu' }));
    const dialog = await screen.findByRole('dialog');
    expect(dialog.getAttribute('aria-describedby')).toBeTruthy();
    const closeButton = within(dialog).getByRole('button', { name: 'Close' });
    expect(closeButton.className).toContain('size-11');
    client.clear();
  });

  it('collapses the desktop sidebar without animating layout width', async () => {
    const user = userEvent.setup();
    const client = renderAppShell('/topics');

    const nav = await screen.findByRole('navigation', { name: 'Primary' });
    expect(nav.className).not.toContain('transition-[width]');
    expect(nav.className).toContain('w-64');

    await user.click(screen.getByRole('button', { name: 'Collapse sidebar' }));
    expect(nav.className).toContain('w-16');
    client.clear();
  });

  it('hides non-final parent breadcrumb items and separators below sm so the active title does not truncate', async () => {
    const client = renderAppShell('/', true);

    const breadcrumb = await screen.findByRole('navigation', { name: 'Breadcrumb' });
    const items = within(breadcrumb).getAllByRole('listitem');
    expect(items).toHaveLength(2);
    expect(items[0]?.className).toContain('max-sm:hidden');
    expect(items[1]?.className).not.toContain('max-sm:hidden');

    const separator = within(items[1]!).getByText('/');
    expect(separator.className).toContain('max-sm:hidden');

    const current = within(breadcrumb).getByText('Overview');
    expect(current.getAttribute('aria-current')).toBe('page');
    expect(current.className).not.toContain('max-sm:hidden');
    client.clear();
  });
});
