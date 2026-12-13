// @vitest-environment happy-dom
import { createElement, Fragment, useRef } from 'react';
import { act, cleanup, render, screen, waitFor } from '@testing-library/react';
import {
  createMemoryHistory,
  createRootRoute,
  createRoute,
  createRouter,
  Link,
  Outlet,
  RouterProvider,
} from '@tanstack/react-router';
import { afterEach, describe, expect, it } from 'vitest';
import { useFocusMainOnNavigation } from './use-focus-main-on-navigation';

afterEach(() => cleanup());

/** A control outside `main`, as in the sidebar, and a `main` landmark holding the page and a terminal. */
function Shell() {
  const mainRef = useRef<HTMLElement>(null);
  useFocusMainOnNavigation(mainRef);
  return createElement(
    Fragment,
    null,
    createElement('button', { type: 'button' }, 'Sidebar control'),
    createElement(
      'main',
      { ref: mainRef, tabIndex: -1 },
      createElement(Outlet),
      createElement('input', { 'aria-label': 'Terminal input' }),
    ),
  );
}

function renderShell(initialPath = '/') {
  const rootRoute = createRootRoute({ component: Shell });
  const page = (path: string, heading: string) =>
    createRoute({ getParentRoute: () => rootRoute, path, component: () => createElement('h2', null, heading) });
  const router = createRouter({
    routeTree: rootRoute.addChildren([
      page('/', 'Cluster page'),
      page('/topics', 'Topics page'),
      // A link inside the page, like a Topics table row, to a page that loads before it renders, like the lazy routes.
      createRoute({
        getParentRoute: () => rootRoute,
        path: '/list',
        component: () => createElement(Link, { to: '/slow' }, 'Open item'),
      }),
      createRoute({
        getParentRoute: () => rootRoute,
        path: '/slow',
        loader: () => new Promise((resolve) => setTimeout(resolve, 50)),
        component: () => createElement('h2', null, 'Item page'),
      }),
    ]),
    history: createMemoryHistory({ initialEntries: [initialPath] }),
  });
  render(createElement(RouterProvider, { router }));
  return router;
}

describe('useFocusMainOnNavigation', () => {
  it('leaves focus alone on the first render', async () => {
    renderShell();
    await screen.findByRole('heading', { name: 'Cluster page' });
    expect(document.activeElement).toBe(document.body);
  });

  it('moves focus from outside main to main after a navigation', async () => {
    const router = renderShell();
    await screen.findByRole('heading', { name: 'Cluster page' });
    screen.getByRole('button', { name: 'Sidebar control' }).focus();

    await act(() => router.navigate({ to: '/topics' }));

    await screen.findByRole('heading', { name: 'Topics page' });
    expect(document.activeElement).toBe(screen.getByRole('main'));
  });

  it('moves focus to main when a link inside the old page opens a page that loads first', async () => {
    renderShell('/list');
    const link = await screen.findByRole('link', { name: 'Open item' });
    link.focus();

    act(() => link.click());

    await screen.findByRole('heading', { name: 'Item page' });
    await waitFor(() => expect(document.activeElement).toBe(screen.getByRole('main')));
  });

  it('keeps focus that is already inside main, such as in the terminal', async () => {
    const router = renderShell();
    await screen.findByRole('heading', { name: 'Cluster page' });
    const terminal = screen.getByRole('textbox', { name: 'Terminal input' });
    terminal.focus();

    await act(() => router.navigate({ to: '/topics' }));

    await screen.findByRole('heading', { name: 'Topics page' });
    expect(document.activeElement).toBe(terminal);
  });
});
