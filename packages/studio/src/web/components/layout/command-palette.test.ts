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
import { afterEach, describe, expect, it } from 'vitest';
import { CommandPalette } from './command-palette';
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
    routeTree: rootRoute.addChildren([page('/', 'Cluster page'), page('/topics', 'Topics page')]),
    history: createMemoryHistory({ initialEntries: ['/'] }),
  });
  render(createElement(RouterProvider, { router }));
}

describe('command palette focus', () => {
  it('returns focus to the palette button when Escape closes the palette', async () => {
    const user = userEvent.setup();
    renderShell();
    const opener = await screen.findByRole('button', { name: 'Jump to…' });

    opener.focus();
    await user.keyboard('{Enter}');
    const combobox = screen.getByRole('combobox', { name: 'Jump to a page' });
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
    await waitFor(() => expect(document.activeElement).toBe(screen.getByRole('combobox', { name: 'Jump to a page' })));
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
