// @vitest-environment happy-dom
import { createElement, useRef } from 'react';
import { act, cleanup, render, screen, waitFor } from '@testing-library/react';
import userEvent from '@testing-library/user-event';
import { QueryClient, QueryClientProvider } from '@tanstack/react-query';
import {
  createMemoryHistory,
  createRootRoute,
  createRoute,
  createRouter,
  Outlet,
  redirect,
  RouterProvider,
} from '@tanstack/react-router';
import { afterEach, describe, expect, it, vi } from 'vitest';
import { CommandPalette } from '../layout/command-palette';
import { SidebarNav } from '../layout/sidebar-nav';
import { useFocusMainOnNavigation } from '../layout/use-focus-main-on-navigation';
import { TerminalProvider, useTerminal } from './terminal-context';

afterEach(() => {
  cleanup();
  vi.restoreAllMocks();
});

function mockViewport(isMobile: boolean): void {
  vi.spyOn(window, 'matchMedia').mockImplementation(
    (query: string) =>
      ({
        matches: query === '(min-width: 768px)' ? !isMobile : false,
        media: query,
        onchange: null,
        addListener: () => {},
        removeListener: () => {},
        addEventListener: () => {},
        removeEventListener: () => {},
        dispatchEvent: () => false,
      }) as MediaQueryList,
  );
}

function TestWorkspace() {
  const { mode, mounted, open, restore, minimize, terminate, toggle } = useTerminal();
  const mainRef = useRef<HTMLElement>(null);
  useFocusMainOnNavigation(mainRef);

  return createElement(
    'div',
    null,
    createElement(SidebarNav, { collapsed: false }),
    createElement(
      'header',
      null,
      createElement(
        'button',
        { id: 'terminal-toggle', type: 'button', 'aria-expanded': mode !== 'hidden', onClick: toggle },
        'Toggle terminal',
      ),
      createElement(CommandPalette),
    ),
    createElement(
      'main',
      { ref: mainRef, id: 'main-content', tabIndex: -1 },
      createElement(
        'div',
        {
          'data-testid': 'route-content',
          hidden: mode === 'expanded',
          style: { display: mode === 'expanded' ? 'none' : 'flex' },
        },
        createElement(Outlet),
      ),
      createElement(
        'section',
        {
          'data-testid': 'terminal-panel',
          'data-mode': mode,
          'data-mounted': String(mounted),
          hidden: mode === 'hidden',
          style: { display: mode === 'hidden' ? 'none' : 'flex' },
        },
        createElement('input', { 'aria-label': 'Kafka terminal input' }),
        createElement('button', { type: 'button', onClick: () => open('expanded') }, 'Expand terminal'),
        createElement('button', { type: 'button', onClick: restore }, 'Restore terminal'),
        createElement('button', { type: 'button', onClick: minimize }, 'Minimize terminal'),
        createElement('button', { type: 'button', onClick: terminate }, 'End terminal'),
      ),
    ),
  );
}

function renderWorkspace(options?: { initialPath?: string; basepath?: string; isMobile?: boolean }) {
  mockViewport(options?.isMobile ?? false);

  const queryClient = new QueryClient({
    defaultOptions: { queries: { retry: false } },
  });

  const rootRoute = createRootRoute({
    component: () => createElement(TerminalProvider, null, createElement(TestWorkspace)),
  });
  const page = (path: string, heading: string) =>
    createRoute({
      getParentRoute: () => rootRoute,
      path,
      component: () => createElement('h2', null, heading),
    });

  const consoleRoute = createRoute({
    getParentRoute: () => rootRoute,
    path: '/console',
    beforeLoad: () => {
      redirect({ to: '/terminal', replace: true, throw: true });
    },
  });

  const terminalRoute = createRoute({
    getParentRoute: () => rootRoute,
    path: '/terminal',
    component: function TerminalFallback() {
      const { mode, mounted, open } = useTerminal();
      if (mode !== 'hidden') return null;
      return createElement(
        'div',
        null,
        createElement('h2', null, mounted ? 'Terminal is minimized' : 'Terminal session ended'),
        createElement('button', { type: 'button', onClick: () => open('expanded') }, 'Reopen terminal'),
      );
    },
  });

  const router = createRouter({
    routeTree: rootRoute.addChildren([
      page('/', 'Cluster page'),
      page('/topics', 'Topics page'),
      page('/topics/$name', 'Topic detail page'),
      page('/producer', 'Producer page'),
      page('/messages', 'Messages page'),
      page('/debug', 'Debugger page'),
      page('/board', 'Board page'),
      page('/groups', 'Consumer groups page'),
      consoleRoute,
      terminalRoute,
      page('/security', 'Security page'),
    ]),
    history: createMemoryHistory({ initialEntries: [options?.initialPath ?? '/'] }),
    ...(options?.basepath ? { basepath: options.basepath } : {}),
  });

  render(createElement(QueryClientProvider, { client: queryClient }, createElement(RouterProvider, { router })));
  return router;
}

describe('TerminalProvider route synchronization', () => {
  it('stays on /terminal when Terminal is clicked, with only Terminal active in the sidebar', async () => {
    const user = userEvent.setup();
    const router = renderWorkspace();
    await screen.findByRole('heading', { name: 'Cluster page' });

    const terminalLink = screen.getByRole('link', { name: 'Terminal' });
    const clusterLink = screen.getByRole('link', { name: 'Cluster' });
    expect(clusterLink.classList.contains('active')).toBe(true);
    expect(terminalLink.classList.contains('active')).toBe(false);

    await user.click(terminalLink);

    await waitFor(() => expect(router.state.location.pathname).toBe('/terminal'));
    expect(terminalLink.classList.contains('active')).toBe(true);
    expect(clusterLink.classList.contains('active')).toBe(false);
    expect(screen.getByTestId('terminal-panel').dataset.mode).toBe('expanded');
    expect(screen.getByTestId('route-content').hidden).toBe(true);
  });

  it('redirects legacy /console links to /terminal and restores cleanly to /', async () => {
    const user = userEvent.setup();
    const router = renderWorkspace({ initialPath: '/console', isMobile: false });
    await waitFor(() => expect(router.state.location.pathname).toBe('/terminal'));
    expect(screen.getByTestId('terminal-panel').dataset.mode).toBe('expanded');
    expect(screen.getByRole('link', { name: 'Terminal' }).classList.contains('active')).toBe(true);

    await user.click(screen.getByRole('button', { name: 'Restore terminal' }));
    await screen.findByRole('heading', { name: 'Cluster page' });
    expect(router.state.location.pathname).toBe('/');
    expect(screen.getByTestId('terminal-panel').dataset.mode).toBe('docked');
  });

  it('downgrades expanded terminal to docked on desktop when navigating to another route', async () => {
    const user = userEvent.setup();
    const router = renderWorkspace({ initialPath: '/terminal', isMobile: false });
    await waitFor(() => expect(screen.getByTestId('terminal-panel').dataset.mode).toBe('expanded'));

    await user.click(screen.getByRole('link', { name: 'Security & quotas' }));

    await screen.findByRole('heading', { name: 'Security page' });
    expect(router.state.location.pathname).toBe('/security');
    expect(screen.getByTestId('terminal-panel').dataset.mode).toBe('docked');
    expect(screen.getByTestId('terminal-panel').dataset.mounted).toBe('true');
    expect(screen.getByTestId('route-content').hidden).toBe(false);
    await waitFor(() => expect(document.activeElement).toBe(screen.getByRole('main')));
  });

  it('downgrades expanded terminal to hidden on mobile while keeping the session mounted', async () => {
    const user = userEvent.setup();
    const router = renderWorkspace({ initialPath: '/terminal', isMobile: true });
    await waitFor(() => expect(screen.getByTestId('terminal-panel').dataset.mode).toBe('expanded'));

    await user.click(screen.getByRole('link', { name: 'Security & quotas' }));

    await screen.findByRole('heading', { name: 'Security page' });
    expect(router.state.location.pathname).toBe('/security');
    expect(screen.getByTestId('terminal-panel').dataset.mode).toBe('hidden');
    expect(screen.getByTestId('terminal-panel').dataset.mounted).toBe('true');
    expect(screen.getByTestId('route-content').hidden).toBe(false);
    await waitFor(() => expect(document.activeElement).toBe(screen.getByRole('main')));
  });

  it('downgrades expanded terminal opened on a non-terminal route when navigating away or clicking the same route', async () => {
    const user = userEvent.setup();
    renderWorkspace({ initialPath: '/topics', isMobile: false });
    await screen.findByRole('heading', { name: 'Topics page' });

    await user.click(screen.getByRole('button', { name: 'Toggle terminal' }));
    expect(screen.getByTestId('terminal-panel').dataset.mode).toBe('docked');

    await user.click(screen.getByRole('button', { name: 'Expand terminal' }));
    expect(screen.getByTestId('terminal-panel').dataset.mode).toBe('expanded');
    expect(screen.getByTestId('route-content').hidden).toBe(true);

    // Clicking the current route in the sidebar reveals the page again.
    await user.click(screen.getByRole('link', { name: 'Topics' }));
    expect(screen.getByTestId('terminal-panel').dataset.mode).toBe('docked');
    expect(screen.getByTestId('route-content').hidden).toBe(false);

    // Expanding again and navigating via another link also downgrades.
    await user.click(screen.getByRole('button', { name: 'Expand terminal' }));
    expect(screen.getByTestId('terminal-panel').dataset.mode).toBe('expanded');

    await user.click(screen.getByRole('link', { name: 'Messages' }));
    await screen.findByRole('heading', { name: 'Messages page' });
    expect(screen.getByTestId('terminal-panel').dataset.mode).toBe('docked');
    expect(screen.getByTestId('route-content').hidden).toBe(false);
  });

  it('downgrades expanded terminal and moves focus to main when navigating via ⌘K from inside the terminal', async () => {
    const user = userEvent.setup();
    const router = renderWorkspace({ initialPath: '/terminal', isMobile: false });
    await waitFor(() => expect(screen.getByTestId('terminal-panel').dataset.mode).toBe('expanded'));

    const terminalInput = screen.getByRole('textbox', { name: 'Kafka terminal input' });
    terminalInput.focus();
    expect(document.activeElement).toBe(terminalInput);

    await user.keyboard('{Meta>}k{/Meta}');
    await waitFor(() =>
      expect(document.activeElement).toBe(
        screen.getByRole('combobox', { name: 'Search pages, topics, groups and actions' }),
      ),
    );
    await user.keyboard('Security{Enter}');

    await screen.findByRole('heading', { name: 'Security page' });
    expect(router.state.location.pathname).toBe('/security');
    expect(screen.getByTestId('terminal-panel').dataset.mode).toBe('docked');
    expect(screen.getByTestId('route-content').hidden).toBe(false);
    await waitFor(() => expect(document.activeElement).toBe(screen.getByRole('main')));
  });

  it('returns to the previous route in docked mode when Restore is clicked on /terminal, preserving basepath', async () => {
    const user = userEvent.setup();
    const router = renderWorkspace({ initialPath: '/kafka/topics/orders', basepath: '/kafka', isMobile: false });
    await screen.findByRole('heading', { name: 'Topic detail page' });

    await user.click(screen.getByRole('link', { name: 'Terminal' }));
    await waitFor(() => expect(router.state.location.pathname).toBe('/terminal'));
    expect(screen.getByTestId('terminal-panel').dataset.mode).toBe('expanded');

    await user.click(screen.getByRole('button', { name: 'Restore terminal' }));
    await screen.findByRole('heading', { name: 'Topic detail page' });
    expect(router.state.location.pathname).toBe('/topics/orders');
    expect(router.state.location.publicHref).toBe('/kafka/topics/orders');
    expect(screen.getByTestId('terminal-panel').dataset.mode).toBe('docked');
    expect(screen.getByTestId('route-content').hidden).toBe(false);
  });

  it('reopens expanded when toggled or clicked again on /terminal after minimize or terminate', async () => {
    const user = userEvent.setup();
    renderWorkspace({ initialPath: '/terminal', isMobile: false });
    await waitFor(() => expect(screen.getByTestId('terminal-panel').dataset.mode).toBe('expanded'));

    await user.click(screen.getByRole('button', { name: 'Minimize terminal' }));
    await screen.findByRole('heading', { name: 'Terminal is minimized' });
    expect(screen.getByTestId('terminal-panel').dataset.mode).toBe('hidden');
    expect(screen.getByTestId('terminal-panel').dataset.mounted).toBe('true');

    // Topbar toggle on /terminal reopens expanded rather than docked over an empty route.
    await user.click(screen.getByRole('button', { name: 'Toggle terminal' }));
    expect(screen.getByTestId('terminal-panel').dataset.mode).toBe('expanded');

    await user.click(screen.getByRole('button', { name: 'End terminal' }));
    await screen.findByRole('heading', { name: 'Terminal session ended' });
    expect(screen.getByTestId('terminal-panel').dataset.mounted).toBe('false');

    // Clicking Terminal in the sidebar while already on /terminal reopens expanded.
    await user.click(screen.getByRole('link', { name: 'Terminal' }));
    expect(screen.getByTestId('terminal-panel').dataset.mode).toBe('expanded');
    expect(screen.getByTestId('terminal-panel').dataset.mounted).toBe('true');
  });

  it('falls back to / in docked mode when Restore is clicked after landing directly on /terminal', async () => {
    const user = userEvent.setup();
    const router = renderWorkspace({ initialPath: '/kafka/terminal', basepath: '/kafka', isMobile: false });
    await waitFor(() => expect(screen.getByTestId('terminal-panel').dataset.mode).toBe('expanded'));

    await user.click(screen.getByRole('button', { name: 'Restore terminal' }));
    await screen.findByRole('heading', { name: 'Cluster page' });
    expect(router.state.location.pathname).toBe('/');
    expect(screen.getByTestId('terminal-panel').dataset.mode).toBe('docked');
    expect(screen.getByTestId('route-content').hidden).toBe(false);
  });

  it('collapses expanded terminal and focuses main when selecting the current route via ⌘K', async () => {
    const user = userEvent.setup();
    renderWorkspace({ initialPath: '/topics', isMobile: false });
    await screen.findByRole('heading', { name: 'Topics page' });

    await user.click(screen.getByRole('button', { name: 'Toggle terminal' }));
    await user.click(screen.getByRole('button', { name: 'Expand terminal' }));
    const terminalInput = screen.getByRole('textbox', { name: 'Kafka terminal input' });
    terminalInput.focus();

    await user.keyboard('{Meta>}k{/Meta}');
    await waitFor(() =>
      expect(document.activeElement).toBe(
        screen.getByRole('combobox', { name: 'Search pages, topics, groups and actions' }),
      ),
    );
    await user.keyboard('Topics{Enter}');

    expect(screen.getByTestId('terminal-panel').dataset.mode).toBe('docked');
    expect(screen.getByTestId('route-content').hidden).toBe(false);
    await waitFor(() => expect(document.activeElement).toBe(screen.getByRole('main')));
  });

  it('keeps a docked terminal docked when navigating between non-console routes', async () => {
    const user = userEvent.setup();
    const router = renderWorkspace({ initialPath: '/', isMobile: false });
    await screen.findByRole('heading', { name: 'Cluster page' });

    await user.click(screen.getByRole('button', { name: 'Toggle terminal' }));
    expect(screen.getByTestId('terminal-panel').dataset.mode).toBe('docked');

    await act(() => router.navigate({ to: '/topics' }));
    await screen.findByRole('heading', { name: 'Topics page' });
    expect(screen.getByTestId('terminal-panel').dataset.mode).toBe('docked');
  });
});
