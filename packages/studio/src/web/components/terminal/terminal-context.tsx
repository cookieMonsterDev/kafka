import { createContext, useCallback, useContext, useEffect, useMemo, useRef, useState, type ReactNode } from 'react';
import { useLocation, useRouter } from '@tanstack/react-router';

export type TerminalMode = 'hidden' | 'docked' | 'expanded';

/** Dedicated route that shows the terminal expanded across the workspace. */
export const TERMINAL_ROUTE = '/terminal';

/** Legacy route that redirects to `/terminal` and must not be remembered as a Restore target. */
const LEGACY_TERMINAL_ROUTE = '/console';

function isTerminalRoute(pathname: string): boolean {
  return pathname === TERMINAL_ROUTE || pathname === LEGACY_TERMINAL_ROUTE;
}

/** Matches `AppShell`'s `md` breakpoint so navigation hides an expanded terminal on narrow viewports. */
const NOT_MOBILE_QUERY = '(min-width: 768px)';

function isMobileViewport(): boolean {
  return typeof window !== 'undefined' && typeof window.matchMedia === 'function'
    ? !window.matchMedia(NOT_MOBILE_QUERY).matches
    : false;
}

interface TerminalContextValue {
  readonly mode: TerminalMode;
  readonly mounted: boolean;
  readonly open: (mode: Exclude<TerminalMode, 'hidden'>) => void;
  readonly restore: () => void;
  readonly collapseExpanded: () => void;
  readonly minimize: () => void;
  readonly terminate: () => void;
  readonly toggle: () => void;
}

const TerminalContext = createContext<TerminalContextValue | null>(null);

export function TerminalProvider({ children }: { readonly children: ReactNode }) {
  const router = useRouter();
  const pathname = useLocation({ select: (location) => location.pathname });
  const href = useLocation({ select: (location) => location.href });

  const [state, setMode] = useState<TerminalMode | 'unopened'>(() =>
    pathname === TERMINAL_ROUTE ? 'expanded' : 'unopened',
  );
  const [prevPathname, setPrevPathname] = useState(pathname);
  const lastNonTerminalHref = useRef<string>(isTerminalRoute(pathname) ? '/' : href);

  useEffect(() => {
    if (!isTerminalRoute(pathname)) {
      lastNonTerminalHref.current = href;
    }
  }, [pathname, href]);

  // Keep terminal presentation synchronized with route transitions during render (no flash frame):
  // visiting `/terminal` expands the shell, while navigating to any other route downgrades an
  // expanded terminal so the destination page is immediately visible and focusable.
  if (pathname !== prevPathname) {
    setPrevPathname(pathname);
    if (pathname === TERMINAL_ROUTE) {
      setMode('expanded');
    } else if (state === 'expanded') {
      setMode(isMobileViewport() ? 'hidden' : 'docked');
    }
  }

  const mounted = state !== 'unopened';
  const mode: TerminalMode = state === 'unopened' ? 'hidden' : state;

  const open = useCallback((next: Exclude<TerminalMode, 'hidden'>) => {
    setMode(next);
  }, []);

  const collapseExpanded = useCallback(() => {
    setMode((current) => {
      if (current !== 'expanded') return current;
      return isMobileViewport() ? 'hidden' : 'docked';
    });
  }, []);

  const restore = useCallback(() => {
    setMode('docked');
    if (router.state.location.pathname === TERMINAL_ROUTE) {
      void router.navigate({ href: lastNonTerminalHref.current });
    }
  }, [router]);

  const minimize = useCallback(() => {
    setMode('hidden');
    document.getElementById('terminal-toggle')?.focus();
  }, []);

  const terminate = useCallback(() => {
    setMode('unopened');
    document.getElementById('terminal-toggle')?.focus();
  }, []);

  const toggle = useCallback(() => {
    setMode((current) => {
      if (current === 'hidden' || current === 'unopened') {
        return router.state.location.pathname === TERMINAL_ROUTE ? 'expanded' : 'docked';
      }
      return 'hidden';
    });
  }, [router]);

  const value = useMemo<TerminalContextValue>(
    () => ({ mode, mounted, open, restore, collapseExpanded, minimize, terminate, toggle }),
    [mode, mounted, open, restore, collapseExpanded, minimize, terminate, toggle],
  );

  return <TerminalContext.Provider value={value}>{children}</TerminalContext.Provider>;
}

export function useOptionalTerminal(): TerminalContextValue | null {
  return useContext(TerminalContext);
}

export function useTerminal(): TerminalContextValue {
  const context = useContext(TerminalContext);
  if (context === null) throw new Error('Terminal provider missing');
  return context;
}
