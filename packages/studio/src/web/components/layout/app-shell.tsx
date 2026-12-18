import { createContext, lazy, Suspense, useContext, useEffect, useMemo, useRef, useState } from 'react';
import { useLocation } from '@tanstack/react-router';
import { TooltipProvider } from '../ui/tooltip';
import { MobileNavSheet } from './mobile-nav-sheet';
import { Sidebar } from './sidebar';
import { useTerminal } from '../terminal/terminal-context';
import { getPageInfo, Topbar } from './topbar';
import { useFocusMainOnNavigation } from './use-focus-main-on-navigation';

const TerminalDock = lazy(() =>
  import('../terminal/terminal-dock').then((module) => ({ default: module.TerminalDock })),
);

/** Versioned localStorage key for the desktop/tablet sidebar's expanded-vs-icon-only choice. */
const SIDEBAR_STORAGE_KEY = 'kafka-studio-sidebar:v1';

/** Below this width the sidebar is an off-canvas drawer instead of fixed chrome. */
const NOT_MOBILE_QUERY = '(min-width: 768px)';
/** At or above this width, a first-ever visit defaults the sidebar to expanded instead of collapsed. */
const DESKTOP_QUERY = '(min-width: 1024px)';

function useMediaQuery(query: string): boolean {
  const [matches, setMatches] = useState(() => window.matchMedia(query).matches);

  useEffect(() => {
    const list = window.matchMedia(query);
    setMatches(list.matches);
    function handleChange(event: MediaQueryListEvent) {
      setMatches(event.matches);
    }
    list.addEventListener('change', handleChange);
    return () => list.removeEventListener('change', handleChange);
  }, [query]);

  return matches;
}

function readStoredCollapsed(): boolean | null {
  try {
    const raw = localStorage.getItem(SIDEBAR_STORAGE_KEY);
    if (raw === 'true') return true;
    if (raw === 'false') return false;
    return null;
  } catch {
    return null;
  }
}

interface AppShellContextValue {
  /** Below the `md` breakpoint: sidebar renders as an off-canvas drawer instead of fixed chrome. */
  readonly isMobile: boolean;
  /** Fixed sidebar is icon-only. Meaningless (and ignored) while `isMobile` is true. */
  readonly collapsed: boolean;
  readonly toggleCollapsed: () => void;
  readonly mobileNavOpen: boolean;
  readonly openMobileNav: () => void;
  readonly closeMobileNav: () => void;
}

const AppShellContext = createContext<AppShellContextValue | null>(null);

export function useAppShell(): AppShellContextValue {
  const context = useContext(AppShellContext);
  if (context === null) throw new Error('useAppShell must be used within <AppShell>');
  return context;
}

export interface AppShellProps {
  readonly children: React.ReactNode;
}

/**
 * Owns the one "is the sidebar visible, and how" state machine: a single `md` breakpoint switches
 * between an off-canvas drawer and fixed chrome, and a persisted choice (desktop defaults
 * expanded, narrower fixed widths default collapsed on first visit) controls the fixed chrome's
 * icon-only state. Descendants read it through `useAppShell` rather than each re-deriving viewport
 * state.
 */
export function AppShell({ children }: AppShellProps) {
  const { mode, mounted } = useTerminal();
  const pathname = useLocation({ select: (location) => location.pathname });
  const { title: pageTitle } = getPageInfo(pathname);
  const isMobile = !useMediaQuery(NOT_MOBILE_QUERY);
  const isDesktop = useMediaQuery(DESKTOP_QUERY);

  const [collapsed, setCollapsed] = useState(() => readStoredCollapsed() ?? !isDesktop);
  const [mobileNavOpen, setMobileNavOpen] = useState(false);
  const mainRef = useRef<HTMLElement>(null);
  useFocusMainOnNavigation(mainRef);

  // A resize across the mobile breakpoint shouldn't leave the off-canvas drawer open underneath
  // the now-visible fixed sidebar. Adjusted here, during render, rather than in an effect: storing
  // the previous `isMobile` alongside the value it gates lets the closing happen in the same render
  // the breakpoint crosses in, instead of a render, then a commit, then an effect, then a second
  // render — see https://react.dev/reference/react/useState#storing-information-from-previous-renders.
  const [prevIsMobile, setPrevIsMobile] = useState(isMobile);
  if (isMobile !== prevIsMobile) {
    setPrevIsMobile(isMobile);
    if (!isMobile) setMobileNavOpen(false);
  }

  useEffect(() => {
    try {
      localStorage.setItem(SIDEBAR_STORAGE_KEY, String(collapsed));
    } catch {
      // private mode, quota, or disabled storage
    }
  }, [collapsed]);

  const contextValue = useMemo<AppShellContextValue>(
    () => ({
      isMobile,
      collapsed,
      toggleCollapsed: () => setCollapsed((current) => !current),
      mobileNavOpen,
      openMobileNav: () => setMobileNavOpen(true),
      closeMobileNav: () => setMobileNavOpen(false),
    }),
    [isMobile, collapsed, mobileNavOpen],
  );

  return (
    <AppShellContext.Provider value={contextValue}>
      <TooltipProvider delayDuration={200}>
        {/*
          `h-dvh` + `overflow-hidden` so the nav rail and the detail rail scroll independently of
          the work canvas, as in a desktop dashboard. Under `xl` the canvas takes the page scroll
          back (see PageLayout) so mobile still behaves like a normal document. `relative` makes this
          box the containing block for absolutely positioned descendants such as `sr-only` headings;
          without it they are placed against the document, and one below the fold makes the whole
          document scroll, sliding the shell up past the viewport.
        */}
        <div className="relative flex h-dvh overflow-hidden">
          <a
            href="#main-content"
            className="sr-only focus-visible:not-sr-only focus-visible:absolute focus-visible:top-2 focus-visible:left-2 focus-visible:z-50 focus-visible:rounded-lg focus-visible:bg-background focus-visible:px-3 focus-visible:py-2 focus-visible:text-sm"
          >
            Skip to content
          </a>
          <Sidebar />
          <MobileNavSheet />
          <div className="flex min-w-0 flex-1 flex-col overflow-hidden">
            <Topbar />
            <main
              ref={mainRef}
              tabIndex={-1}
              id="main-content"
              className="relative flex min-h-0 min-w-0 flex-1 flex-col overflow-hidden"
            >
              {pageTitle !== null && <h1 className="sr-only">{pageTitle}</h1>}
              <div
                hidden={mode === 'expanded'}
                className="min-h-0 flex-1 flex-col overflow-y-auto"
                style={{ display: mode === 'expanded' ? 'none' : 'flex' }}
              >
                {children}
              </div>
              {mounted && (
                <Suspense
                  fallback={
                    <p
                      role="status"
                      className="shrink-0 p-3 text-sm text-muted-foreground"
                      style={{ height: mode === 'expanded' ? '100%' : '42%' }}
                    >
                      Opening terminal…
                    </p>
                  }
                >
                  <TerminalDock />
                </Suspense>
              )}
            </main>
          </div>
        </div>
      </TooltipProvider>
    </AppShellContext.Provider>
  );
}
