import { lazy, Suspense } from 'react';
import { Outlet, createRootRoute } from '@tanstack/react-router';
import { TerminalProvider } from '../components/terminal/terminal-context';
import { AppShell } from '../components/layout/app-shell';
import { ErrorState } from '../components/ui/error-state';

// Loaded on demand, like the route pages: the glyph rain has no place in the initial bundle.
const NotFoundPage = lazy(() =>
  import('../components/not-found/not-found-page').then((module) => ({ default: module.NotFoundPage })),
);

export const rootRoute = createRootRoute({
  component: RootLayout,
  // A render crash inside a route would otherwise take the whole SPA down to a blank page. The
  // shell stays mounted, so the sidebar and top bar remain usable to navigate away.
  errorComponent: PageError,
  notFoundComponent: RouteNotFound,
});

export function PageError({ error, reset }: { readonly error: unknown; readonly reset: () => void }) {
  return (
    <ErrorState
      className="min-h-0 flex-1 justify-center p-6"
      title="This page failed to render"
      error={error}
      onRetry={reset}
      retryLabel="Reload the page"
    />
  );
}

function RouteNotFound() {
  return (
    <Suspense fallback={null}>
      <NotFoundPage />
    </Suspense>
  );
}

function RootLayout() {
  return (
    <TerminalProvider>
      <AppShell>
        <Outlet />
      </AppShell>
    </TerminalProvider>
  );
}
