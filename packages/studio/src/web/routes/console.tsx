import { createRoute, redirect } from '@tanstack/react-router';
import { rootRoute } from './root';

/** Legacy alias kept so older `/console` links land on the dedicated `/terminal` route. */
export const consoleRoute = createRoute({
  getParentRoute: () => rootRoute,
  path: '/console',
  beforeLoad: () => {
    redirect({ to: '/terminal', replace: true, throw: true });
  },
});
