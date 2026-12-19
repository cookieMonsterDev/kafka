import { createRoute, redirect } from '@tanstack/react-router';
import { rootRoute } from './root';

export const securityRoute = createRoute({
  getParentRoute: () => rootRoute,
  path: '/security',
}).lazy(() => import('./security.lazy').then((module) => module.Route));

/**
 * Legacy alias kept so older `/settings` links land on the page that replaced it. Remove it when
 * `/settings` becomes a page of Studio preferences.
 */
export const legacySettingsRoute = createRoute({
  getParentRoute: () => rootRoute,
  path: '/settings',
  beforeLoad: () => {
    redirect({ to: '/security', replace: true, throw: true });
  },
});
