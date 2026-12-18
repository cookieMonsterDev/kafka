import { createRoute } from '@tanstack/react-router';
import { rootRoute } from './root';

export const terminalRoute = createRoute({
  getParentRoute: () => rootRoute,
  path: '/terminal',
}).lazy(() => import('./terminal.lazy').then((module) => module.Route));
