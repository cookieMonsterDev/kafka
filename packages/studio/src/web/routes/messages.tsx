import { createRoute } from '@tanstack/react-router';
import { rootRoute } from './root';

export type MessagesMode = 'history' | 'live';

export interface MessagesSearch {
  /** Prefills the topic picker — the board's "Tail this topic" and topic detail's "Browse messages" actions link in with this. */
  readonly topic?: string;
  /** Opens directly in live tail or history mode — defaults to `'history'` when omitted or invalid. */
  readonly mode?: MessagesMode;
}

export function validateMessagesSearch(search: Record<string, unknown>): MessagesSearch {
  return {
    topic: typeof search.topic === 'string' ? search.topic : undefined,
    mode: search.mode === 'live' || search.mode === 'history' ? search.mode : undefined,
  };
}

export const messagesRoute = createRoute({
  getParentRoute: () => rootRoute,
  path: '/messages',
  validateSearch: validateMessagesSearch,
}).lazy(() => import('./messages.lazy').then((module) => module.Route));
