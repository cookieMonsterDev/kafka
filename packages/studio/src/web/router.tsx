import { createRouter, type RouterHistory } from '@tanstack/react-router';
import { debugRoute } from './routes/debug';
import { boardRoute } from './routes/board';
import { clusterRoute } from './routes/cluster';
import { consoleRoute } from './routes/console';
import { terminalRoute } from './routes/terminal';
import { groupDetailRoute } from './routes/group-detail';
import { groupsRoute } from './routes/groups';
import { messagesRoute } from './routes/messages';
import { producerRoute } from './routes/producer';
import { rootRoute, PageError } from './routes/root';
import { legacySettingsRoute, securityRoute } from './routes/security';
import { shareGroupDetailRoute } from './routes/share-group-detail';
import { streamsGroupDetailRoute } from './routes/streams-group-detail';
import { topicDetailRoute } from './routes/topic-detail';
import { topicsRoute } from './routes/topics';

const routeTree = rootRoute.addChildren([
  debugRoute,
  clusterRoute,
  consoleRoute,
  terminalRoute,
  topicsRoute,
  topicDetailRoute,
  producerRoute,
  messagesRoute,
  boardRoute,
  groupsRoute,
  groupDetailRoute,
  shareGroupDetailRoute,
  streamsGroupDetailRoute,
  securityRoute,
  legacySettingsRoute,
]);

/** Omitting `history` uses the browser URL. The docs demo passes a memory history so it never touches its iframe's URL. */
export function createStudioRouter(history?: RouterHistory, basepath?: string) {
  return createRouter({
    routeTree,
    defaultErrorComponent: PageError,
    history,
    ...(basepath ? { basepath } : {}),
  });
}

export type StudioRouter = ReturnType<typeof createStudioRouter>;

declare module '@tanstack/react-router' {
  interface Register {
    router: StudioRouter;
  }
}
