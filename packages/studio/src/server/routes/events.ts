import type { StudioEventBus } from '../kafka/events';
import type { Router } from '../router';
import { registerStream, type StreamHub } from '../stream-hub';

export interface EventsRouteContext {
  readonly events: StudioEventBus;
  /** Also serves the activity stream to stream channel subscriptions. */
  readonly streams?: StreamHub;
}

/** `GET /api/events` — the board's live activity firehose. Streams every future produce/tail event; carries no backlog. */
export function registerEventRoutes(router: Router, context: EventsRouteContext): void {
  registerStream(router, context.streams, '/api/events', () => (stream, signal) => {
    const unsubscribe = context.events.subscribe((event) => stream.send('activity', event));
    signal.addEventListener('abort', unsubscribe, { once: true });
  });
}
