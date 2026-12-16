import { z } from 'zod';

/**
 * `GET` on this path opens a stream channel: one SSE connection that carries every live stream a
 * browser has subscribed to. Browsers allow about six HTTP/1.1 connections per origin across all
 * tabs, so one connection per stream would leave none for ordinary requests.
 */
export const STREAM_CHANNEL_PATH = '/api/streams';

/** The channel's first event, `ready`. Subscriptions name this id; a reconnect gets a new one. */
export interface StreamChannelReady {
  readonly channelId: string;
}

/** Event `frame`: one event of subscription `id`, as its own stream route would have sent it. */
export interface StreamFrame {
  readonly id: string;
  readonly event: string;
  readonly data: unknown;
}

/** Event `end`: the server closed subscription `id`; no more frames follow for it. */
export interface StreamEnd {
  readonly id: string;
}

/**
 * `POST /api/streams/:channelId/subscriptions`: starts the stream route at `path` (with its query
 * string) on the channel. The client picks `id`, unique within the channel, before the request so
 * it can route frames that arrive before the response does.
 */
export const streamSubscriptionSchema = z.object({
  id: z.string().min(1).max(64),
  path: z.string().startsWith('/api/').max(2048),
});
export type StreamSubscription = z.infer<typeof streamSubscriptionSchema>;
