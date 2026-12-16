import type { StreamChannelReady } from '../shared/contracts/stream';
import { STREAM_CHANNEL_PATH } from '../shared/contracts/stream';

export interface SseEvent {
  readonly event: string;
  readonly data: unknown;
}

export interface SseReader {
  /** The next event, or `undefined` once the stream has ended. Heartbeat comments are skipped. */
  next(): Promise<SseEvent | undefined>;
  cancel(): Promise<void>;
}

/** Reads a `fetch` response's `text/event-stream` body one event at a time — for route tests. */
export function createSseReader(res: Response): SseReader {
  const reader = res.body?.getReader() as ReadableStreamDefaultReader<Uint8Array> | undefined;
  if (reader === undefined) throw new Error('createSseReader: response has no body');
  const decoder = new TextDecoder();
  let buffer = '';

  return {
    async next() {
      // Ends by returning an event, or `undefined` once the body is done.
      while (true) {
        const boundary = buffer.indexOf('\n\n');
        if (boundary === -1) {
          const chunk = await reader.read();
          if (chunk.done) return undefined;
          buffer += decoder.decode(chunk.value, { stream: true });
          continue;
        }
        const block = buffer.slice(0, boundary);
        buffer = buffer.slice(boundary + 2);
        let event = 'message';
        const data: string[] = [];
        for (const line of block.split('\n')) {
          if (line.startsWith('event: ')) event = line.slice('event: '.length);
          else if (line.startsWith('data: ')) data.push(line.slice('data: '.length));
        }
        if (data.length > 0) return { event, data: JSON.parse(data.join('\n')) as unknown };
      }
    },
    cancel: () => reader.cancel(),
  };
}

export interface StreamChannelClient {
  readonly channelId: string;
  readonly events: SseReader;
  subscribe(id: string, path: string): Promise<Response>;
  unsubscribe(id: string): Promise<Response>;
  /** Drops the channel connection, as a closed browser tab would. */
  disconnect(): void;
}

/** Opens a stream channel against a running studio server and waits for its `ready` event — for route tests. */
export async function openStreamChannel(baseUrl: string): Promise<StreamChannelClient> {
  const controller = new AbortController();
  const res = await fetch(`${baseUrl}${STREAM_CHANNEL_PATH}`, { signal: controller.signal });
  const events = createSseReader(res);
  const ready = await events.next();
  if (ready?.event !== 'ready') throw new Error(`openStreamChannel: expected "ready", got ${JSON.stringify(ready)}`);
  const { channelId } = ready.data as StreamChannelReady;
  const subscriptions = `${baseUrl}${STREAM_CHANNEL_PATH}/${channelId}/subscriptions`;

  return {
    channelId,
    events,
    subscribe: (id, path) =>
      fetch(subscriptions, {
        method: 'POST',
        headers: { 'content-type': 'application/json' },
        body: JSON.stringify({ id, path }),
      }),
    unsubscribe: (id) => fetch(`${subscriptions}/${encodeURIComponent(id)}`, { method: 'DELETE' }),
    disconnect: () => controller.abort(),
  };
}
