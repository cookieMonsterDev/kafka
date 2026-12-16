import { randomUUID } from 'node:crypto';
import type { IncomingMessage, ServerResponse } from 'node:http';
import type { StreamChannelReady, StreamEnd, StreamFrame, StreamSubscription } from '../shared/contracts/stream';
import { HttpError } from './json';
import { matchSegments, splitPath, type RouteParams, type Router } from './router';
import { openSseStream, type SseStream } from './sse';

/**
 * Runs one live stream: sends events on `stream` and calls `stream.close()` when it has nothing
 * more to send. Once `signal` aborts — the subscriber left, or the stream closed — it must stop
 * and release whatever it holds (bus listeners, consumers, timers).
 */
export type StreamStart = (stream: SseStream, signal: AbortSignal) => void | Promise<void>;

/**
 * Validates a stream request and returns how to start it. It rejects (with an {@link HttpError},
 * or any error `mapErrorToApiError` knows) before anything is streamed, so the stream's own `GET`
 * route and a stream channel subscription answer a bad request with the same status and body.
 */
export type StreamSource = (params: RouteParams, url: URL) => StreamStart | Promise<StreamStart>;

const MAX_SUBSCRIPTIONS_PER_CHANNEL = 64;

interface StreamChannel {
  readonly stream: SseStream;
  /** Aborting a subscription's controller stops its source; every live and still-starting subscription is here. */
  readonly subscriptions: Map<string, AbortController>;
}

interface MatchedSource {
  readonly source: StreamSource;
  readonly params: RouteParams;
}

async function runStream(start: StreamStart, stream: SseStream, signal: AbortSignal): Promise<void> {
  try {
    await start(stream, signal);
  } catch {
    stream.close();
  }
}

/**
 * Multiplexes the studio's live streams over stream channels: one SSE connection per browser that
 * carries every stream it subscribed to as `frame` events, so open streams don't use up the
 * browser's few HTTP/1.1 connections per origin.
 */
export class StreamHub {
  private readonly sources: { readonly pattern: readonly string[]; readonly source: StreamSource }[] = [];
  private readonly channels = new Map<string, StreamChannel>();

  /** Makes `source` available to channel subscriptions whose path matches `pattern` (`/api/topics/:name/tail`). */
  register(pattern: string, source: StreamSource): void {
    this.sources.push({ pattern: splitPath(pattern), source });
  }

  /** Opens a channel on this response; it lives until the connection closes or {@link dispose} runs. */
  open(req: IncomingMessage, res: ServerResponse): void {
    const channelId = randomUUID();
    const subscriptions = new Map<string, AbortController>();
    const stream = openSseStream(req, res, () => {
      this.channels.delete(channelId);
      for (const controller of subscriptions.values()) controller.abort();
      subscriptions.clear();
    });
    this.channels.set(channelId, { stream, subscriptions });
    const ready: StreamChannelReady = { channelId };
    stream.send('ready', ready);
  }

  /**
   * Starts the stream at `path` on the channel. Resolves once it has started; its first frames may
   * already be on the channel by then. Rejects with the source's own error when the source rejects.
   */
  async subscribe(channelId: string, subscription: StreamSubscription): Promise<void> {
    const { id, path } = subscription;
    const channel = this.requireChannel(channelId);
    if (channel.subscriptions.has(id)) {
      throw new HttpError(409, 'duplicate_subscription', `subscription "${id}" is already active on this channel`);
    }
    if (channel.subscriptions.size >= MAX_SUBSCRIPTIONS_PER_CHANNEL) {
      throw new HttpError(
        429,
        'subscription_limit',
        `a stream channel holds at most ${String(MAX_SUBSCRIPTIONS_PER_CHANNEL)} subscriptions`,
      );
    }

    const url = new URL(path, 'http://studio.internal');
    const matched = this.match(url.pathname);
    if (matched === undefined) throw new HttpError(404, 'not_found', `no stream for ${url.pathname}`);

    // Reserved before the source runs, so a concurrent duplicate is rejected and an unsubscribe or
    // channel close while the source is still validating cancels the start.
    const controller = new AbortController();
    channel.subscriptions.set(id, controller);

    let start: StreamStart;
    try {
      start = await matched.source(matched.params, url);
    } catch (error) {
      if (channel.subscriptions.get(id) === controller) channel.subscriptions.delete(id);
      throw error;
    }
    if (controller.signal.aborted) {
      if (!this.channels.has(channelId)) throw unknownChannel(channelId);
      return;
    }

    const frames: SseStream = {
      send(event, data) {
        if (controller.signal.aborted) return;
        const frame: StreamFrame = { id, event, data };
        channel.stream.send('frame', frame);
      },
      close() {
        if (controller.signal.aborted) return;
        channel.subscriptions.delete(id);
        controller.abort();
        const end: StreamEnd = { id };
        channel.stream.send('end', end);
      },
    };
    void runStream(start, frames, controller.signal);
  }

  /** Stops a subscription. Unknown channels and ids are ignored, so a late or repeated call is harmless. */
  unsubscribe(channelId: string, id: string): void {
    const subscriptions = this.channels.get(channelId)?.subscriptions;
    const controller = subscriptions?.get(id);
    if (subscriptions === undefined || controller === undefined) return;
    subscriptions.delete(id);
    controller.abort();
  }

  /** Closes every open channel and stops all of their subscriptions. */
  dispose(): void {
    for (const channel of [...this.channels.values()]) channel.stream.close();
  }

  private requireChannel(channelId: string): StreamChannel {
    const channel = this.channels.get(channelId);
    if (channel === undefined) throw unknownChannel(channelId);
    return channel;
  }

  private match(pathname: string): MatchedSource | undefined {
    const segments = splitPath(pathname);
    try {
      for (const { pattern, source } of this.sources) {
        const params = matchSegments(pattern, segments);
        if (params !== undefined) return { source, params };
      }
    } catch (error) {
      if (error instanceof URIError) throw new HttpError(400, 'bad_request', 'stream path is not valid URI encoding');
      throw error;
    }
    return undefined;
  }
}

function unknownChannel(channelId: string): HttpError {
  return new HttpError(404, 'unknown_channel', `unknown stream channel "${channelId}"`);
}

/**
 * Serves `source` at `pattern` both ways: as its own `GET` SSE route, and, when a hub is given, as a
 * stream channel subscription path.
 */
export function registerStream(
  router: Router,
  hub: StreamHub | undefined,
  pattern: string,
  source: StreamSource,
): void {
  router.get(pattern, async (req, res, params, url) => {
    const start = await source(params, url);
    const controller = new AbortController();
    const stream = openSseStream(req, res, () => controller.abort());
    await runStream(start, stream, controller.signal);
  });
  hub?.register(pattern, source);
}
