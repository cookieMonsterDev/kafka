import type {
  STREAM_CHANNEL_PATH,
  StreamChannelReady,
  StreamEnd,
  StreamFrame,
  StreamSubscription,
} from '../../../shared/contracts/stream';
import type { StreamError, StreamListener, StreamTransport } from './types';

// Typed against the contract but not imported from it: that module pulls zod into the worker bundle.
const CHANNEL_PATH: typeof STREAM_CHANNEL_PATH = '/api/streams';
const TOKEN_HEADER = 'x-kafka-studio-token';
const EVENT_SOURCE_CLOSED = 2;
const DEFAULT_IDLE_CLOSE_MS = 5_000;
const DEFAULT_REOPEN_DELAY_MS = 3_000;

/** The part of `EventSource` the channel uses. */
export interface EventSourceLike {
  readonly readyState: number;
  addEventListener(type: string, listener: (event: MessageEvent) => void): void;
  close(): void;
}

export interface StreamChannelOptions {
  /** Optional token header for direct callers; browsers authenticate via the HttpOnly session cookie and never send `?token=` in URLs. */
  readonly token: string | null;
  /** Optional base path prefix (`''` for root, or `'/kafka'`). */
  readonly basePath?: string;
  /** Called once when the server rejects the session. */
  readonly onUnauthorized: () => void;
  /** Defaults to the global `EventSource`, looked up on every call so a page can replace it. */
  readonly createEventSource?: (url: string) => EventSourceLike;
  /** Defaults to the global `fetch`, looked up on every call. */
  readonly fetch?: (url: string, init: RequestInit) => Promise<Response>;
  /** How long the channel stays connected with no subscriptions. */
  readonly idleCloseMs?: number;
  /** Delay before reopening a channel the browser gave up on (a non-200 answer). */
  readonly reopenDelayMs?: number;
}

interface Subscription {
  readonly id: string;
  readonly path: string;
  readonly listener: StreamListener;
  /** Accepted on the current channel. */
  open: boolean;
  /** Unsubscribed, ended, or rejected. */
  done: boolean;
  ended: boolean;
}

interface ErrorEnvelope {
  readonly error?: { readonly code?: string; readonly message?: string };
}

function parse<T>(event: MessageEvent): T | null {
  try {
    return JSON.parse(String(event.data)) as T;
  } catch {
    return null;
  }
}

/**
 * Carries any number of live streams over one connection to the server's stream channel
 * (`/api/streams`). Every reconnect gets a new channel on which the server has none of the old
 * subscriptions, so each `ready` subscribes again to everything still active.
 */
export class StreamChannel implements StreamTransport {
  private readonly options: StreamChannelOptions;
  private readonly subscriptions = new Map<string, Subscription>();
  private source: EventSourceLike | null = null;
  private channelId: string | null = null;
  private nextId = 0;
  private idleTimer: ReturnType<typeof setTimeout> | null = null;
  private reopenTimer: ReturnType<typeof setTimeout> | null = null;
  private checkingSession = false;
  private unauthorized = false;
  private disposed = false;

  constructor(options: StreamChannelOptions) {
    this.options = options;
  }

  subscribe(path: string, listener: StreamListener): () => void {
    this.nextId += 1;
    const subscription: Subscription = {
      id: String(this.nextId),
      path,
      listener,
      open: false,
      done: false,
      ended: false,
    };
    this.subscriptions.set(subscription.id, subscription);
    this.cancelIdleClose();
    // A scheduled reopen connects it too, after the delay that spares a failing server.
    if (this.source === null && this.reopenTimer === null) this.connect();
    else if (this.channelId !== null) void this.post(subscription, this.channelId);
    return () => this.unsubscribe(subscription);
  }

  /** Closes the connection and forgets every subscription without notifying them. */
  dispose(): void {
    this.disposed = true;
    this.subscriptions.clear();
    this.cancelIdleClose();
    if (this.reopenTimer !== null) clearTimeout(this.reopenTimer);
    this.reopenTimer = null;
    this.close();
  }

  /** Clears a latched unauthorized state after in-app re-authentication and reconnects if needed. */
  resetSession(): void {
    if (this.disposed) return;
    const wasUnauthorized = this.unauthorized;
    this.unauthorized = false;
    this.checkingSession = false;
    if (wasUnauthorized) {
      if (this.reopenTimer !== null) clearTimeout(this.reopenTimer);
      this.reopenTimer = null;
      this.close();
      if (this.subscriptions.size > 0) this.connect();
    }
  }

  private unsubscribe(subscription: Subscription): void {
    if (subscription.done) return;
    subscription.done = true;
    this.subscriptions.delete(subscription.id);
    // A subscription still being accepted is deleted once its POST answers (see `post`).
    if (subscription.open && this.channelId !== null) this.remove(this.channelId, subscription.id);
    this.scheduleIdleClose();
  }

  private connect(): void {
    if (this.disposed || this.unauthorized) return;
    const create = this.options.createEventSource ?? ((url: string) => new EventSource(url));
    const source = create(this.apiUrl(CHANNEL_PATH));
    this.source = source;
    source.addEventListener('ready', (event) => {
      if (this.source === source) this.handleReady(event);
    });
    source.addEventListener('frame', (event) => {
      if (this.source === source) this.handleFrame(event);
    });
    source.addEventListener('end', (event) => {
      if (this.source === source) this.handleEnd(event);
    });
    source.addEventListener('error', () => {
      if (this.source === source) this.handleError(source);
    });
  }

  private close(): void {
    this.source?.close();
    this.source = null;
    this.channelId = null;
  }

  private handleReady(event: MessageEvent): void {
    const ready = parse<StreamChannelReady>(event);
    if (ready === null || typeof ready.channelId !== 'string') return;
    this.channelId = ready.channelId;
    for (const subscription of this.subscriptions.values()) {
      subscription.open = false;
      void this.post(subscription, ready.channelId);
    }
  }

  private handleFrame(event: MessageEvent): void {
    const frame = parse<StreamFrame>(event);
    if (frame === null) return;
    this.subscriptions.get(frame.id)?.listener.onFrame(frame.event, frame.data);
  }

  private handleEnd(event: MessageEvent): void {
    const end = parse<StreamEnd>(event);
    const subscription = end === null ? undefined : this.subscriptions.get(end.id);
    if (subscription === undefined) return;
    subscription.ended = true;
    this.finish(subscription);
    subscription.listener.onEnd?.();
  }

  private handleError(source: EventSourceLike): void {
    this.channelId = null;
    this.markDisconnected();
    this.checkSession();
    // `EventSource` retries a dropped connection itself but gives up on a non-200 answer.
    if (source.readyState === EVENT_SOURCE_CLOSED) {
      this.close();
      this.scheduleReopen();
    }
  }

  private markDisconnected(): void {
    for (const subscription of this.subscriptions.values()) {
      if (!subscription.open) continue;
      subscription.open = false;
      subscription.listener.onDisconnect?.();
    }
  }

  private finish(subscription: Subscription): void {
    subscription.done = true;
    this.subscriptions.delete(subscription.id);
    this.scheduleIdleClose();
  }

  private async post(subscription: Subscription, channelId: string): Promise<void> {
    const body: StreamSubscription = { id: subscription.id, path: subscription.path };
    let response: Response;
    try {
      response = await this.fetch(this.apiUrl(`${CHANNEL_PATH}/${encodeURIComponent(channelId)}/subscriptions`), {
        method: 'POST',
        headers: this.headers({ 'content-type': 'application/json' }),
        body: JSON.stringify(body),
      });
    } catch {
      // The channel connection fails too, and its next `ready` subscribes again.
      return;
    }
    if (channelId !== this.channelId) return;
    if (response.ok) {
      if (subscription.done) {
        if (!subscription.ended) this.remove(channelId, subscription.id);
        return;
      }
      subscription.open = true;
      subscription.listener.onOpen?.();
      return;
    }

    const envelope = (await response.json().catch(() => null)) as ErrorEnvelope | null;
    const code = envelope?.error?.code ?? 'unknown';
    if (channelId !== this.channelId) return;
    if (response.status === 404 && code === 'unknown_channel') {
      // The server has dropped this channel; a fresh connection gets a new one.
      this.close();
      this.markDisconnected();
      this.connect();
      return;
    }
    if (response.status === 401) this.reject();
    if (subscription.done) return;
    this.finish(subscription);
    const error: StreamError = {
      status: response.status,
      code,
      message: envelope?.error?.message ?? `subscribing to ${subscription.path} failed with ${String(response.status)}`,
    };
    subscription.listener.onError?.(error);
  }

  private remove(channelId: string, id: string): void {
    void this.fetch(
      this.apiUrl(`${CHANNEL_PATH}/${encodeURIComponent(channelId)}/subscriptions/${encodeURIComponent(id)}`),
      {
        method: 'DELETE',
        headers: this.headers(),
      },
    ).catch(() => {});
  }

  /** `EventSource` hides HTTP statuses; a health read tells an expired session from a network blip. */
  private checkSession(): void {
    if (this.checkingSession || this.unauthorized) return;
    this.checkingSession = true;
    void this.fetch(this.apiUrl('/api/health'), { headers: this.headers() })
      .then((response) => {
        if (response.status === 401) this.reject();
      })
      .catch(() => {})
      .finally(() => {
        this.checkingSession = false;
      });
  }

  private reject(): void {
    if (this.unauthorized) return;
    this.unauthorized = true;
    this.options.onUnauthorized();
  }

  private scheduleReopen(): void {
    if (this.reopenTimer !== null || this.disposed) return;
    this.reopenTimer = setTimeout(() => {
      this.reopenTimer = null;
      if (this.source === null && this.subscriptions.size > 0) this.connect();
    }, this.options.reopenDelayMs ?? DEFAULT_REOPEN_DELAY_MS);
  }

  private scheduleIdleClose(): void {
    if (this.subscriptions.size > 0 || this.idleTimer !== null) return;
    this.idleTimer = setTimeout(() => {
      this.idleTimer = null;
      if (this.subscriptions.size === 0) this.close();
    }, this.options.idleCloseMs ?? DEFAULT_IDLE_CLOSE_MS);
  }

  private cancelIdleClose(): void {
    if (this.idleTimer !== null) clearTimeout(this.idleTimer);
    this.idleTimer = null;
  }

  private apiUrl(path: string): string {
    const basePath = this.options.basePath ?? '';
    return basePath === '' ? path : `${basePath}${path}`;
  }

  private fetch(url: string, init: RequestInit): Promise<Response> {
    return this.options.fetch === undefined ? fetch(url, init) : this.options.fetch(url, init);
  }

  private headers(init?: Record<string, string>): Headers {
    const headers = new Headers(init);
    if (this.options.token !== null) headers.set(TOKEN_HEADER, this.options.token);
    return headers;
  }
}
