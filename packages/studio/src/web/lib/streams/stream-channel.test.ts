import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';
import { StreamChannel, type EventSourceLike } from './stream-channel';
import type { StreamError, StreamListener } from './types';

class FakeEventSource implements EventSourceLike {
  readyState = 0;
  closed = false;
  private readonly listeners = new Map<string, ((event: MessageEvent) => void)[]>();

  readonly url: string;

  constructor(url: string) {
    this.url = url;
  }

  addEventListener(type: string, listener: (event: MessageEvent) => void): void {
    this.listeners.set(type, [...(this.listeners.get(type) ?? []), listener]);
  }

  close(): void {
    this.closed = true;
    this.readyState = 2;
  }

  emit(type: string, data?: unknown): void {
    if (type !== 'error') this.readyState = 1;
    const event = { data: JSON.stringify(data) } as MessageEvent;
    for (const listener of this.listeners.get(type) ?? []) listener(event);
  }
}

interface FetchCall {
  readonly url: string;
  readonly method: string;
  readonly headers: Headers;
  readonly body: unknown;
  respond(status: number, body?: unknown): Promise<void>;
}

function setup(token: string | null = 'secret', basePath = '') {
  const sources: FakeEventSource[] = [];
  const calls: FetchCall[] = [];
  const onUnauthorized = vi.fn();
  const fetch = vi.fn((url: string, init: RequestInit) => {
    return new Promise<Response>((resolve) => {
      calls.push({
        url,
        method: init.method ?? 'GET',
        headers: new Headers(init.headers),
        body: typeof init.body === 'string' ? (JSON.parse(init.body) as unknown) : undefined,
        async respond(status, body) {
          resolve(new Response(body === undefined ? null : JSON.stringify(body), { status }));
          // Let the channel's `await`s on the response settle.
          await vi.advanceTimersByTimeAsync(0);
        },
      });
    });
  });
  const channel = new StreamChannel({
    token,
    basePath,
    onUnauthorized,
    fetch,
    idleCloseMs: 5_000,
    reopenDelayMs: 3_000,
    createEventSource: (url) => {
      const source = new FakeEventSource(url);
      sources.push(source);
      return source;
    },
  });
  const source = (index = sources.length - 1): FakeEventSource => {
    const found = sources[index];
    if (found === undefined) throw new Error(`no event source #${String(index)}`);
    return found;
  };
  const posts = () => calls.filter((call) => call.method === 'POST');
  return { channel, sources, source, calls, posts, onUnauthorized };
}

function listener() {
  return {
    onFrame: vi.fn<(event: string, data: unknown) => void>(),
    onOpen: vi.fn<() => void>(),
    onDisconnect: vi.fn<() => void>(),
    onEnd: vi.fn<() => void>(),
    onError: vi.fn<(error: StreamError) => void>(),
  } satisfies StreamListener;
}

beforeEach(() => {
  vi.useFakeTimers();
});

afterEach(() => {
  vi.useRealTimers();
});

describe('StreamChannel', () => {
  it('opens the channel without putting a token in the query string and subscribes once it is ready', async () => {
    const { channel, sources, source, posts } = setup('a b');
    const tail = listener();
    channel.subscribe('/api/topics/orders/tail?partition=1', tail);

    expect(sources).toHaveLength(1);
    expect(source().url).toBe('/api/streams');
    expect(posts()).toHaveLength(0);

    source().emit('ready', { channelId: 'c1' });
    const [post] = posts();
    expect(post?.url).toBe('/api/streams/c1/subscriptions');
    expect(post?.body).toEqual({ id: '1', path: '/api/topics/orders/tail?partition=1' });
    expect(post?.headers.get('x-kafka-studio-token')).toBe('a b');
    expect(post?.headers.get('content-type')).toBe('application/json');

    await post?.respond(201, { id: '1' });
    expect(tail.onOpen).toHaveBeenCalledOnce();
  });

  it('shares one connection between subscriptions and posts later ones right away', () => {
    const { channel, sources, source, posts } = setup();
    channel.subscribe('/api/events', listener());
    source().emit('ready', { channelId: 'c1' });
    channel.subscribe('/api/produce/burst/job-1', listener());

    expect(sources).toHaveLength(1);
    expect(posts().map((post) => post.body)).toEqual([
      { id: '1', path: '/api/events' },
      { id: '2', path: '/api/produce/burst/job-1' },
    ]);
  });

  it('routes frames by id, including frames that arrive before the POST answers', async () => {
    const { channel, source, posts } = setup();
    const events = listener();
    const burst = listener();
    channel.subscribe('/api/events', events);
    channel.subscribe('/api/produce/burst/job-1', burst);
    source().emit('ready', { channelId: 'c1' });

    source().emit('frame', { id: '2', event: 'progress', data: { sent: 3 } });
    source().emit('frame', { id: '1', event: 'activity', data: { kind: 'x' } });
    source().emit('frame', { id: '99', event: 'activity', data: {} });

    expect(burst.onFrame).toHaveBeenCalledExactlyOnceWith('progress', { sent: 3 });
    expect(events.onFrame).toHaveBeenCalledExactlyOnceWith('activity', { kind: 'x' });
    expect(events.onOpen).not.toHaveBeenCalled();

    await posts()[0]?.respond(201, { id: '1' });
    expect(events.onOpen).toHaveBeenCalledOnce();
  });

  it('reports the end of a subscription and stops routing its frames', async () => {
    const { channel, source, posts, calls } = setup();
    const burst = listener();
    channel.subscribe('/api/produce/burst/job-1', burst);
    source().emit('ready', { channelId: 'c1' });
    source().emit('frame', { id: '1', event: 'progress', data: { status: 'done' } });
    source().emit('end', { id: '1' });
    source().emit('frame', { id: '1', event: 'progress', data: {} });

    expect(burst.onEnd).toHaveBeenCalledOnce();
    expect(burst.onFrame).toHaveBeenCalledOnce();

    // Already closed by the server: the late 201 neither opens it nor needs a DELETE.
    await posts()[0]?.respond(201, { id: '1' });
    expect(burst.onOpen).not.toHaveBeenCalled();
    expect(calls.filter((call) => call.method === 'DELETE')).toHaveLength(0);
  });

  it('resubscribes every active subscription after a reconnect', async () => {
    const { channel, source, posts } = setup();
    const events = listener();
    const stopped = listener();
    channel.subscribe('/api/events', events);
    const stop = channel.subscribe('/api/topics/orders/tail', stopped);
    source().emit('ready', { channelId: 'c1' });
    await posts()[0]?.respond(201, { id: '1' });
    await posts()[1]?.respond(201, { id: '2' });
    stop();

    source().emit('error');
    expect(events.onDisconnect).toHaveBeenCalledOnce();
    expect(stopped.onDisconnect).not.toHaveBeenCalled();

    source().emit('ready', { channelId: 'c2' });
    const resubscribe = posts().filter((post) => post.url === '/api/streams/c2/subscriptions');
    expect(resubscribe.map((post) => post.body)).toEqual([{ id: '1', path: '/api/events' }]);
    await resubscribe[0]?.respond(201, { id: '1' });
    expect(events.onOpen).toHaveBeenCalledTimes(2);
  });

  it('ignores an answer from a channel that has since been replaced', async () => {
    const { channel, source, posts } = setup();
    const events = listener();
    channel.subscribe('/api/events', events);
    source().emit('ready', { channelId: 'c1' });
    source().emit('error');
    source().emit('ready', { channelId: 'c2' });

    await posts()[0]?.respond(404, { error: { code: 'unknown_channel', message: 'gone' } });
    expect(events.onError).not.toHaveBeenCalled();
    await posts()[1]?.respond(201, { id: '1' });
    expect(events.onOpen).toHaveBeenCalledOnce();
  });

  it('reconnects when the server no longer knows the current channel', async () => {
    const { channel, sources, source, posts } = setup();
    const events = listener();
    channel.subscribe('/api/events', events);
    source().emit('ready', { channelId: 'c1' });
    await posts()[0]?.respond(404, { error: { code: 'unknown_channel', message: 'gone' } });

    expect(events.onError).not.toHaveBeenCalled();
    expect(source(0).closed).toBe(true);
    expect(sources).toHaveLength(2);
    source().emit('ready', { channelId: 'c2' });
    expect(posts()[1]?.url).toBe('/api/streams/c2/subscriptions');
  });

  it('reports a rejected subscription as final', async () => {
    const { channel, source, posts } = setup();
    const terminal = listener();
    channel.subscribe('/api/terminal/sessions/t1/events', terminal);
    source().emit('ready', { channelId: 'c1' });
    await posts()[0]?.respond(404, { error: { code: 'session_closed', message: 'Terminal session has ended.' } });

    expect(terminal.onError).toHaveBeenCalledWith({
      status: 404,
      code: 'session_closed',
      message: 'Terminal session has ended.',
    });
    source().emit('error');
    source().emit('ready', { channelId: 'c2' });
    expect(posts()).toHaveLength(1);
  });

  it('rejects the session on a 401', async () => {
    const { channel, source, posts, onUnauthorized } = setup();
    const events = listener();
    channel.subscribe('/api/events', events);
    source().emit('ready', { channelId: 'c1' });
    await posts()[0]?.respond(401, { error: { code: 'unauthorized', message: 'bad token' } });

    expect(onUnauthorized).toHaveBeenCalledOnce();
    expect(events.onError).toHaveBeenCalledWith({ status: 401, code: 'unauthorized', message: 'bad token' });
  });

  it('checks the session when the connection fails', async () => {
    const { channel, source, calls, onUnauthorized } = setup();
    channel.subscribe('/api/events', listener());
    source().emit('error');

    const health = calls.find((call) => call.url === '/api/health');
    expect(health?.headers.get('x-kafka-studio-token')).toBe('secret');
    await health?.respond(401, { error: { code: 'unauthorized', message: 'bad token' } });
    expect(onUnauthorized).toHaveBeenCalledOnce();
  });

  it('reopens a connection the browser gave up on', async () => {
    const { channel, sources, source } = setup();
    channel.subscribe('/api/events', listener());
    source().readyState = 2;
    source().emit('error');

    expect(sources).toHaveLength(1);
    await vi.advanceTimersByTimeAsync(3_000);
    expect(sources).toHaveLength(2);
  });

  it('keeps the reopen delay when a stream subscribes while a reopen is scheduled', async () => {
    const { channel, sources, source } = setup();
    channel.subscribe('/api/events', listener());
    source().readyState = 2;
    source().emit('error');
    channel.subscribe('/api/topics/orders/tail', listener());

    expect(sources).toHaveLength(1);
    await vi.advanceTimersByTimeAsync(3_000);
    expect(sources).toHaveLength(2);
  });

  it('deletes a stopped subscription, also when its POST answers after the stop', async () => {
    const { channel, source, posts, calls } = setup();
    const stopOpen = channel.subscribe('/api/events', listener());
    const stopPending = channel.subscribe('/api/topics/orders/tail', listener());
    source().emit('ready', { channelId: 'c1' });
    await posts()[0]?.respond(201, { id: '1' });

    stopOpen();
    stopPending();
    const deletes = () => calls.filter((call) => call.method === 'DELETE').map((call) => call.url);
    expect(deletes()).toEqual(['/api/streams/c1/subscriptions/1']);

    await posts()[1]?.respond(201, { id: '2' });
    expect(deletes()).toEqual(['/api/streams/c1/subscriptions/1', '/api/streams/c1/subscriptions/2']);
    expect(calls.find((call) => call.method === 'DELETE')?.headers.get('x-kafka-studio-token')).toBe('secret');
  });

  it('closes the connection after it has been idle, and reopens it for a new subscription', async () => {
    const { channel, sources, source } = setup();
    const stop = channel.subscribe('/api/events', listener());
    source().emit('ready', { channelId: 'c1' });
    stop();

    await vi.advanceTimersByTimeAsync(4_000);
    channel.subscribe('/api/events', listener())();
    await vi.advanceTimersByTimeAsync(4_000);
    expect(source(0).closed).toBe(false);

    await vi.advanceTimersByTimeAsync(1_000);
    expect(source(0).closed).toBe(true);

    channel.subscribe('/api/events', listener());
    expect(sources).toHaveLength(2);
  });

  it('opens the channel without a token query when there is no token', () => {
    const { channel, source } = setup(null);
    channel.subscribe('/api/events', listener());
    expect(source().url).toBe('/api/streams');
  });

  it('prefixes stream channel, subscription, and health URLs with basePath', () => {
    const { channel, source, posts, calls } = setup(null, '/kafka');
    channel.subscribe('/api/events', listener());
    expect(source().url).toBe('/kafka/api/streams');

    source().emit('ready', { channelId: 'c1' });
    expect(posts()[0]?.url).toBe('/kafka/api/streams/c1/subscriptions');
    expect(posts()[0]?.body).toEqual({ id: '1', path: '/api/events' });

    source().emit('error');
    expect(calls.some((call) => call.url === '/kafka/api/health')).toBe(true);
  });

  it('recovers and reconnects active subscriptions after resetSession() following a 401', async () => {
    const { channel, sources, source, posts, onUnauthorized } = setup(null);
    channel.subscribe('/api/events', listener());
    source().emit('ready', { channelId: 'c1' });
    await posts()[0]?.respond(401, { error: { code: 'unauthorized', message: 'expired' } });
    expect(onUnauthorized).toHaveBeenCalledOnce();

    // New subscriptions stay paused while unauthorized, then reconnect once resetSession() runs.
    channel.subscribe('/api/topics/orders/tail', listener());
    expect(sources).toHaveLength(1);

    channel.resetSession();
    expect(sources).toHaveLength(2);
    source().emit('ready', { channelId: 'c2' });
    expect(posts().at(-1)?.url).toBe('/api/streams/c2/subscriptions');
  });
});
