import { describe, expect, it, vi } from 'vitest';
import type { MessageRecord } from '../../shared/contracts/message';
import { startMessageTail, type MessageTailHandlers } from './message-tail';
import type { StreamListener } from './streams';

interface FakeSubscription {
  readonly path: string;
  readonly listener: StreamListener;
  stopped: boolean;
}

function setup(url = '/api/topics/orders/tail') {
  const subscriptions: FakeSubscription[] = [];
  const subscribe = (path: string, listener: StreamListener) => {
    const subscription: FakeSubscription = { path, listener, stopped: false };
    subscriptions.push(subscription);
    return () => {
      subscription.stopped = true;
    };
  };
  const handlers = {
    onMessage: vi.fn<MessageTailHandlers['onMessage']>(),
    onDropped: vi.fn<MessageTailHandlers['onDropped']>(),
    onMissed: vi.fn<MessageTailHandlers['onMissed']>(),
    onError: vi.fn<MessageTailHandlers['onError']>(),
  };
  const stop = startMessageTail(url, handlers, subscribe);
  const current = (): FakeSubscription => {
    const found = subscriptions.at(-1);
    if (found === undefined) throw new Error('no subscription');
    return found;
  };
  return { subscriptions, handlers, stop, current };
}

function message(partition: number, offset: number): MessageRecord {
  return { partition, offset: String(offset), timestamp: '0', key: null, value: null, headers: {}, size: 0 };
}

function start(...positions: [partition: number, offset: number][]) {
  return { positions: positions.map(([partition, offset]) => ({ partition, offset: String(offset) })) };
}

async function disconnect(subscription: FakeSubscription): Promise<void> {
  subscription.listener.onDisconnect?.();
  await Promise.resolve();
}

describe('startMessageTail', () => {
  it('forwards messages and dropped counts', () => {
    const { current, handlers } = setup();
    current().listener.onFrame('start', start([0, 0]));
    current().listener.onFrame('message', message(0, 0));
    current().listener.onFrame('gap', { dropped: 3 });

    expect(handlers.onMessage).toHaveBeenCalledExactlyOnceWith(message(0, 0));
    expect(handlers.onDropped).toHaveBeenCalledExactlyOnceWith(3);
  });

  it('resumes every partition from its next offset after a disconnect', async () => {
    const { subscriptions, current, handlers } = setup();
    const first = current();
    first.listener.onFrame('start', start([0, 0], [1, 4]));
    first.listener.onFrame('message', message(0, 8));

    await disconnect(first);

    expect(first.stopped).toBe(true);
    expect(subscriptions).toHaveLength(2);
    expect(current().path).toBe(`/api/topics/orders/tail?resume=${encodeURIComponent('0:9,1:4')}`);

    current().listener.onFrame('start', start([0, 9], [1, 4]));
    current().listener.onFrame('message', message(0, 9));
    expect(handlers.onMessage).toHaveBeenLastCalledWith(message(0, 9));
    expect(handlers.onMissed).not.toHaveBeenCalled();
  });

  it('reconnects to the plain url when nothing has started yet', async () => {
    const { current } = setup();
    await disconnect(current());

    expect(current().path).toBe('/api/topics/orders/tail');
  });

  it('reports the offsets a restarted stream skipped', async () => {
    const { current, handlers } = setup('/api/topics/orders/tail?partition=0');
    current().listener.onFrame('start', start([0, 0]));
    current().listener.onFrame('message', message(0, 8));
    await disconnect(current());
    expect(current().path).toBe('/api/topics/orders/tail?partition=0&resume=0%3A9');

    // The records were deleted while the stream was down, so the server starts at the low watermark.
    current().listener.onFrame('start', start([0, 18]));

    expect(handlers.onMissed).toHaveBeenCalledExactlyOnceWith({ partition: 0, from: '9', to: '17' });
  });

  it('skips records already shown when a restarted stream starts earlier', async () => {
    const { current, handlers } = setup();
    current().listener.onFrame('start', start([0, 0]));
    current().listener.onFrame('message', message(0, 12));
    await disconnect(current());

    // An older resume position the transport replayed by itself.
    current().listener.onFrame('start', start([0, 9]));
    for (const offset of [9, 12, 13]) current().listener.onFrame('message', message(0, offset));

    expect(handlers.onMessage.mock.calls.map(([record]) => record.offset)).toEqual(['12', '13']);
    expect(handlers.onMissed).not.toHaveBeenCalled();
  });

  it('does not reconnect a tail that failed', async () => {
    const { subscriptions, current } = setup();
    current().listener.onFrame('tail-error', { message: 'boom' });
    await disconnect(current());

    expect(subscriptions).toHaveLength(1);
  });

  it('ignores a disconnect that arrives after it was stopped', async () => {
    const { subscriptions, current, stop } = setup();
    const first = current();
    stop();
    await disconnect(first);

    expect(first.stopped).toBe(true);
    expect(subscriptions).toHaveLength(1);
  });

  it('reports a tail failure once, and a plain end as an error', () => {
    const failed = setup();
    failed.current().listener.onFrame('tail-error', { message: 'boom' });
    failed.current().listener.onEnd?.();
    expect(failed.handlers.onError).toHaveBeenCalledExactlyOnceWith('boom');

    const ended = setup();
    ended.current().listener.onEnd?.();
    expect(ended.handlers.onError).toHaveBeenCalledExactlyOnceWith('the tail stream ended');
  });
});
