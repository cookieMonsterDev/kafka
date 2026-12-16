import { describe, expect, it, vi } from 'vitest';
import { StreamWorkerHub, type HubChannel, type HubPort } from './stream-worker-hub';
import type { StreamListener } from './types';
import type { WorkerMessage } from './worker-protocol';

interface FakeSubscription {
  readonly path: string;
  readonly listener: StreamListener;
  stopped: boolean;
}

class FakeChannel implements HubChannel {
  readonly subscriptions: FakeSubscription[] = [];
  disposed = false;
  resetCount = 0;
  readonly token: string | null;
  readonly onUnauthorized: () => void;

  constructor(token: string | null, onUnauthorized: () => void) {
    this.token = token;
    this.onUnauthorized = onUnauthorized;
  }

  subscribe(path: string, listener: StreamListener): () => void {
    const subscription: FakeSubscription = { path, listener, stopped: false };
    this.subscriptions.push(subscription);
    return () => {
      subscription.stopped = true;
    };
  }

  dispose(): void {
    this.disposed = true;
  }

  resetSession(): void {
    this.resetCount += 1;
  }

  active(): FakeSubscription[] {
    return this.subscriptions.filter((subscription) => !subscription.stopped);
  }
}

class FakePort implements HubPort {
  readonly messages: WorkerMessage[] = [];
  closed = false;

  postMessage(message: WorkerMessage): void {
    this.messages.push(message);
  }

  close(): void {
    this.closed = true;
  }
}

function setup(options: { supported?: boolean } = {}) {
  const channels: FakeChannel[] = [];
  const locks = new Map<string, () => void>();
  const hub = new StreamWorkerHub({
    createChannel: (token, onUnauthorized) => {
      const channel = new FakeChannel(token, onUnauthorized);
      channels.push(channel);
      return channel;
    },
    requestLock: (name, onAcquired) => locks.set(name, onAcquired),
    ...options,
  });
  const tab = (token: string | null = 'token') => {
    const port = new FakePort();
    const send = hub.connect(port);
    send({ type: 'hello', token });
    return { port, send };
  };
  const channel = (index = 0): FakeChannel => {
    const found = channels[index];
    if (found === undefined) throw new Error(`no channel #${String(index)}`);
    return found;
  };
  return { channels, channel, locks, tab };
}

describe('StreamWorkerHub', () => {
  it('shares one channel among tabs with the same token, keeping their ids apart', () => {
    const { channels, channel, tab } = setup();
    const first = tab();
    const second = tab();
    first.send({ type: 'subscribe', id: 1, path: '/api/events' });
    second.send({ type: 'subscribe', id: 1, path: '/api/topics/orders/tail' });

    expect(channels).toHaveLength(1);
    const [events, orders] = channel().subscriptions;
    orders?.listener.onFrame('message', { offset: '1' });
    events?.listener.onOpen?.();

    expect(second.port.messages).toEqual([{ type: 'frame', id: 1, event: 'message', data: { offset: '1' } }]);
    expect(first.port.messages).toEqual([{ type: 'open', id: 1 }]);
  });

  it('gives each token its own channel and reports a rejected token only to its tabs', () => {
    const { channels, channel, tab } = setup();
    const current = tab('new');
    const stale = tab('old');
    current.send({ type: 'subscribe', id: 1, path: '/api/events' });
    stale.send({ type: 'subscribe', id: 1, path: '/api/events' });

    expect(channels.map((created) => created.token)).toEqual(['new', 'old']);
    channel(1).onUnauthorized();
    expect(stale.port.messages).toEqual([{ type: 'unauthorized' }]);
    expect(current.port.messages).toEqual([]);

    const lateStale = tab('old');
    expect(lateStale.port.messages).toEqual([{ type: 'unauthorized' }]);

    stale.send({ type: 'reset' });
    expect(channel(1).resetCount).toBe(1);
    const recovered = tab('old');
    expect(recovered.port.messages).toEqual([]);
  });

  it('forwards disconnect, end, and error, and forgets ended subscriptions', () => {
    const { channel, tab } = setup();
    const { port, send } = tab();
    send({ type: 'subscribe', id: 1, path: '/api/produce/burst/job-1' });
    send({ type: 'subscribe', id: 2, path: '/api/terminal/sessions/t1/events' });
    const [burst, terminal] = channel().subscriptions;

    burst?.listener.onDisconnect?.();
    burst?.listener.onEnd?.();
    terminal?.listener.onError?.({ status: 404, code: 'session_closed', message: 'ended' });
    expect(port.messages).toEqual([
      { type: 'disconnect', id: 1 },
      { type: 'end', id: 1 },
      { type: 'error', id: 2, error: { status: 404, code: 'session_closed', message: 'ended' } },
    ]);

    // An id freed by the end can be used again.
    send({ type: 'subscribe', id: 1, path: '/api/events' });
    expect(channel().subscriptions).toHaveLength(3);
  });

  it('stops a subscription on unsubscribe and ignores a duplicate id', () => {
    const { channel, tab } = setup();
    const { send } = tab();
    send({ type: 'subscribe', id: 1, path: '/api/events' });
    send({ type: 'subscribe', id: 1, path: '/api/events' });
    expect(channel().subscriptions).toHaveLength(1);

    send({ type: 'unsubscribe', id: 1 });
    expect(channel().active()).toHaveLength(0);
  });

  it('releases a tab on goodbye and disposes a channel no tab uses', () => {
    const { channel, channels, tab } = setup();
    const first = tab();
    const second = tab();
    first.send({ type: 'subscribe', id: 1, path: '/api/events' });
    second.send({ type: 'subscribe', id: 1, path: '/api/events' });

    first.send({ type: 'goodbye' });
    expect(first.port.closed).toBe(true);
    expect(channel().active()).toHaveLength(1);
    expect(channel().disposed).toBe(false);

    first.send({ type: 'subscribe', id: 2, path: '/api/events' });
    expect(channel().subscriptions).toHaveLength(2);

    second.send({ type: 'goodbye' });
    expect(channel().disposed).toBe(true);
    tab();
    expect(channels).toHaveLength(2);
  });

  it("releases a tab's subscriptions once its lock is granted to the worker", () => {
    const { channel, locks, tab } = setup();
    const { port, send } = tab();
    send({ type: 'subscribe', id: 1, path: '/api/events' });
    send({ type: 'lock', name: 'tab-1' });

    expect(channel().active()).toHaveLength(1);
    locks.get('tab-1')?.();
    expect(channel().active()).toHaveLength(0);
    expect(port.closed).toBe(true);
  });

  it('ignores the grant of a lock the tab has since replaced', () => {
    const { channel, locks, tab } = setup();
    const { send } = tab();
    send({ type: 'subscribe', id: 1, path: '/api/events' });
    send({ type: 'lock', name: 'tab-1' });
    send({ type: 'lock', name: 'tab-2' });

    locks.get('tab-1')?.();
    expect(channel().active()).toHaveLength(1);
  });

  it('turns tabs away when the worker cannot stream', () => {
    const { channels, tab } = setup({ supported: false });
    const { port, send } = tab();
    send({ type: 'subscribe', id: 1, path: '/api/events' });

    expect(port.messages).toEqual([{ type: 'unsupported' }]);
    expect(port.closed).toBe(true);
    expect(channels).toHaveLength(0);
  });

  it('ignores subscriptions before hello', () => {
    const createChannel = vi.fn((token: string | null, onUnauthorized: () => void) => {
      return new FakeChannel(token, onUnauthorized);
    });
    const hub = new StreamWorkerHub({ createChannel });
    hub.connect(new FakePort())({ type: 'subscribe', id: 1, path: '/api/events' });
    expect(createChannel).not.toHaveBeenCalled();
  });
});
