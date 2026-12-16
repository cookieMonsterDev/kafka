import { describe, expect, it, vi } from 'vitest';
import type { StreamError, StreamListener } from './types';
import {
  WorkerStreamClient,
  type LocksLike,
  type PageLifecycle,
  type SharedWorkerLike,
  type TabPort,
} from './worker-client';
import type { TabMessage, WorkerMessage } from './worker-protocol';

class FakePort implements TabPort {
  readonly sent: TabMessage[] = [];
  closed = false;
  private listener: ((event: MessageEvent<WorkerMessage>) => void) | null = null;

  postMessage(message: TabMessage): void {
    this.sent.push(message);
  }

  addEventListener(_type: 'message', listener: (event: MessageEvent<WorkerMessage>) => void): void {
    this.listener = listener;
  }

  start(): void {}

  close(): void {
    this.closed = true;
  }

  receive(message: WorkerMessage): void {
    this.listener?.({ data: message } as MessageEvent<WorkerMessage>);
  }
}

class FakeWorker implements SharedWorkerLike {
  readonly port = new FakePort();
  private onError: (() => void) | null = null;

  addEventListener(_type: 'error', listener: () => void): void {
    this.onError = listener;
  }

  fail(): void {
    this.onError?.();
  }
}

class FakePage implements PageLifecycle {
  private readonly listeners = new Map<string, (event: PageTransitionEvent) => void>();

  addEventListener(type: 'pagehide' | 'pageshow', listener: (event: PageTransitionEvent) => void): void {
    this.listeners.set(type, listener);
  }

  removeEventListener(type: 'pagehide' | 'pageshow'): void {
    this.listeners.delete(type);
  }

  emit(type: 'pagehide' | 'pageshow', persisted: boolean): void {
    this.listeners.get(type)?.({ persisted } as PageTransitionEvent);
  }
}

class FakeLocks implements LocksLike {
  readonly held = new Map<string, Promise<void>>();

  request(name: string, callback: () => Promise<void>): Promise<unknown> {
    const held = callback();
    this.held.set(name, held);
    return held;
  }
}

function setup(withLocks = false) {
  const workers: FakeWorker[] = [];
  const page = new FakePage();
  const locks = new FakeLocks();
  const onFailure = vi.fn();
  const onUnauthorized = vi.fn();
  const client = new WorkerStreamClient({
    token: 'secret',
    connect: () => {
      const worker = new FakeWorker();
      workers.push(worker);
      return worker;
    },
    onFailure,
    onUnauthorized,
    page,
    ...(withLocks ? { locks } : {}),
  });
  const worker = (index = workers.length - 1): FakeWorker => {
    const found = workers[index];
    if (found === undefined) throw new Error(`no worker #${String(index)}`);
    return found;
  };
  return { client, workers, worker, page, locks, onFailure, onUnauthorized };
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

describe('WorkerStreamClient', () => {
  it('says hello with the token, then subscribes and unsubscribes by its own ids', () => {
    const { client, worker } = setup();
    const stop = client.subscribe('/api/events', listener());
    client.subscribe('/api/topics/orders/tail', listener());
    stop();
    stop();

    expect(worker().port.sent).toEqual([
      { type: 'hello', token: 'secret' },
      { type: 'subscribe', id: 1, path: '/api/events' },
      { type: 'subscribe', id: 2, path: '/api/topics/orders/tail' },
      { type: 'unsubscribe', id: 1 },
    ]);
  });

  it('routes worker messages to the matching listener', () => {
    const { client, worker, onUnauthorized } = setup();
    const events = listener();
    const burst = listener();
    client.subscribe('/api/events', events);
    client.subscribe('/api/produce/burst/job-1', burst);

    worker().port.receive({ type: 'frame', id: 2, event: 'progress', data: { sent: 1 } });
    worker().port.receive({ type: 'open', id: 1 });
    worker().port.receive({ type: 'end', id: 2 });
    worker().port.receive({ type: 'frame', id: 2, event: 'progress', data: {} });
    worker().port.receive({ type: 'unauthorized' });

    expect(burst.onFrame).toHaveBeenCalledOnce();
    expect(burst.onEnd).toHaveBeenCalledOnce();
    expect(events.onOpen).toHaveBeenCalledOnce();
    expect(onUnauthorized).toHaveBeenCalledOnce();
  });

  it('says goodbye on pagehide and re-registers its subscriptions on a back/forward cache restore', () => {
    const { client, workers, worker, page } = setup();
    const events = listener();
    client.subscribe('/api/events', events);
    page.emit('pagehide', true);

    expect(worker(0).port.sent.at(-1)).toEqual({ type: 'goodbye' });
    expect(worker(0).port.closed).toBe(true);
    expect(events.onDisconnect).toHaveBeenCalledOnce();

    page.emit('pageshow', false);
    expect(workers).toHaveLength(1);
    page.emit('pageshow', true);
    expect(worker(1).port.sent).toEqual([
      { type: 'hello', token: 'secret' },
      { type: 'subscribe', id: 1, path: '/api/events' },
    ]);
  });

  it('holds a lock per connection and tells the worker its name once held', async () => {
    const { worker, locks, page } = setup(true);
    await Promise.resolve();
    const [name] = [...locks.held.keys()];
    expect(name).toMatch(/^kafka-studio-streams-tab-/);
    expect(worker().port.sent).toContainEqual({ type: 'lock', name });

    let released = false;
    void locks.held.get(name ?? '')?.then(() => {
      released = true;
    });
    page.emit('pagehide', true);
    await Promise.resolve();
    expect(released).toBe(true);
  });

  it('closes itself and reports failure when the worker errors or cannot stream', () => {
    const errored = setup();
    errored.client.subscribe('/api/events', listener());
    errored.worker().fail();
    expect(errored.onFailure).toHaveBeenCalledOnce();
    expect(errored.worker().port.closed).toBe(true);

    const unsupported = setup();
    unsupported.worker().port.receive({ type: 'unsupported' });
    expect(unsupported.onFailure).toHaveBeenCalledOnce();
  });
});
