import type { StreamListener, StreamTransport } from './types';
import type { TabMessage, WorkerMessage } from './worker-protocol';

/** The tab's end of the stream worker's `MessagePort`. */
export interface TabPort {
  postMessage(message: TabMessage): void;
  addEventListener(type: 'message', listener: (event: MessageEvent<WorkerMessage>) => void): void;
  start(): void;
  close(): void;
}

export interface SharedWorkerLike {
  readonly port: TabPort;
  addEventListener(type: 'error', listener: () => void): void;
}

export interface LocksLike {
  request(name: string, callback: () => Promise<void>): Promise<unknown>;
}

export interface PageLifecycle {
  addEventListener(type: 'pagehide' | 'pageshow', listener: (event: PageTransitionEvent) => void): void;
  removeEventListener(type: 'pagehide' | 'pageshow', listener: (event: PageTransitionEvent) => void): void;
}

export interface WorkerStreamClientOptions {
  readonly token: string | null;
  readonly basePath?: string;
  /** Connects to the shared stream worker; may throw. */
  readonly connect: () => SharedWorkerLike;
  readonly onUnauthorized: () => void;
  /** The worker failed; the client has closed itself and its subscriptions need another transport. */
  readonly onFailure: () => void;
  readonly locks?: LocksLike;
  readonly page?: PageLifecycle;
}

interface ClientSubscription {
  readonly path: string;
  readonly listener: StreamListener;
}

let lockCounter = 0;

/** Unique across tabs without `crypto.randomUUID`, which plain-http LAN origins lack. */
function lockName(): string {
  lockCounter += 1;
  const random = Array.from(crypto.getRandomValues(new Uint32Array(2)), (value) => value.toString(36)).join('');
  return `kafka-studio-streams-tab-${random}-${String(lockCounter)}`;
}

/** Streams through the shared stream worker, which holds one channel for every tab of the origin. */
export class WorkerStreamClient implements StreamTransport {
  private readonly options: WorkerStreamClientOptions;
  private readonly subscriptions = new Map<number, ClientSubscription>();
  private nextId = 0;
  private port: TabPort | null = null;
  private releaseLock: (() => void) | null = null;
  private closed = false;

  private readonly handlePageHide = (): void => {
    this.detach();
    // The worker drops this tab's streams on goodbye; listeners hear of it so they can restart from where they stopped.
    for (const { listener } of [...this.subscriptions.values()]) listener.onDisconnect?.();
  };
  private readonly handlePageShow = (event: PageTransitionEvent): void => {
    if (event.persisted && this.port === null && !this.closed) this.attachOrFail();
  };

  /** Throws when the worker cannot be created. */
  constructor(options: WorkerStreamClientOptions) {
    this.options = options;
    this.attach();
    options.page?.addEventListener('pagehide', this.handlePageHide);
    options.page?.addEventListener('pageshow', this.handlePageShow);
  }

  subscribe(path: string, listener: StreamListener): () => void {
    this.nextId += 1;
    const id = this.nextId;
    this.subscriptions.set(id, { path, listener });
    this.port?.postMessage({ type: 'subscribe', id, path });
    return () => {
      if (this.subscriptions.delete(id)) this.port?.postMessage({ type: 'unsubscribe', id });
    };
  }

  /** Notifies the shared worker that the browser has re-authenticated so it can reconnect its channel. */
  resetSession(): void {
    if (!this.closed) this.port?.postMessage({ type: 'reset' });
  }

  /** Stops using the worker. Active subscriptions are forgotten without notice. */
  close(): void {
    if (this.closed) return;
    this.closed = true;
    this.detach();
    this.subscriptions.clear();
    this.options.page?.removeEventListener('pagehide', this.handlePageHide);
    this.options.page?.removeEventListener('pageshow', this.handlePageShow);
  }

  private attach(): void {
    const worker = this.options.connect();
    const port = worker.port;
    this.port = port;
    worker.addEventListener('error', () => {
      if (this.port === port) this.fail();
    });
    port.addEventListener('message', (event) => {
      if (this.port === port) this.receive(event.data);
    });
    port.start();
    port.postMessage({
      type: 'hello',
      token: this.options.token,
      ...(this.options.basePath ? { basePath: this.options.basePath } : {}),
    });
    this.holdLock(port);
    for (const [id, { path }] of this.subscriptions) port.postMessage({ type: 'subscribe', id, path });
  }

  private attachOrFail(): void {
    try {
      this.attach();
    } catch {
      this.fail();
    }
  }

  private detach(): void {
    const port = this.port;
    if (port === null) return;
    this.port = null;
    port.postMessage({ type: 'goodbye' });
    port.close();
    this.releaseLock?.();
    this.releaseLock = null;
  }

  /** Holds a lock until this port is detached, so the worker can tell when the tab crashed or closed. */
  private holdLock(port: TabPort): void {
    const locks = this.options.locks;
    if (locks === undefined) return;
    const name = lockName();
    const held = new Promise<void>((resolve) => {
      this.releaseLock = resolve;
    });
    void locks
      .request(name, () => {
        // Sent only once held: the worker's own request for `name` must queue behind this one.
        if (this.port === port) port.postMessage({ type: 'lock', name });
        return held;
      })
      .catch(() => {});
  }

  private fail(): void {
    if (this.closed) return;
    this.close();
    this.options.onFailure();
  }

  private receive(message: WorkerMessage): void {
    switch (message.type) {
      case 'unauthorized':
        this.options.onUnauthorized();
        return;
      case 'unsupported':
        this.fail();
        return;
      default:
        break;
    }
    const subscription = this.subscriptions.get(message.id);
    if (subscription === undefined) return;
    const { listener } = subscription;
    switch (message.type) {
      case 'frame':
        listener.onFrame(message.event, message.data);
        return;
      case 'open':
        listener.onOpen?.();
        return;
      case 'disconnect':
        listener.onDisconnect?.();
        return;
      case 'end':
        this.subscriptions.delete(message.id);
        listener.onEnd?.();
        return;
      case 'error':
        this.subscriptions.delete(message.id);
        listener.onError?.(message.error);
        return;
    }
  }
}
