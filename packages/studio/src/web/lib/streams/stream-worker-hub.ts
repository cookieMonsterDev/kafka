import type { StreamListener, StreamTransport } from './types';
import type { TabMessage, WorkerMessage } from './worker-protocol';

/** The worker's end of one tab's `MessagePort`. */
export interface HubPort {
  postMessage(message: WorkerMessage): void;
  close(): void;
}

export interface HubChannel extends StreamTransport {
  dispose(): void;
  resetSession?(): void;
}

export interface StreamWorkerHubOptions {
  /** Opens the channel shared by every tab with `token` and `basePath`; `onUnauthorized` runs when the server rejects it. */
  readonly createChannel: (token: string | null, onUnauthorized: () => void, basePath?: string) => HubChannel;
  /** Calls `onAcquired` once the Web Lock `name` is granted, that is once the tab holding it is gone. */
  readonly requestLock?: (name: string, onAcquired: () => void) => void;
  /** False when the worker cannot open streams itself. */
  readonly supported?: boolean;
}

interface ChannelEntry {
  readonly key: string;
  readonly channel: HubChannel;
  readonly ports: Set<PortState>;
  /** The server rejected this channel; tabs that join later are told at once. */
  isRejected: boolean;
}

interface PortState {
  readonly port: HubPort;
  entry: ChannelEntry | null;
  /** Tab subscription id → stops the channel subscription. */
  readonly subscriptions: Map<number, () => void>;
  lockName: string | null;
  closed: boolean;
}

/**
 * Routes the tabs' subscriptions onto one stream channel per session token, so a tab with an old
 * token cannot break the others' channel, and releases a tab's subscriptions once it goes away.
 */
export class StreamWorkerHub {
  private readonly options: StreamWorkerHubOptions;
  private readonly channels = new Map<string, ChannelEntry>();

  constructor(options: StreamWorkerHubOptions) {
    this.options = options;
  }

  /** Registers a tab's port; returns the handler for the messages it sends. */
  connect(port: HubPort): (message: TabMessage) => void {
    const state: PortState = { port, entry: null, subscriptions: new Map(), lockName: null, closed: false };
    return (message) => this.receive(state, message);
  }

  private receive(state: PortState, message: TabMessage): void {
    if (state.closed) return;
    switch (message.type) {
      case 'hello':
        this.hello(state, message.token, message.basePath ?? '');
        return;
      case 'subscribe':
        this.subscribe(state, message.id, message.path);
        return;
      case 'unsubscribe':
        state.subscriptions.get(message.id)?.();
        state.subscriptions.delete(message.id);
        return;
      case 'reset':
        if (state.entry !== null) {
          state.entry.isRejected = false;
          state.entry.channel.resetSession?.();
        }
        return;
      case 'lock':
        this.watchLock(state, message.name);
        return;
      case 'goodbye':
        this.disconnect(state);
        return;
    }
  }

  private hello(state: PortState, token: string | null, basePath: string): void {
    if (state.entry !== null) return;
    if (this.options.supported === false) {
      state.port.postMessage({ type: 'unsupported' });
      this.disconnect(state);
      return;
    }
    const key = `${basePath}\0${token ?? ''}`;
    let entry = this.channels.get(key);
    if (entry === undefined) {
      const created: ChannelEntry = {
        key,
        ports: new Set(),
        isRejected: false,
        channel: this.options.createChannel(
          token,
          () => {
            created.isRejected = true;
            for (const port of created.ports) port.port.postMessage({ type: 'unauthorized' });
          },
          basePath,
        ),
      };
      entry = created;
      this.channels.set(key, entry);
    }
    entry.ports.add(state);
    state.entry = entry;
    if (entry.isRejected) state.port.postMessage({ type: 'unauthorized' });
  }

  private subscribe(state: PortState, id: number, path: string): void {
    const entry = state.entry;
    if (entry === null || state.subscriptions.has(id)) return;
    const post = (message: WorkerMessage): void => state.port.postMessage(message);
    const listener: StreamListener = {
      onFrame: (event, data) => post({ type: 'frame', id, event, data }),
      onOpen: () => post({ type: 'open', id }),
      onDisconnect: () => post({ type: 'disconnect', id }),
      onEnd: () => {
        state.subscriptions.delete(id);
        post({ type: 'end', id });
      },
      onError: (error) => {
        state.subscriptions.delete(id);
        post({ type: 'error', id, error });
      },
    };
    state.subscriptions.set(id, entry.channel.subscribe(path, listener));
  }

  private watchLock(state: PortState, name: string): void {
    state.lockName = name;
    this.options.requestLock?.(name, () => {
      // A tab restored from the back/forward cache reconnects on a new port with a new lock.
      if (state.lockName === name) this.disconnect(state);
    });
  }

  private disconnect(state: PortState): void {
    if (state.closed) return;
    state.closed = true;
    for (const unsubscribe of state.subscriptions.values()) unsubscribe();
    state.subscriptions.clear();
    state.port.close();
    const entry = state.entry;
    state.entry = null;
    if (entry === null) return;
    entry.ports.delete(state);
    if (entry.ports.size > 0) return;
    entry.channel.dispose();
    this.channels.delete(entry.key);
  }
}
