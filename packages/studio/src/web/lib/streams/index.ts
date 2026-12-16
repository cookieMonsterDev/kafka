import { getSessionSnapshot, getSessionToken, rejectSession, subscribeToSession } from '../auth';
import { getBasePath } from '../base-path';
import { StreamChannel } from './stream-channel';
import type { StreamListener, StreamTransport } from './types';
import { WorkerStreamClient } from './worker-client';

export type { StreamError, StreamListener } from './types';

interface ActiveStream {
  readonly path: string;
  readonly listener: StreamListener;
  stop: () => void;
}

const active = new Set<ActiveStream>();
let transport: StreamTransport | null = null;
let inTabOnly = false;
let sessionSubscribed = false;

function ensureSessionResetListener(): void {
  if (sessionSubscribed) return;
  sessionSubscribed = true;
  let wasAuthenticated = getSessionSnapshot().status === 'authenticated';
  subscribeToSession(() => {
    const isAuthenticated = getSessionSnapshot().status === 'authenticated';
    if (isAuthenticated && !wasAuthenticated) {
      transport?.resetSession?.();
    }
    wasAuthenticated = isAuthenticated;
  });
}

function createInTabTransport(): StreamTransport {
  return new StreamChannel({ token: getSessionToken(), basePath: getBasePath(), onUnauthorized: rejectSession });
}

function createWorkerTransport(): StreamTransport | null {
  if (typeof SharedWorker === 'undefined') return null;
  const basePath = getBasePath();
  try {
    return new WorkerStreamClient({
      token: getSessionToken(),
      basePath,
      connect: () =>
        new SharedWorker(new URL('./stream-worker.ts', import.meta.url), {
          type: 'module',
          name: basePath === '' ? 'kafka-studio-streams' : `kafka-studio-streams:${basePath}`,
        }),
      onUnauthorized: rejectSession,
      onFailure: fallBackToInTab,
      ...((navigator as Partial<Navigator>).locks === undefined ? {} : { locks: navigator.locks }),
      page: window,
    });
  } catch {
    return null;
  }
}

function currentTransport(): StreamTransport {
  ensureSessionResetListener();
  if (transport !== null) return transport;
  const workerTransport = inTabOnly ? null : createWorkerTransport();
  transport = workerTransport ?? createInTabTransport();
  return transport;
}

/** Moves every active stream from a failed (or bypassed) worker onto a channel of this tab's own. */
function fallBackToInTab(): void {
  const next = createInTabTransport();
  transport = next;
  for (const stream of active) {
    stream.listener.onDisconnect?.();
    stream.stop = next.subscribe(stream.path, stream.listener);
  }
}

/**
 * Subscribes to the live stream at `path` (an `/api/…` stream route with its query). Every stream
 * of every tab shares one connection to the server, because browsers allow only about six HTTP/1.1
 * connections per origin. Returns a function that stops the stream.
 */
export function subscribeStream(path: string, listener: StreamListener): () => void {
  const stream: ActiveStream = {
    path,
    listener: {
      ...listener,
      onEnd: () => {
        active.delete(stream);
        listener.onEnd?.();
      },
      onError: (error) => {
        active.delete(stream);
        listener.onError?.(error);
      },
    },
    stop: () => {},
  };
  active.add(stream);
  stream.stop = currentTransport().subscribe(path, stream.listener);
  return () => {
    if (active.delete(stream)) stream.stop();
  };
}

/**
 * Streams from this tab instead of the shared worker. For pages that replace `fetch` and
 * `EventSource` in the window (the documentation demo), which a worker would not see. Call it
 * before the first {@link subscribeStream}.
 */
export function forceInTabStreams(): void {
  inTabOnly = true;
}
