// SharedWorker entry: one stream channel per session token for every tab of the origin. Imports
// nothing that touches `window` or `document`, which a worker does not have.
import { StreamChannel } from './stream-channel';
import { StreamWorkerHub } from './stream-worker-hub';
import type { TabMessage, WorkerMessage } from './worker-protocol';

interface ConnectEvent {
  readonly ports: readonly MessagePort[];
}

interface SharedWorkerScope {
  addEventListener(type: 'connect', listener: (event: ConnectEvent) => void): void;
}

// Web Locks exist only in secure contexts; Studio may be served over plain http on a LAN address.
const locks = (navigator as Partial<Navigator>).locks;

const hub = new StreamWorkerHub({
  createChannel: (token, onUnauthorized, basePath) => new StreamChannel({ token, onUnauthorized, basePath }),
  supported: typeof EventSource !== 'undefined',
  ...(locks === undefined
    ? {}
    : {
        requestLock: (name: string, onAcquired: () => void) => {
          void locks.request(name, () => onAcquired()).catch(() => {});
        },
      }),
});

(globalThis as unknown as SharedWorkerScope).addEventListener('connect', (event) => {
  const port = event.ports[0];
  if (port === undefined) return;
  const receive = hub.connect({
    postMessage: (message: WorkerMessage) => port.postMessage(message),
    close: () => port.close(),
  });
  port.addEventListener('message', (message: MessageEvent<TabMessage>) => receive(message.data));
  port.start();
});
