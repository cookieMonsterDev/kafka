import { useEffect, useState } from 'react';
import type { StudioEvent } from '../../shared/contracts/event';
import type { MessageRecord } from '../../shared/contracts/message';
import type { RingBuffer } from './ring-buffer';
import { subscribeStream } from './streams';

/**
 * Subscribes to a named event of the live stream at `url` and keeps the most recently received
 * payload. Pass `null` to stay disconnected (e.g. no job started yet) — the effect stops the stream
 * whenever `url` changes or the component unmounts, and a dropped connection resubscribes by itself
 * while `url` stays the same.
 */
export function useEventSource<T>(url: string | null, eventName = 'message'): { data: T | null } {
  const [data, setData] = useState<T | null>(null);

  useEffect(() => {
    setData(null);
    if (url === null) return;
    return subscribeStream(url, {
      onFrame(event, payload) {
        if (event === eventName) setData(payload as T);
      },
    });
  }, [url, eventName]);

  return { data };
}

const DEFAULT_MAX_TAILED_MESSAGES = 500;

export interface UseMessageTailOptions {
  /** Client-side ring buffer cap — oldest message dropped once past this. */
  readonly maxMessages?: number;
}

export interface UseMessageTailResult {
  readonly messages: readonly MessageRecord[];
  /** Total messages the server's buffer had to drop because this tail fell behind. */
  readonly droppedCount: number;
  readonly error: string | null;
  clear(): void;
}

/** Subscribes to a live message tail, accumulating frames into a capped buffer (unlike {@link useEventSource}, which only keeps the latest payload). Pass `url: null` to stay disconnected. */
export function useMessageTail(url: string | null, options: UseMessageTailOptions = {}): UseMessageTailResult {
  const maxMessages = options.maxMessages ?? DEFAULT_MAX_TAILED_MESSAGES;
  const [messages, setMessages] = useState<readonly MessageRecord[]>([]);
  const [droppedCount, setDroppedCount] = useState(0);
  const [error, setError] = useState<string | null>(null);

  useEffect(() => {
    setMessages([]);
    setDroppedCount(0);
    setError(null);
    if (url === null) return;

    let failed = false;
    return subscribeStream(url, {
      onFrame(event, data) {
        if (event === 'message') {
          setMessages((current) => {
            const next = [...current, data as MessageRecord];
            return next.length > maxMessages ? next.slice(next.length - maxMessages) : next;
          });
        } else if (event === 'gap') {
          const dropped = (data as { dropped?: unknown } | null)?.dropped;
          if (typeof dropped === 'number') setDroppedCount((count) => count + dropped);
        } else if (event === 'tail-error') {
          // The server ends the stream right after it.
          failed = true;
          const message = (data as { message?: unknown } | null)?.message;
          setError(typeof message === 'string' ? message : 'the tail stream failed');
        }
      },
      onEnd() {
        if (!failed) setError('the tail stream ended');
      },
      onError(rejection) {
        setError(rejection.message);
      },
    });
  }, [url, maxMessages]);

  return { messages, droppedCount, error, clear: () => setMessages([]) };
}

/**
 * Feeds `/api/events` straight into a {@link RingBuffer} — deliberately not `useState`: the board
 * can receive many events per second, and re-rendering every subscriber on every single one is
 * exactly what the ring buffer (read via `useSyncExternalStore`, or directly by the board's particle
 * loop) exists to avoid. Mounted once for the board route; the stream stops on unmount.
 * The returned `connected` flag is the one piece of this that's small enough to be `useState` — it
 * only flips on an actual open/close, not per event.
 */
export function useActivityFeed(buffer: RingBuffer<StudioEvent>): { readonly connected: boolean } {
  const [connected, setConnected] = useState(false);

  useEffect(() => {
    setConnected(false);
    return subscribeStream('/api/events', {
      onFrame(event, data) {
        if (event === 'activity') buffer.push(data as StudioEvent);
      },
      onOpen: () => setConnected(true),
      onDisconnect: () => setConnected(false),
      onEnd: () => setConnected(false),
      onError: () => setConnected(false),
    });
  }, [buffer]);

  return { connected };
}
