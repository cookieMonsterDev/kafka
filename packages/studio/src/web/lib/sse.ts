import { useEffect, useRef, useState } from 'react';
import type { StudioEvent } from '../../shared/contracts/event';
import type { MessageRecord } from '../../shared/contracts/message';
import { startMessageTail, type MissedOffsetRange } from './message-tail';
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
  /** Offsets a reconnected tail could not resume from, so they were never shown. */
  readonly missedRanges: readonly MissedOffsetRange[];
  readonly error: string | null;
  clear(): void;
}

function keepLast<T>(items: readonly T[], count: number): readonly T[] {
  return items.length > count ? items.slice(items.length - count) : items;
}

/**
 * Subscribes to a live message tail, accumulating frames into a capped buffer (unlike {@link useEventSource}, which only keeps the latest payload). Pass `url: null` to stay disconnected.
 * Messages are applied once per animation frame rather than once each, so a busy topic re-renders the page at most at the display's frame rate.
 */
export function useMessageTail(url: string | null, options: UseMessageTailOptions = {}): UseMessageTailResult {
  const maxMessages = options.maxMessages ?? DEFAULT_MAX_TAILED_MESSAGES;
  const [messages, setMessages] = useState<readonly MessageRecord[]>([]);
  const [droppedCount, setDroppedCount] = useState(0);
  const [missedRanges, setMissedRanges] = useState<readonly MissedOffsetRange[]>([]);
  const [error, setError] = useState<string | null>(null);
  const pendingMessages = useRef<MessageRecord[]>([]);

  useEffect(() => {
    pendingMessages.current = [];
    setMessages([]);
    setDroppedCount(0);
    setMissedRanges([]);
    setError(null);
    if (url === null) return;

    let frame: number | null = null;
    function flush(): void {
      frame = null;
      const batch = pendingMessages.current;
      pendingMessages.current = [];
      setMessages((current) => keepLast([...current, ...batch], maxMessages));
    }

    const stopTail = startMessageTail(url, {
      onMessage(message) {
        pendingMessages.current.push(message);
        // Browsers pause animation frames in a background tab, so drop what the buffer would drop anyway.
        if (pendingMessages.current.length > maxMessages) pendingMessages.current.shift();
        frame ??= requestAnimationFrame(flush);
      },
      onDropped(count) {
        setDroppedCount((total) => total + count);
      },
      onMissed(range) {
        setMissedRanges((current) => [...current, range]);
      },
      onError: setError,
    });
    return () => {
      stopTail();
      if (frame !== null) cancelAnimationFrame(frame);
    };
  }, [url, maxMessages]);

  function clear(): void {
    pendingMessages.current = [];
    setMessages([]);
  }

  return { messages, droppedCount, missedRanges, error, clear };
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
