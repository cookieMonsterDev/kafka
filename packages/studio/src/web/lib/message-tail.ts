import { formatTailResume, type MessageRecord, type TailStart } from '../../shared/contracts/message';
import { subscribeStream, type StreamListener } from './streams';

/** Offsets the live tail never showed on one partition, `from` through `to` inclusive. */
export interface MissedOffsetRange {
  readonly partition: number;
  readonly from: string;
  readonly to: string;
}

export interface MessageTailHandlers {
  onMessage(message: MessageRecord): void;
  /** The server dropped `count` messages because this tail fell behind. */
  onDropped(count: number): void;
  /** A restarted stream began past the next offset the tail expected, so those records were never shown. */
  onMissed(range: MissedOffsetRange): void;
  /** The tail stopped for good. */
  onError(message: string): void;
}

type Subscribe = (path: string, listener: StreamListener) => () => void;

function withResume(url: string, positions: ReadonlyMap<number, bigint>): string {
  if (positions.size === 0) return url;
  const separator = url.includes('?') ? '&' : '?';
  return `${url}${separator}resume=${encodeURIComponent(formatTailResume(positions))}`;
}

/**
 * Streams the message tail at `url`. A stream that drops would restart at each partition's high
 * watermark and silently skip what was produced meanwhile, so the tail instead resubscribes from the
 * position of every partition, reports any range the new stream could not start at, and skips
 * records it has already shown. Returns a function that stops the tail.
 */
export function startMessageTail(
  url: string,
  handlers: MessageTailHandlers,
  subscribe: Subscribe = subscribeStream,
): () => void {
  /** The offset of the next record to show, per partition. */
  const positions = new Map<number, bigint>();
  /** Stopped, failed or ended: nothing reconnects or reports any more. */
  let isDone = false;
  let stopStream: () => void = () => {};

  function handleStart(start: TailStart): void {
    for (const { partition, offset } of start.positions) {
      const startOffset = BigInt(offset);
      const position = positions.get(partition);
      // A stream that starts earlier replays records already shown; `handleMessage` skips them.
      if (position !== undefined && startOffset <= position) continue;
      if (position !== undefined) {
        handlers.onMissed({ partition, from: position.toString(), to: (startOffset - 1n).toString() });
      }
      positions.set(partition, startOffset);
    }
  }

  function handleMessage(message: MessageRecord): void {
    const offset = BigInt(message.offset);
    const position = positions.get(message.partition);
    if (position !== undefined && offset < position) return;
    positions.set(message.partition, offset + 1n);
    handlers.onMessage(message);
  }

  function fail(message: string): void {
    isDone = true;
    handlers.onError(message);
  }

  function open(path: string): void {
    stopStream = subscribe(path, {
      onFrame(event, data) {
        if (event === 'start') {
          handleStart(data as TailStart);
        } else if (event === 'message') {
          handleMessage(data as MessageRecord);
        } else if (event === 'gap') {
          const dropped = (data as { dropped?: unknown } | null)?.dropped;
          if (typeof dropped === 'number') handlers.onDropped(dropped);
        } else if (event === 'tail-error') {
          // The server ends the stream right after it.
          const message = (data as { message?: unknown } | null)?.message;
          fail(typeof message === 'string' ? message : 'the tail stream failed');
        }
      },
      onDisconnect() {
        // Deferred so the transport finishes handling the disconnect before it is entered again.
        queueMicrotask(() => {
          if (isDone) return;
          stopStream();
          open(withResume(url, positions));
        });
      },
      onEnd() {
        if (!isDone) fail('the tail stream ended');
      },
      onError(rejection) {
        fail(rejection.message);
      },
    });
  }

  open(url);
  return () => {
    isDone = true;
    stopStream();
  };
}
