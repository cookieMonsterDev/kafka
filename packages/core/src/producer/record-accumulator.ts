import { KafkaDeliveryTimeoutError, KafkaNonRetriableError, KafkaTimeout } from '../errors';
import { COMPRESSION_TYPES } from '../protocol/compression/index';
import { DeliveryDeadline, DeliveryDeadlines } from './delivery-deadlines';
import { mergeTopicMessageLists } from './merge-topic-messages';
import type { SendMessagesRequest } from './send-messages';
import type { RecordMetadata } from './types';

/**
 * Sends one Produce request that may merge several calls. Once `request.deadline` expires, no new
 * attempt starts. Settles with the metadata of every partition it wrote to.
 */
export type DispatchRequest = (request: SendMessagesRequest) => Promise<RecordMetadata[]>;

/**
 * One validated `send`/`sendBatch` call, with each topic named once and its record bytes counted.
 * `bytes` must not exceed `maxRequestSize`: a request never splits one call.
 */
export type ProduceCall = Omit<SendMessagesRequest, 'deadline'>;

/** Resolved producer settings; `MessageProducerOptions` documents each one. */
export interface RecordAccumulatorOptions {
  dispatch: DispatchRequest;
  lingerMs: number;
  batchSize: number;
  bufferMemory: number | undefined;
  deliveryTimeoutMs: number;
  maxRequestSize: number;
  mergeWhileInFlight: boolean;
}

export interface RecordAccumulator {
  /**
   * Holds `call` until it is sent with the calls it can share a Produce request with. Settles with
   * the metadata for its own topics, or rejects with the request's error. Also rejects with
   * `KafkaDeliveryTimeoutError` once its delivery deadline passes, and with lingerMs above 0, with
   * `KafkaNonRetriableError` when `call` alone exceeds `bufferMemory` or `KafkaTimeout` when it
   * waits for `bufferMemory` longer than its `timeout`.
   */
  append: (call: ProduceCall) => Promise<RecordMetadata[]>;
  /**
   * Sends any linger-buffered records, and with lingerMs 0 any calls not yet sent, immediately.
   * Settles once every started flush and those calls' requests have.
   */
  flush: () => Promise<void>;
}

/**
 * One call waiting for its request, and its own delivery deadline: `at` is the `performance.now()`
 * ms at which the caller is rejected with `KafkaDeliveryTimeoutError`. A linger-buffered send is
 * tracked as is, so it needs no separate deadline object; a lingerMs 0 send is never tracked.
 */
class PendingSend extends DeliveryDeadline {
  readonly call: ProduceCall;
  readonly resolve: (metadata: RecordMetadata[]) => void;
  readonly reject: (error: unknown) => void;

  constructor(
    call: ProduceCall,
    at: number,
    resolve: (metadata: RecordMetadata[]) => void,
    reject: (error: unknown) => void,
  ) {
    super(at, reject);
    this.call = call;
    this.resolve = resolve;
    this.reject = reject;
  }
}

interface BufferWaiter {
  bytes: number;
  resolve: () => void;
  reject: (error: Error) => void;
}

/** Whether two calls can share a Produce request. */
function hasSameRequestSettings(a: ProduceCall, b: ProduceCall): boolean {
  return (
    a.acks === b.acks &&
    a.timeout === b.timeout &&
    a.compressionLevel === b.compressionLevel &&
    (a.compression ?? COMPRESSION_TYPES.None) === (b.compression ?? COMPRESSION_TYPES.None)
  );
}

/**
 * Collects calls into Produce requests and owns when they are sent: linger and size triggers,
 * `bufferMemory` admission, grouping by request settings, `maxRequestSize` chunking, ordering
 * between flushes and the delivery deadline. `dispatch` is the only way out.
 */
export function createRecordAccumulator({
  dispatch,
  lingerMs,
  batchSize,
  bufferMemory,
  deliveryTimeoutMs,
  maxRequestSize,
  mergeWhileInFlight,
}: RecordAccumulatorOptions): RecordAccumulator {
  /** Every pending send's delivery deadline, on one timer. */
  const deliveryDeadlines = new DeliveryDeadlines(deliveryTimeoutMs);
  const bufferLimit =
    lingerMs > 0 && bufferMemory != null && bufferMemory > 0 ? bufferMemory : Number.POSITIVE_INFINITY;
  /** Linger-buffered calls the next flush sends. */
  let pending: PendingSend[] = [];
  /** Bytes of `pending`: what the next flush groups into requests. */
  let pendingBytes = 0;
  /** Bytes admitted under `bufferMemory` and not yet released: `pending` plus flushes still in flight. */
  let reservedBytes = 0;
  const bufferWaiters: BufferWaiter[] = [];
  let lingerTimer: ReturnType<typeof setTimeout> | null = null;
  let flushInProgress: Promise<void> | null = null;
  /**
   * The open lingerMs 0 batch: calls sent together on a microtask, or on `setImmediate` while a
   * request is in flight. Later calls always join it, so none overtakes an earlier one.
   */
  let openBatch: PendingSend[] | null = null;
  const tracksInFlight = lingerMs <= 0 && mergeWhileInFlight;
  /** Dispatches that have not settled; counted only when `tracksInFlight`. */
  let unsettledDispatches = 0;
  let deferredSend: ReturnType<typeof setImmediate> | null = null;

  /** The clock read by the first call of this turn; cleared once the microtasks queued before it have run. */
  let turnStartedAt: number | undefined;

  function clearTurnClock(): void {
    turnStartedAt = undefined;
  }

  /**
   * Starts a call's delivery deadline. Calls made together, such as many senders resuming on one
   * response, share one clock read, so a deadline can start early by the time the synchronous code
   * of its turn ran.
   */
  function deliveryDeadline(): number {
    if (deliveryTimeoutMs <= 0) return Number.POSITIVE_INFINITY;
    if (turnStartedAt === undefined) {
      // Monotonic, so a wall-clock jump moves no deadline.
      turnStartedAt = performance.now();
      queueMicrotask(clearTurnClock);
    }
    return turnStartedAt + deliveryTimeoutMs;
  }

  // Decrement before the callers resume, so senders resuming together on one response find no
  // request in flight and stay on the microtask path.
  function onDispatchFulfilled(metadata: RecordMetadata[]): RecordMetadata[] {
    unsettledDispatches--;
    return metadata;
  }

  function onDispatchRejected(error: unknown): never {
    unsettledDispatches--;
    throw error;
  }

  function countedDispatch(request: SendMessagesRequest): Promise<RecordMetadata[]> {
    const sent = dispatch(request);
    unsettledDispatches++;
    return sent.then(onDispatchFulfilled, onDispatchRejected);
  }

  const dispatchRequest = tracksInFlight ? countedDispatch : dispatch;

  /**
   * Dispatches one request under `deadline`: once it passes, retries stop and the partition gates
   * are released instead of being held by a send nobody is waiting for. The one deadline timer
   * covers it. With `rejectAtDeadline`, the returned promise also rejects then, even while an
   * attempt is in flight. Only a lingerMs 0 send may do that: a linger flush waits for its attempt
   * to settle so the next flush can't overtake it.
   */
  function dispatchUntil(
    call: ProduceCall,
    { deadline, rejectAtDeadline }: { deadline: number; rejectAtDeadline: boolean },
  ): Promise<RecordMetadata[]> {
    const { topicMessages, acks, timeout, compression, compressionLevel, bytes } = call;
    if (!Number.isFinite(deadline)) {
      return dispatchRequest({ topicMessages, acks, timeout, compression, compressionLevel, bytes });
    }
    // Expired while lingering behind an earlier flush: its caller was already rejected.
    if (deadline <= performance.now()) return Promise.reject(new KafkaDeliveryTimeoutError(deliveryTimeoutMs));

    return new Promise<RecordMetadata[]>((resolve, reject) => {
      const tracked = deliveryDeadlines.track(deadline, rejectAtDeadline ? reject : undefined);
      dispatchRequest({ topicMessages, acks, timeout, compression, compressionLevel, bytes, deadline: tracked }).then(
        (metadata) => {
          deliveryDeadlines.untrack(tracked);
          resolve(metadata);
        },
        (error: unknown) => {
          deliveryDeadlines.untrack(tracked);
          // eslint-disable-next-line @typescript-eslint/prefer-promise-reject-errors -- forward the send rejection as-is
          reject(error);
        },
      );
    });
  }

  /**
   * Sends `group` as one merged Produce request and settles each caller with the metadata for its
   * own topics. A merged request shares one fate, so it stops at its earliest caller's deadline.
   */
  async function sendRequest(
    group: readonly PendingSend[],
    { rejectAtDeadline }: { rejectAtDeadline: boolean },
  ): Promise<void> {
    const first = group[0];
    if (!first) return;

    let bytes = 0;
    let deadline = Number.POSITIVE_INFINITY;
    for (const entry of group) {
      bytes += entry.call.bytes;
      deadline = Math.min(deadline, entry.at);
    }

    try {
      const { call } = first;
      const metadata = await dispatchUntil(
        {
          // Each call already names every topic once, in an array of its own.
          topicMessages:
            group.length === 1
              ? call.topicMessages
              : mergeTopicMessageLists(group.map((entry) => entry.call.topicMessages)),
          acks: call.acks,
          timeout: call.timeout,
          compression: call.compression,
          compressionLevel: call.compressionLevel,
          bytes,
        },
        { deadline, rejectAtDeadline },
      );
      const metadataByTopic = new Map<string, RecordMetadata[]>();
      for (const item of metadata) {
        const topicMetadata = metadataByTopic.get(item.topicName);
        if (topicMetadata) topicMetadata.push(item);
        else metadataByTopic.set(item.topicName, [item]);
      }
      for (const entry of group) {
        deliveryDeadlines.untrack(entry);
        const { topicMessages } = entry.call;
        const only = topicMessages[0];
        if (topicMessages.length === 1 && only) {
          entry.resolve(metadataByTopic.get(only.topic)?.slice() ?? []);
        } else {
          const topics = new Set(topicMessages.map(({ topic }) => topic));
          entry.resolve(metadata.filter((item) => topics.has(item.topicName)));
        }
      }
    } catch (error) {
      for (const entry of group) {
        deliveryDeadlines.untrack(entry);
        entry.reject(error);
      }
    }
  }

  /**
   * Packs `entries` into groups whose bytes stay within `maxRequestSize`, in order. Every entry
   * fits alone (a call whose own total exceeds the cap is rejected before it gets here), so this
   * only has to cut a *combined* batch back down - "send what fits, keep the rest for the next
   * request" - never split a single entry.
   */
  function chunkByRequestSize(entries: readonly PendingSend[]): (readonly PendingSend[])[] {
    let totalBytes = 0;
    for (const entry of entries) totalBytes += entry.call.bytes;
    if (totalBytes <= maxRequestSize) return [entries];

    const chunks: PendingSend[][] = [];
    let current: PendingSend[] = [];
    let currentBytes = 0;

    for (const entry of entries) {
      if (current.length > 0 && currentBytes + entry.call.bytes > maxRequestSize) {
        chunks.push(current);
        current = [];
        currentBytes = 0;
      }
      current.push(entry);
      currentBytes += entry.call.bytes;
    }

    if (current.length > 0) chunks.push(current);
    return chunks;
  }

  // Linger path: admission, triggers and flushes.

  function canAdmit(bytes: number): boolean {
    return reservedBytes + bytes <= bufferLimit;
  }

  function notifyBufferWaiters(): void {
    while (bufferWaiters[0] && canAdmit(bufferWaiters[0].bytes)) {
      const waiter = bufferWaiters.shift();
      if (!waiter) break;
      reservedBytes += waiter.bytes;
      waiter.resolve();
    }
  }

  function releaseReservedBytes(bytes: number): void {
    reservedBytes -= bytes;
    if (reservedBytes < 0) reservedBytes = 0;
    notifyBufferWaiters();
  }

  function waitForBuffer(bytes: number, timeout: number): Promise<void> {
    return new Promise<void>((resolve, reject) => {
      const waiter: BufferWaiter = {
        bytes,
        resolve: () => {
          clearTimeout(timer);
          resolve();
        },
        reject: (error: Error) => {
          clearTimeout(timer);
          reject(error);
        },
      };
      const timer = setTimeout(() => {
        const index = bufferWaiters.indexOf(waiter);
        if (index >= 0) bufferWaiters.splice(index, 1);
        waiter.reject(new KafkaTimeout(`Timeout while waiting for producer bufferMemory (${bufferMemory} bytes)`));
      }, timeout);
      bufferWaiters.push(waiter);
      void startFlush();
    });
  }

  function clearLingerTimer(): void {
    if (lingerTimer != null) {
      clearTimeout(lingerTimer);
      lingerTimer = null;
    }
  }

  function scheduleLinger(): void {
    if (lingerTimer != null) return;
    lingerTimer = setTimeout(() => {
      lingerTimer = null;
      void startFlush();
    }, lingerMs);
  }

  function shouldFlushBySize(): boolean {
    if (batchSize > 0 && reservedBytes >= batchSize) return true;
    // Flush as soon as the linger buffer alone holds a full request's worth of bytes, rather
    // than letting it grow well past maxRequestSize while waiting out the rest of lingerMs.
    return pendingBytes >= maxRequestSize;
  }

  /** Groups `entries` by request settings, in first-seen order, keeping each group's calls in order. */
  function groupByRequestSettings(entries: readonly PendingSend[]): PendingSend[][] {
    const groups: PendingSend[][] = [];
    for (const entry of entries) {
      // A flush mostly holds one or two sets of settings, so a scan beats building a key per call.
      let group: PendingSend[] | undefined;
      for (const candidate of groups) {
        const [first] = candidate;
        if (first && hasSameRequestSettings(first.call, entry.call)) {
          group = candidate;
          break;
        }
      }
      if (group) {
        group.push(entry);
      } else {
        groups.push([entry]);
      }
    }
    return groups;
  }

  async function sendGrouped(entries: readonly PendingSend[]): Promise<void> {
    // Each caller's tracked deadline already rejects it on time.
    await Promise.all(groupByRequestSettings(entries).map((group) => sendRequest(group, { rejectAtDeadline: false })));
  }

  async function doFlush(): Promise<void> {
    clearLingerTimer();
    const entries = pending;
    pending = [];
    const flushedBytes = pendingBytes;
    pendingBytes = 0;
    if (entries.length === 0) return;
    try {
      // Sequential, not Promise.all: chunks can share a topic-partition (two send() calls routed
      // to the same partition), and sending them concurrently would race their sequence-number
      // assignment for idempotent/transactional producers and could reorder delivery generally.
      for (const chunk of chunkByRequestSize(entries)) {
        await sendGrouped(chunk);
      }
    } finally {
      releaseReservedBytes(flushedBytes);
    }
  }

  function startFlush(): Promise<void> {
    if (!flushInProgress) {
      flushInProgress = doFlush().finally(() => {
        flushInProgress = null;
        if (pending.length === 0) return;
        if (shouldFlushBySize()) {
          void startFlush();
        } else {
          scheduleLinger();
        }
      });
    }

    return flushInProgress;
  }

  function enqueue(entry: PendingSend): void {
    pending.push(entry);
    pendingBytes += entry.call.bytes;

    if (shouldFlushBySize()) {
      void startFlush();
    } else {
      scheduleLinger();
    }
  }

  // lingerMs 0 path: calls made in one turn leave together, without a timer or one-flush limit. While
  // a request is in flight, calls from later I/O callbacks of the same loop iteration join them.

  /**
   * Splits the open batch into requests of consecutive calls that share request settings and fit in
   * `maxRequestSize`, so no call is sent ahead of an earlier one.
   */
  function splitOpenBatch(entries: readonly PendingSend[]): (readonly PendingSend[])[] {
    const runs: PendingSend[][] = [];
    for (const entry of entries) {
      const run = runs.at(-1);
      if (run?.[0] && hasSameRequestSettings(run[0].call, entry.call)) {
        run.push(entry);
      } else {
        runs.push([entry]);
      }
    }
    return runs.flatMap((run) => chunkByRequestSize(run));
  }

  /** Sends the open batch, if any. Settles once its requests have. */
  function sendOpenBatch(): Promise<void> {
    if (deferredSend != null) {
      clearImmediate(deferredSend);
      deferredSend = null;
    }
    const entries = openBatch;
    openBatch = null;
    if (!entries) return Promise.resolve();

    const [only] = entries;
    if (entries.length === 1 && only) {
      // The common sequential case: send it exactly as an uncoalesced call.
      return dispatchUntil(only.call, { deadline: only.at, rejectAtDeadline: true }).then(only.resolve, only.reject);
    }

    // All requests start now, in call order, as separate calls would: waiting for one to settle
    // before the next would let a later turn's call overtake it on a shared partition.
    const requests = splitOpenBatch(rejectExpired(entries)).map((request) =>
      sendRequest(request, { rejectAtDeadline: true }),
    );
    return Promise.all(requests).then(() => undefined);
  }

  /**
   * Rejects the calls whose delivery deadline passed while they waited in the open batch and returns
   * the rest, so one expired call doesn't fail the request it would have shared.
   */
  function rejectExpired(entries: PendingSend[]): PendingSend[] {
    if (deliveryTimeoutMs <= 0) return entries;
    const now = performance.now();
    const live: PendingSend[] = [];
    for (const entry of entries) {
      if (entry.at > now) {
        live.push(entry);
      } else {
        entry.reject(new KafkaDeliveryTimeoutError(deliveryTimeoutMs));
      }
    }
    return live;
  }

  function sendOpenBatchLater(): void {
    void sendOpenBatch();
  }

  /**
   * Holds the call until the running synchronous code and the microtasks queued before it have run,
   * so calls made together leave as one Produce per broker without adding a timer. While a request
   * is in flight, it holds the call until the I/O callbacks of this loop iteration have run too, so
   * calls from separate callbacks, such as one send per HTTP request, also share a request.
   */
  function queueInOpenBatch(call: ProduceCall, deadline: number): Promise<RecordMetadata[]> {
    if (!openBatch) {
      openBatch = [];
      if (unsettledDispatches > 0) {
        deferredSend = setImmediate(sendOpenBatchLater);
      } else {
        queueMicrotask(sendOpenBatchLater);
      }
    }
    const entries = openBatch;

    return new Promise<RecordMetadata[]>((resolve, reject) => {
      entries.push(new PendingSend(call, deadline, resolve, reject));
    });
  }

  function append(call: ProduceCall): Promise<RecordMetadata[]> {
    const deadline = deliveryDeadline();
    if (lingerMs <= 0) return queueInOpenBatch(call, deadline);
    if (call.bytes > bufferLimit) {
      return Promise.reject(
        new KafkaNonRetriableError(`Record batch of ${call.bytes} bytes exceeds bufferMemory (${bufferMemory} bytes)`),
      );
    }

    return new Promise<RecordMetadata[]>((resolve, reject) => {
      const entry = new PendingSend(call, deadline, resolve, reject);
      if (Number.isFinite(deadline)) deliveryDeadlines.trackDeadline(entry);
      if (canAdmit(call.bytes)) {
        reservedBytes += call.bytes;
        enqueue(entry);
        return;
      }
      void waitForBuffer(call.bytes, call.timeout).then(
        () => enqueue(entry),
        (error: unknown) => {
          deliveryDeadlines.untrack(entry);
          // eslint-disable-next-line @typescript-eslint/prefer-promise-reject-errors -- forward the wait failure
          reject(error);
        },
      );
    });
  }

  async function flush(): Promise<void> {
    // Sends the open batch now, and any opened while waiting, so disconnect() can't close the
    // connections under a deferred one.
    while (openBatch || pending.length > 0 || flushInProgress) {
      await (openBatch ? sendOpenBatch() : startFlush());
    }
  }

  return { append, flush };
}
