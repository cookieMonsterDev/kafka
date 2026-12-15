import { Encoder } from '../protocol/encoder';
import { RECORD_BATCH_OVERHEAD_BYTES } from '../protocol/records/batch';
import { recordSetMetrics } from '../protocol/records/record-set-metrics';
import type { RecordBatchContext } from '../protocol/records/record';
import { FifoQueue } from '../utils/fifo-queue';
import type { QueueItem, Worker } from './worker';

/** Default cap on queued+in-flight batches for one fetch node. */
export const DEFAULT_PREFETCH_MAX_BATCHES = 4;
/** Default cap on queued+in-flight record bytes for one fetch node (10 MiB). */
export const DEFAULT_PREFETCH_MAX_BYTES = 10_485_760;

export interface PrefetchSize {
  byteSize: number;
  /** Shared by every record of one record batch; a change marks the start of the next batch. */
  batchContext?: RecordBatchContext;
}

export interface PrefetchSizedBatch {
  messages?: readonly PrefetchSize[];
  /** Every record the broker returned, before offset and transaction filtering; preferred when set. */
  rawMessages?: readonly PrefetchSize[];
}

const estimatedBytesByBatch = new WeakMap<object, number>();

/**
 * Estimated on-wire bytes of a batch; empty batches count as 1 byte so they still occupy a slot.
 * Adds each record's length prefix and one header per record batch to the records' `byteSize`,
 * because small records would otherwise be under-counted by a third or more. The result is
 * cached per batch object, so the adaptive fetch size and prefetch accounting share one pass.
 */
export function estimatePrefetchBytes(batch: PrefetchSizedBatch): number {
  const cached = estimatedBytesByBatch.get(batch);
  if (cached !== undefined) return cached;

  const messages = batch.rawMessages ?? batch.messages;
  const decoded = messages && recordSetMetrics.get(messages);
  if (decoded) return Math.max(1, decoded.bytes);
  let bytes = 0;
  let previousBatchContext: RecordBatchContext | undefined;
  for (const message of messages ?? []) {
    bytes += message.byteSize + Encoder.sizeOfVarInt(message.byteSize);
    if (message.batchContext !== undefined && message.batchContext !== previousBatchContext) {
      bytes += RECORD_BATCH_OVERHEAD_BYTES;
      previousBatchContext = message.batchContext;
    }
  }

  const estimate = bytes > 0 ? bytes : 1;
  estimatedBytesByBatch.set(batch, estimate);
  return estimate;
}

export interface PushForNodeOptions<T> {
  onSettled?: (batch: T) => void;
  onEnqueued?: (batch: T) => void;
}

export interface WorkerQueue<T> {
  push: (...batches: T[]) => Promise<void>;
  pushForNode: (nodeId: string, batches: readonly T[], options?: PushForNodeOptions<T>) => Promise<void>;
  discardQueued: (predicate?: (batch: T) => boolean) => number;
  interrupt: () => void;
  resetFailure: () => void;
  idle: () => Promise<void>;
  failed: () => Promise<never>;
  getWorkers: () => Worker<T>[];
  buffered: () => { batches: number; bytes: number };
}

interface NodeUsage {
  batches: number;
  bytes: number;
}

interface InternalItem<T> extends QueueItem<T> {
  nodeId: string;
  bytes: number;
  markStarted: () => void;
}

export function createWorkerQueue<T>({
  workers,
  maxBatchesPerNode = DEFAULT_PREFETCH_MAX_BATCHES,
  maxBytesPerNode = DEFAULT_PREFETCH_MAX_BYTES,
  getBatchBytes = estimatePrefetchBytes as (batch: T) => number,
  isStale,
}: {
  workers: Worker<T>[];
  maxBatchesPerNode?: number;
  maxBytesPerNode?: number;
  getBatchBytes?: (batch: T) => number;
  isStale?: (batch: T) => boolean;
}): WorkerQueue<T> {
  const asError = (reason: unknown): Error => (reason instanceof Error ? reason : new Error(String(reason)));

  const queue = new FifoQueue<InternalItem<T>>();
  const usage = new Map<string, NodeUsage>();
  let inFlight = 0;
  let error: Error | undefined;
  let interruptGeneration = 0;
  const errorWaiters: Array<(reason: Error) => void> = [];
  const capacityWaiters: Array<() => void> = [];
  const idleWaiters: Array<() => void> = [];

  const getUsage = (nodeId: string): NodeUsage => {
    const current = usage.get(nodeId);
    if (current) return current;
    const created: NodeUsage = { batches: 0, bytes: 0 };
    usage.set(nodeId, created);
    return created;
  };

  const addUsage = (nodeId: string, bytes: number): void => {
    const current = getUsage(nodeId);
    current.batches += 1;
    current.bytes += bytes;
  };

  const releaseUsage = (nodeId: string, bytes: number): void => {
    const current = usage.get(nodeId);
    if (!current) return;
    current.batches = Math.max(0, current.batches - 1);
    current.bytes = Math.max(0, current.bytes - bytes);
    if (current.batches === 0 && current.bytes === 0) usage.delete(nodeId);
  };

  const wake = (waiters: Array<() => void>): void => {
    if (waiters.length === 0) return;
    const pending = waiters.splice(0, waiters.length);
    for (const resolve of pending) resolve();
  };

  const notifyIdle = (): void => {
    if (queue.length === 0 && inFlight === 0) wake(idleWaiters);
  };

  const fail = (reason: unknown): void => {
    if (error != null) return;
    error = asError(reason);
    wake(capacityWaiters);
    const waiters = errorWaiters.splice(0, errorWaiters.length);
    for (const reject of waiters) reject(error);
  };

  const canAccept = (nodeId: string, bytes: number): boolean => {
    const current = getUsage(nodeId);
    if (current.batches === 0) return true;
    return current.batches < maxBatchesPerNode && current.bytes + bytes <= maxBytesPerNode;
  };

  const waitForCapacity = async (nodeId: string, bytes: number, generation: number): Promise<void> => {
    while (error == null && interruptGeneration === generation && !canAccept(nodeId, bytes)) {
      await new Promise<void>((resolve) => {
        capacityWaiters.push(resolve);
      });
    }
  };

  const finishItem = (
    item: InternalItem<T>,
    started: { value: boolean },
    onSettled: (() => void) | undefined,
    reason?: unknown,
  ): void => {
    if (started.value) {
      inFlight = Math.max(0, inFlight - 1);
      started.value = false;
    }
    releaseUsage(item.nodeId, item.bytes);
    onSettled?.();
    wake(capacityWaiters);
    notifyIdle();
    if (reason != null) fail(reason);
  };

  const dequeue = (): InternalItem<T> | undefined => {
    while (queue.length > 0) {
      const item = queue.shift();
      if (item == null) return undefined;
      if (isStale?.(item.batch)) {
        item.resolve();
        continue;
      }
      inFlight += 1;
      item.markStarted();
      return item;
    }
    return undefined;
  };

  const startWorkers = (): void => {
    for (const worker of workers) {
      void worker.run({
        next: () => dequeue(),
      });
    }
  };

  const pushForNode = async (nodeId: string, batches: readonly T[], options?: PushForNodeOptions<T>): Promise<void> => {
    if (batches.length === 0) return;
    if (error != null) throw asError(error);

    const generation = interruptGeneration;
    for (const batch of batches) {
      if (interruptGeneration !== generation) return;
      const bytes = Math.max(1, getBatchBytes(batch));
      if (error == null) {
        await waitForCapacity(nodeId, bytes, generation);
      }
      if (interruptGeneration !== generation) return;

      addUsage(nodeId, bytes);
      const started = { value: false };
      const item: InternalItem<T> = {
        batch,
        nodeId,
        bytes,
        markStarted: () => {
          started.value = true;
        },
        resolve: () => {
          finishItem(item, started, () => options?.onSettled?.(batch));
        },
        reject: (reason) => {
          finishItem(item, started, () => options?.onSettled?.(batch), reason);
        },
      };
      queue.push(item);
      options?.onEnqueued?.(batch);
      startWorkers();
    }
    if (error != null) throw asError(error);
  };

  const push = async (...batches: T[]): Promise<void> => {
    await pushForNode('default', batches);
  };

  const discardQueued = (predicate?: (batch: T) => boolean): number => {
    const droppedItems = queue.extract(predicate == null ? undefined : (item) => predicate(item.batch));
    let firstError: unknown;
    let hasError = false;
    if (droppedItems.length > 0) {
      // Keep idle waiters paused until every discarded item has released usage and settled.
      inFlight += 1;
      try {
        for (const item of droppedItems) {
          try {
            item.resolve();
          } catch (err) {
            if (!hasError) {
              firstError = err;
              hasError = true;
            }
          }
        }
      } finally {
        inFlight -= 1;
      }
      wake(capacityWaiters);
    }
    notifyIdle();
    if (hasError) throw firstError;
    return droppedItems.length;
  };

  const interrupt = (): void => {
    interruptGeneration += 1;
    errorWaiters.length = 0;
    wake(capacityWaiters);
  };

  const resetFailure = (): void => {
    error = undefined;
  };

  const idle = async (): Promise<void> => {
    while (queue.length > 0 || inFlight > 0) {
      await new Promise<void>((resolve) => {
        idleWaiters.push(resolve);
      });
    }
  };

  const failed = (): Promise<never> =>
    new Promise((_, reject) => {
      if (error != null) {
        reject(error);
        return;
      }
      errorWaiters.push(reject);
    });

  const getWorkers = (): Worker<T>[] => workers;

  const buffered = (): { batches: number; bytes: number } => {
    let batches = 0;
    let bytes = 0;
    for (const current of usage.values()) {
      batches += current.batches;
      bytes += current.bytes;
    }
    return { batches, bytes };
  };

  return { push, pushForNode, discardQueued, interrupt, resetFailure, idle, failed, getWorkers, buffered };
}
