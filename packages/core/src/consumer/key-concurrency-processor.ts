import { isRebalancing, isRejectedMember } from '../cluster/error-classifier';
import { isKafkaError } from '../errors';
import type { Logger } from '../loggers/index';
import { FifoQueue } from '../utils/fifo-queue';
import { isPromiseLike } from '../utils/is-promise-like';
import { runHooks } from '../utils/run-hooks';
import type { Batch } from './batch';
import type { ConsumerHooks, ConsumerRunConfig, KafkaMessage } from './types';

/** Bound the number of records between clock reads when handlers prevent timers from running. */
const HEARTBEAT_CLOCK_CHECK_RECORDS = 16;

/** Sentinel bucket for `key: null` messages so they never collide with empty `Buffer.alloc(0)` keys. */
const NULL_KEY = Symbol('null-key');
type MessageKey = string | typeof NULL_KEY;

/**
 * Lossless map key for a Kafka message key. `'latin1'` maps every byte `0x00..0xFF` bijectively to
 * a single code unit, unlike `'utf8'` which collapses distinct invalid byte sequences to U+FFFD.
 */
function messageKeyOf(message: KafkaMessage): MessageKey {
  return message.key == null ? NULL_KEY : message.key.toString('latin1');
}

export interface KeyConcurrencyProcessorOptions {
  batch: Batch;
  keyConcurrency: number;
  maxRecords: number;
  windowSize: number;
  eachMessage: NonNullable<ConsumerRunConfig['eachMessage']>;
  hooks?: ConsumerHooks;
  logger: Logger;
  isRunning: () => boolean;
  resolveOffset: (offset: bigint) => void;
  pause: () => () => void;
  heartbeat: () => Promise<void>;
  heartbeatIfDue: () => Promise<void> | undefined;
  isHeartbeatDue: () => boolean;
  commitBetweenSlices: () => Promise<void> | undefined;
  autoCommitOnError: () => Promise<void> | undefined;
  registerActiveDrain?: (waitUntilDrained: () => Promise<void>) => () => void;
}

/**
 * Processes one partition's `Batch` with up to `keyConcurrency` messages in flight at once while
 * preserving strict offset order for messages that share a key (or have a `null` key).
 *
 * Contiguous watermark invariant: `resolveOffset` only advances to the highest offset below which
 * every message in the batch has finished successfully, preserving at-least-once delivery.
 *
 * Lifecycle invariant: on pause, seek, revoke, shutdown, or handler error, no new messages are
 * started and all currently in-flight messages settle before this function resolves or rejects.
 */
export async function processBatchWithKeyConcurrency({
  batch,
  keyConcurrency,
  maxRecords,
  windowSize,
  eachMessage,
  hooks,
  logger,
  isRunning,
  resolveOffset,
  pause,
  heartbeat,
  heartbeatIfDue,
  isHeartbeatDue,
  commitBetweenSlices,
  autoCommitOnError,
  registerActiveDrain,
}: KeyConcurrencyProcessorOptions): Promise<void> {
  const { topic, partition, messages, partitionState } = batch;
  const total = messages.length;
  if (total === 0) return;

  const onConsumeHooks = hooks?.onConsume?.length ? hooks.onConsume : undefined;
  const completed = new Uint8Array(total);
  const activeKeys = new Set<MessageKey>();
  const pendingByKey = new Map<MessageKey, FifoQueue<number>>();
  const readyKeys = new FifoQueue<MessageKey>();
  const inFlightIndices = new Set<number>();
  const activeHeartbeatCounts = new Map<number, number>();

  let watermarkIndex = 0;
  let nextIndex = 0;
  let resolvedInCurrentSlice = 0;
  let completionsUntilHeartbeatCheck = HEARTBEAT_CLOCK_CHECK_RECORDS;
  let hasError = false;
  let firstError: unknown;
  let shouldAutoCommitOnError = false;
  let drainCompleted = false;
  let dispatching = false;
  let doneResolved = false;
  let doneResolve: (() => void) | null = null;
  const background: { heartbeat: Promise<void> | null; sliceCommit: Promise<void> | null } = {
    heartbeat: null,
    sliceCommit: null,
  };
  let sliceCommitQueued = false;
  let drainWaiters: Array<() => void> = [];

  const shouldStop = (): boolean =>
    hasError ||
    !isRunning() ||
    partitionState?.pendingSeek != null ||
    partitionState?.isPaused === true ||
    partitionState?.isRevoking === true ||
    partitionState?.isAssigned === false;

  const notifyDrainWaiters = (force = false): void => {
    if (drainWaiters.length === 0) return;
    if (!force && inFlightIndices.size - activeHeartbeatCounts.size > 0) return;
    drainCompleted = true;
    const waiters = drainWaiters;
    drainWaiters = [];
    for (const resolve of waiters) resolve();
  };

  /**
   * Per-message heartbeat wrapper: tracks distinct in-flight handlers currently blocked in
   * `heartbeat()`, so concurrent or fire-and-forget calls from one handler cannot undercount
   * other still-running handlers during revocation drain.
   */
  const createHandlerHeartbeat = (index: number): (() => Promise<void>) => {
    return async (): Promise<void> => {
      if (!inFlightIndices.has(index)) {
        await heartbeat();
        return;
      }
      activeHeartbeatCounts.set(index, (activeHeartbeatCounts.get(index) ?? 0) + 1);
      notifyDrainWaiters();
      try {
        await heartbeat();
      } finally {
        const remaining = (activeHeartbeatCounts.get(index) ?? 0) - 1;
        if (remaining > 0 && inFlightIndices.has(index)) {
          activeHeartbeatCounts.set(index, remaining);
        } else {
          activeHeartbeatCounts.delete(index);
        }
      }
    };
  };

  const recordHandlerError = (message: KafkaMessage, err: unknown): void => {
    if (!isKafkaError(err)) {
      logger.error('Error when calling eachMessage', {
        topic,
        partition,
        offset: message.offset,
        stack: (err as Error).stack,
        error: err,
      });
    }

    if (!hasError) {
      hasError = true;
      firstError = err;
      shouldAutoCommitOnError = !isRejectedMember(err);
    } else if (isRejectedMember(err)) {
      shouldAutoCommitOnError = false;
    }
  };

  const recordBackgroundError = (err: unknown, commitOnError: boolean): void => {
    if (!hasError) {
      hasError = true;
      firstError = err;
      shouldAutoCommitOnError = commitOnError && !isRejectedMember(err);
    } else if (isRejectedMember(err)) {
      shouldAutoCommitOnError = false;
    }
  };

  const checkDone = (): void => {
    if (doneResolved || inFlightIndices.size > 0) return;
    if (watermarkIndex === total || shouldStop()) {
      doneResolved = true;
      doneResolve?.();
    }
  };

  const startSliceCommitIfNeeded = (): void => {
    if (background.sliceCommit !== null || shouldStop()) return;
    if (resolvedInCurrentSlice < maxRecords && !sliceCommitQueued) return;

    if (resolvedInCurrentSlice >= maxRecords) {
      resolvedInCurrentSlice %= maxRecords;
    }
    sliceCommitQueued = false;

    const commitPromise = commitBetweenSlices();
    if (!commitPromise) return;

    background.sliceCommit = commitPromise.then(
      () => {
        background.sliceCommit = null;
        if (sliceCommitQueued && watermarkIndex < total && !shouldStop()) {
          startSliceCommitIfNeeded();
        }
      },
      (err: unknown) => {
        background.sliceCommit = null;
        sliceCommitQueued = false;
        recordBackgroundError(err, false);
        checkDone();
      },
    );
  };

  const checkHeartbeatIfNeeded = (): void => {
    if (background.heartbeat !== null || shouldStop()) return;
    if (!isHeartbeatDue() && completionsUntilHeartbeatCheck > 0) return;

    completionsUntilHeartbeatCheck = HEARTBEAT_CLOCK_CHECK_RECORDS;
    const heartbeatPromise = heartbeatIfDue();
    if (!heartbeatPromise) return;

    background.heartbeat = heartbeatPromise.then(
      () => {
        background.heartbeat = null;
      },
      (err: unknown) => {
        background.heartbeat = null;
        recordBackgroundError(err, isRebalancing(err));
        checkDone();
      },
    );
  };

  const advanceWatermark = (): void => {
    const start = watermarkIndex;
    while (watermarkIndex < total && completed[watermarkIndex] === 1) {
      watermarkIndex += 1;
    }
    if (watermarkIndex > start) {
      // Never re-create a resolved offset entry after revocation drain finished or ownership was lost.
      if (!drainCompleted && partitionState?.isAssigned !== false) {
        resolveOffset(messages[watermarkIndex - 1]!.offset);
      }
      resolvedInCurrentSlice += watermarkIndex - start;
      if (resolvedInCurrentSlice >= maxRecords) {
        if (background.sliceCommit !== null) {
          resolvedInCurrentSlice %= maxRecords;
          sliceCommitQueued = true;
        } else {
          startSliceCommitIfNeeded();
        }
      }
    }
  };

  const onAsyncComplete = (index: number, key: MessageKey): void => {
    inFlightIndices.delete(index);
    activeHeartbeatCounts.delete(index);
    activeKeys.delete(key);
    completed[index] = 1;
    advanceWatermark();
    if (pendingByKey.has(key)) {
      readyKeys.push(key);
    }
    completionsUntilHeartbeatCheck -= 1;
    notifyDrainWaiters();
    dispatch();
  };

  const onAsyncReject = (index: number, key: MessageKey, message: KafkaMessage, err: unknown): void => {
    inFlightIndices.delete(index);
    activeHeartbeatCounts.delete(index);
    activeKeys.delete(key);
    recordHandlerError(message, err);
    notifyDrainWaiters();
    dispatch();
  };

  const launchMessage = (index: number, key: MessageKey): boolean => {
    const message = messages[index]!;
    const handlerHeartbeat = createHandlerHeartbeat(index);

    inFlightIndices.add(index);
    activeKeys.add(key);

    if (onConsumeHooks) {
      runHooks(onConsumeHooks, { topic, partition, message }, 'onConsume', logger)
        .then(() => eachMessage({ topic, partition, message, heartbeat: handlerHeartbeat, pause }))
        .then(
          () => onAsyncComplete(index, key),
          (err: unknown) => onAsyncReject(index, key, message, err),
        );
      return false;
    }

    let handled: unknown;
    try {
      handled = eachMessage({ topic, partition, message, heartbeat: handlerHeartbeat, pause });
    } catch (err) {
      inFlightIndices.delete(index);
      activeHeartbeatCounts.delete(index);
      activeKeys.delete(key);
      recordHandlerError(message, err);
      notifyDrainWaiters();
      return true;
    }

    if (isPromiseLike(handled)) {
      Promise.resolve(handled).then(
        () => onAsyncComplete(index, key),
        (err: unknown) => onAsyncReject(index, key, message, err),
      );
      return false;
    }

    // Completed synchronously: mark done, advance watermark, and continue iteratively.
    inFlightIndices.delete(index);
    activeHeartbeatCounts.delete(index);
    activeKeys.delete(key);
    completed[index] = 1;
    advanceWatermark();
    if (pendingByKey.has(key)) {
      readyKeys.push(key);
    }
    completionsUntilHeartbeatCheck -= 1;
    notifyDrainWaiters();
    return true;
  };

  const dispatch = (): void => {
    if (dispatching) return;
    dispatching = true;
    try {
      while (!shouldStop() && inFlightIndices.size < keyConcurrency) {
        let index: number | undefined;
        let key: MessageKey | undefined;

        // Prioritize keys that already have scanned-ahead messages (lower offsets).
        while (readyKeys.length > 0) {
          const candidateKey = readyKeys.shift();
          if (candidateKey === undefined) break;
          const queue = pendingByKey.get(candidateKey);
          if (!queue || queue.length === 0) {
            pendingByKey.delete(candidateKey);
            continue;
          }
          const nextForKey = queue.shift();
          if (queue.length === 0) {
            pendingByKey.delete(candidateKey);
          }
          if (nextForKey !== undefined) {
            index = nextForKey;
            key = candidateKey;
            break;
          }
        }

        // Otherwise scan ahead within the sliding window for an inactive key.
        while (index === undefined && nextIndex < total && nextIndex - watermarkIndex < windowSize) {
          const candidateIndex = nextIndex;
          nextIndex += 1;
          const candidateKey = messageKeyOf(messages[candidateIndex]!);
          if (activeKeys.has(candidateKey)) {
            let queue = pendingByKey.get(candidateKey);
            if (!queue) {
              queue = new FifoQueue<number>();
              pendingByKey.set(candidateKey, queue);
            }
            queue.push(candidateIndex);
          } else {
            index = candidateIndex;
            key = candidateKey;
          }
        }

        if (index === undefined || key === undefined) {
          break;
        }

        const completedSynchronously = launchMessage(index, key);
        if (completedSynchronously) {
          checkHeartbeatIfNeeded();
        }
      }
    } finally {
      dispatching = false;
    }

    checkHeartbeatIfNeeded();
    checkDone();
  };

  // Keep the drain registered through any trailing background heartbeat so a KIP-848 revoke
  // triggered by that heartbeat still sees this batch and auto-commits its resolved offsets.
  const unregisterDrain = registerActiveDrain?.(
    () =>
      new Promise<void>((resolve) => {
        if (inFlightIndices.size - activeHeartbeatCounts.size <= 0) {
          drainCompleted = true;
          resolve();
          return;
        }
        drainWaiters.push(resolve);
      }),
  );

  try {
    try {
      await new Promise<void>((resolve) => {
        doneResolve = resolve;
        dispatch();
      });
    } finally {
      notifyDrainWaiters(true);
    }

    // Wait for any background slice commit or heartbeat after handlers drained and revoke waiters
    // were notified, avoiding deadlocks with KIP-848 heartbeat reconciliation.
    while (background.sliceCommit) {
      await background.sliceCommit;
    }
    while (background.heartbeat) {
      await background.heartbeat;
    }
  } finally {
    unregisterDrain?.();
    notifyDrainWaiters(true);
  }

  if (hasError) {
    if (shouldAutoCommitOnError) {
      await autoCommitOnError();
    }
    throw firstError;
  }

  // Like `eachBatch` and sequential `eachMessage`, move past trailing control or filtered records
  // once every message was handled and the partition is still actively assigned and running.
  const lastOffset = batch.lastOffset();
  const lastMessage = messages[total - 1];
  if (
    watermarkIndex === total &&
    !drainCompleted &&
    isRunning() &&
    lastMessage &&
    lastOffset > lastMessage.offset &&
    partitionState?.pendingSeek == null &&
    partitionState?.isPaused !== true &&
    partitionState?.isRevoking !== true &&
    partitionState?.isAssigned !== false
  ) {
    resolveOffset(lastOffset);
  }
}
