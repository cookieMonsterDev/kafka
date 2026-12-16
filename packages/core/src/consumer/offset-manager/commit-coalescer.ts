import { INT_32_MAX_VALUE } from '../../constants';
import type { Offsets, PartitionOffset, TopicOffsets, TopicPartition } from '../types';

export interface PendingPartitionCommit {
  topic: string;
  partition: number;
  offset: bigint;
  metadata?: string | null;
  enqueuedSeq: number;
}

export interface CommitCoalescerOptions {
  /** Window in milliseconds to coalesce manual `commitOffsets()` calls. Must be positive. */
  lingerMs: number;
  /** Monotonic assignment sequence recorded on enqueue. Defaults to `() => 0`. */
  currentAssignmentSeq?: () => number;
  /**
   * Returns whether `entry` is still continuously owned (not revoked or lost since enqueue).
   * Omit when partitions cannot be revoked (for example, in assign mode).
   */
  isOwned?: (entry: PendingPartitionCommit) => boolean;
  /** Called when one or more pending partitions are dropped before sending. */
  onDrop?: (dropped: readonly TopicPartition[]) => void;
  /**
   * Sends one coalesced batch. Call `resolveTopics()` on each attempt (including retries) so
   * partitions revoked in the meantime are dropped before sending; return without sending if it
   * is empty.
   */
  send: (resolveTopics: () => TopicOffsets[]) => Promise<void>;
}

interface Waiter {
  resolve: () => void;
  reject: (error: unknown) => void;
}

function groupEntriesByTopic(entries: readonly PendingPartitionCommit[]): TopicOffsets[] {
  const byTopic = new Map<string, PartitionOffset[]>();
  for (const entry of entries) {
    let partitions = byTopic.get(entry.topic);
    if (!partitions) {
      partitions = [];
      byTopic.set(entry.topic, partitions);
    }
    partitions.push(
      entry.metadata !== undefined
        ? { partition: entry.partition, offset: entry.offset, metadata: entry.metadata }
        : { partition: entry.partition, offset: entry.offset },
    );
  }

  const topics: TopicOffsets[] = [];
  for (const [topic, partitions] of byTopic) {
    topics.push({ topic, partitions });
  }
  return topics;
}

/**
 * Coalesces manual `commitOffsets()` calls made within `lingerMs` into a single `OffsetCommit`
 * carrying the highest offset per partition. At most one coalesced flush is in flight at a time so
 * an earlier retry can never overwrite a newer offset; calls arriving while a flush is in flight
 * keep coalescing into the next batch.
 */
export class CommitCoalescer {
  readonly #lingerMs: number;
  readonly #currentAssignmentSeq: () => number;
  readonly #isOwned: ((entry: PendingPartitionCommit) => boolean) | undefined;
  readonly #onDrop: ((dropped: readonly TopicPartition[]) => void) | undefined;
  readonly #send: (resolveTopics: () => TopicOffsets[]) => Promise<void>;

  readonly #pending = new Map<string, Map<number, PendingPartitionCommit>>();
  #pendingWaiters: Waiter[] = [];
  #timer: ReturnType<typeof setTimeout> | null = null;
  #timerExpired = false;
  #inFlight: Promise<void> | null = null;

  // Monotonic batch sequence numbers so `flush()` acts as a barrier for commits already queued
  // when `flush()` was called instead of chasing newly arriving commits indefinitely.
  #nextBatchSeq = 0;
  #pendingBatchSeq = 0;
  #inFlightBatchSeq = 0;
  #completedBatchSeq = 0;

  constructor({ lingerMs, currentAssignmentSeq, isOwned, onDrop, send }: CommitCoalescerOptions) {
    this.#lingerMs = lingerMs;
    this.#currentAssignmentSeq = currentAssignmentSeq ?? (() => 0);
    this.#isOwned = isOwned;
    this.#onDrop = onDrop;
    this.#send = send;
  }

  /**
   * Enqueues `offsets` into the pending coalesced batch. When `immediate` is true (e.g. during
   * `onPartitionsRevoked`), flushes without waiting for the linger window while staying serialized
   * behind any in-flight flush.
   */
  enqueue(offsets: Offsets, options?: { immediate?: boolean }): Promise<void> {
    const enqueuedSeq = this.#currentAssignmentSeq();
    let addedAny = false;

    for (const { topic, partitions } of offsets.topics) {
      if (partitions.length === 0) continue;
      let topicMap = this.#pending.get(topic);
      if (!topicMap) {
        topicMap = new Map();
        this.#pending.set(topic, topicMap);
      }
      for (const entry of partitions) {
        addedAny = true;
        const existing = topicMap.get(entry.partition);
        if (!existing || entry.offset >= existing.offset) {
          topicMap.set(entry.partition, {
            topic,
            partition: entry.partition,
            offset: entry.offset,
            ...(entry.metadata !== undefined ? { metadata: entry.metadata } : {}),
            enqueuedSeq,
          });
        }
      }
    }

    if (!addedAny) {
      return Promise.resolve();
    }

    if (this.#pendingBatchSeq === 0) {
      this.#pendingBatchSeq = ++this.#nextBatchSeq;
    }

    const promise = new Promise<void>((resolve, reject) => {
      this.#pendingWaiters.push({ resolve, reject });
    });

    if (options?.immediate) {
      this.#clearTimer();
      this.#timerExpired = true;
      this.#drainIfIdle();
    } else if (this.#timer === null && !this.#timerExpired) {
      this.#scheduleTimer();
    }

    return promise;
  }

  /**
   * Flushes any pending batch immediately and waits until everything in flight or queued at the
   * time of the call has settled (without blocking on newer batches enqueued afterward). Never
   * rejects; individual caller promises settle with the send outcome.
   */
  async flush(): Promise<void> {
    const targetSeq = Math.max(this.#pendingBatchSeq, this.#inFlightBatchSeq);
    if (targetSeq === 0) return;

    while (this.#completedBatchSeq < targetSeq) {
      if (this.#pendingBatchSeq > 0 && this.#pendingBatchSeq <= targetSeq) {
        this.#clearTimer();
        this.#timerExpired = true;
        this.#drainIfIdle();
      }
      if (this.#inFlight !== null) {
        await this.#inFlight;
      } else {
        break;
      }
    }
  }

  /**
   * Drops pending entries that are no longer continuously owned (after revocation or partition
   * loss). If no pending partitions remain, cancels the linger timer and resolves waiting callers
   * immediately without sending an `OffsetCommit`.
   */
  pruneRevoked(): void {
    if (!this.#isOwned || this.#pending.size === 0) return;

    const dropped: TopicPartition[] = [];
    for (const [topic, partitions] of this.#pending) {
      for (const [partition, entry] of partitions) {
        if (!this.#isOwned(entry)) {
          partitions.delete(partition);
          dropped.push({ topic, partition });
        }
      }
      if (partitions.size === 0) {
        this.#pending.delete(topic);
      }
    }

    if (dropped.length > 0) {
      this.#notifyDrop(dropped);
    }

    if (this.#pending.size === 0 && this.#pendingWaiters.length > 0) {
      this.#clearTimer();
      this.#timerExpired = false;
      const batchSeq = this.#pendingBatchSeq;
      this.#pendingBatchSeq = 0;
      if (batchSeq > this.#completedBatchSeq) {
        this.#completedBatchSeq = batchSeq;
      }
      const waiters = this.#pendingWaiters;
      this.#pendingWaiters = [];
      for (const waiter of waiters) {
        waiter.resolve();
      }
    }
  }

  #notifyDrop(dropped: readonly TopicPartition[]): void {
    if (!this.#onDrop) return;
    try {
      this.#onDrop(dropped);
    } catch {
      // Never let a diagnostic hook break assignment updates or commit settlement.
    }
  }

  #scheduleTimer(): void {
    const delay = Math.min(this.#lingerMs, INT_32_MAX_VALUE);
    // Intentionally kept referenced (like the producer's linger timer) so pending commits flush
    // before an otherwise idle process exits; always cleared on flush or prune.
    this.#timer = setTimeout(() => {
      this.#timer = null;
      this.#timerExpired = true;
      this.#drainIfIdle();
    }, delay);
  }

  #clearTimer(): void {
    if (this.#timer !== null) {
      clearTimeout(this.#timer);
      this.#timer = null;
    }
  }

  #takePendingEntries(): PendingPartitionCommit[] {
    const entries: PendingPartitionCommit[] = [];
    for (const partitions of this.#pending.values()) {
      for (const entry of partitions.values()) {
        entries.push(entry);
      }
    }
    this.#pending.clear();
    return entries;
  }

  #drainIfIdle(): void {
    if (this.#inFlight !== null) return;
    if (this.#pendingWaiters.length === 0) {
      this.#timerExpired = false;
      return;
    }

    this.#clearTimer();
    this.#timerExpired = false;

    const batchSeq = this.#pendingBatchSeq;
    this.#pendingBatchSeq = 0;
    this.#inFlightBatchSeq = batchSeq;

    const entries = this.#takePendingEntries();
    const waiters = this.#pendingWaiters;
    this.#pendingWaiters = [];

    const run = this.#sendBatch(entries, waiters).finally(() => {
      if (this.#inFlight === run) {
        this.#inFlight = null;
        this.#inFlightBatchSeq = 0;
      }
      if (batchSeq > this.#completedBatchSeq) {
        this.#completedBatchSeq = batchSeq;
      }
      if (this.#timerExpired && this.#pendingWaiters.length > 0) {
        this.#drainIfIdle();
      }
    });
    this.#inFlight = run;
  }

  async #sendBatch(entries: readonly PendingPartitionCommit[], waiters: readonly Waiter[]): Promise<void> {
    try {
      let remaining = entries;
      const computeTopics = (): TopicOffsets[] => {
        if (this.#isOwned) {
          const kept: PendingPartitionCommit[] = [];
          const dropped: TopicPartition[] = [];
          for (const entry of remaining) {
            if (this.#isOwned(entry)) {
              kept.push(entry);
            } else {
              dropped.push({ topic: entry.topic, partition: entry.partition });
            }
          }
          remaining = kept;
          if (dropped.length > 0) {
            this.#notifyDrop(dropped);
          }
        }
        return groupEntriesByTopic(remaining);
      };

      let firstTopics: TopicOffsets[] | null = computeTopics();
      if (firstTopics.length === 0) {
        for (const waiter of waiters) {
          waiter.resolve();
        }
        return;
      }

      const resolveTopics = (): TopicOffsets[] => {
        if (firstTopics !== null) {
          const topics = firstTopics;
          firstTopics = null;
          return topics;
        }
        return computeTopics();
      };

      await this.#send(resolveTopics);
      for (const waiter of waiters) {
        waiter.resolve();
      }
    } catch (error) {
      for (const waiter of waiters) {
        waiter.reject(error);
      }
    }
  }
}
