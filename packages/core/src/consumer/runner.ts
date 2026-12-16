import { EventEmitter } from 'node:events';
import { isRebalancing, isRejectedMember } from '../cluster/error-classifier';
import { INT_32_MAX_VALUE } from '../constants';
import { isKafkaError, KafkaNonRetriableError } from '../errors';
import type { InstrumentationEventEmitter } from '../instrumentation/emitter';
import type { Logger } from '../loggers/index';
import { retrier, type RetryOptions } from '../retry/index';
import { isPromiseLike } from '../utils/is-promise-like';
import { runHooks } from '../utils/run-hooks';
import { Batch } from './batch';
import type { ConsumerGroupHandle } from './consumer-group';
import { createFetchManager, type FetchManager } from './fetch-manager';
import {
  END_BATCH_PROCESS,
  FETCH,
  FETCH_START,
  REBALANCING,
  START_BATCH_PROCESS,
  type BatchProcessPayload,
} from './instrumentation-events';
import { processBatchWithKeyConcurrency } from './key-concurrency-processor';
import type { ConsumerHooks, ConsumerRunConfig, EachBatchHandler, Offsets } from './types';
import { DEFAULT_PREFETCH_MAX_BATCHES, DEFAULT_PREFETCH_MAX_BYTES, estimatePrefetchBytes } from './worker-queue';

const CONSUMING_START = 'consuming-start';
const CONSUMING_STOP = 'consuming-stop';

/**
 * Default `maxRecords` for `eachMessage` (Java `max.poll.records` default). `eachBatch` has no
 * default cap: a batch handler is designed to receive a whole batch unless the caller opts in.
 */
const DEFAULT_MAX_RECORDS_EACH_MESSAGE = 500;
/** Bound the number of records between clock reads when handlers prevent timers from running. */
const HEARTBEAT_CLOCK_CHECK_RECORDS = 16;

function createBatchProcessPayload(batch: Batch, batchSize: number): BatchProcessPayload {
  return {
    topic: batch.topic,
    partition: batch.partition,
    highWatermark: batch.highWatermark,
    offsetLag: batch.offsetLag(),
    offsetLagLow: batch.offsetLagLow(),
    batchSize,
    firstOffset: batch.firstOffset(),
    lastOffset: batch.lastOffset(),
  };
}

export interface RunnerOptions {
  logger: Logger;
  consumerGroup: ConsumerGroupHandle;
  instrumentationEmitter: InstrumentationEventEmitter;
  eachBatchAutoResolve?: boolean;
  concurrency: number;
  keyConcurrency?: number;
  prefetchMaxBatches?: number;
  prefetchMaxBytes?: number;
  eachBatch?: EachBatchHandler | null;
  eachMessage?: ConsumerRunConfig['eachMessage'];
  onCrash: (reason: Error) => void | Promise<void>;
  retry?: RetryOptions;
  autoCommit?: boolean;
  /** Whether `run()` set `autoCommitInterval` or `autoCommitThreshold`. See {@link Runner.hasAutoCommitCadence}. */
  hasAutoCommitCadence?: boolean;
  /** Ordered async `onConsume` hook. See {@link ConsumerHooks}. */
  hooks?: ConsumerHooks;
  maxRecords?: number;
}

function sliceMessages<T>(items: readonly T[], size: number): T[][] {
  const chunks: T[][] = [];
  for (let i = 0; i < items.length; i += size) {
    chunks.push(items.slice(i, i + size));
  }
  return chunks;
}

/**
 * Split an already-fetched batch into `maxRecords`-sized sub-batches for `eachBatch`. This is
 * purely a client-side delivery slice: the broker already returned every record in `batch` (the
 * Fetch request's `maxBytes`/`maxBytesPerPartition` are untouched), this only changes how many
 * records reach the handler per `eachBatch` invocation.
 */
function sliceBatchForMaxRecords(batch: Batch, maxRecords: number): Batch[] {
  return sliceMessages(batch.messages, maxRecords).map(
    (messages) =>
      new Batch(batch.topic, batch.fetchedOffset, {
        partition: batch.partition,
        highWatermark: batch.highWatermark,
        messages,
        // `batch.messages` is already fully filtered (aborted transactions and control records
        // removed), so passing `null` here skips redundant, already-satisfied re-filtering.
        abortedTransactions: null,
      }),
  );
}

export class Runner extends EventEmitter {
  logger: Logger;
  consumerGroup: ConsumerGroupHandle;
  instrumentationEmitter: InstrumentationEventEmitter;
  eachBatchAutoResolve: boolean;
  eachBatch: EachBatchHandler | null | undefined;
  eachMessage: ConsumerRunConfig['eachMessage'];
  retrier: ReturnType<typeof retrier>;
  onCrash: (reason: Error) => void | Promise<void>;
  autoCommit: boolean;
  /**
   * `true` when `autoCommitInterval` or `autoCommitThreshold` is set. Without either, offsets
   * are committed once per fetched batch, never between its `maxRecords` slices.
   */
  readonly hasAutoCommitCadence: boolean;
  hooks: ConsumerHooks | undefined;
  /**
   * Raw `maxRecords` as configured. `null` means "not set": `eachMessage` falls back to
   * {@link DEFAULT_MAX_RECORDS_EACH_MESSAGE}; `eachBatch` stays unlimited.
   */
  maxRecords: number | null;
  /** Max in-flight messages per partition for `eachMessage`, ordered per key. `1` keeps the sequential path. */
  readonly keyConcurrency: number;
  fetchManager: FetchManager<Batch>;
  running = false;
  shuttingDown = false;
  #consuming = false;
  #starting = false;
  #stopPromise: Promise<void> | null = null;
  #heartbeatDue = false;
  #heartbeatTimer: ReturnType<typeof setTimeout> | undefined;
  #heartbeatTimerAt = Infinity;

  constructor({
    logger,
    consumerGroup,
    instrumentationEmitter,
    eachBatchAutoResolve = true,
    concurrency,
    keyConcurrency = 1,
    prefetchMaxBatches = DEFAULT_PREFETCH_MAX_BATCHES,
    prefetchMaxBytes = DEFAULT_PREFETCH_MAX_BYTES,
    eachBatch,
    eachMessage,
    onCrash,
    retry,
    autoCommit = true,
    hasAutoCommitCadence = false,
    hooks,
    maxRecords,
  }: RunnerOptions) {
    super();
    if (!Number.isInteger(keyConcurrency) || keyConcurrency < 1) {
      throw new KafkaNonRetriableError('Consumer keyConcurrency must be a positive integer.');
    }
    this.logger = logger.namespace('Runner');
    this.consumerGroup = consumerGroup;
    this.instrumentationEmitter = instrumentationEmitter;
    this.eachBatchAutoResolve = eachBatchAutoResolve;
    this.eachBatch = eachBatch;
    this.eachMessage = eachMessage;
    this.retrier = retrier({ ...retry });
    this.onCrash = onCrash;
    this.autoCommit = autoCommit;
    this.hasAutoCommitCadence = hasAutoCommitCadence;
    this.hooks = hooks;
    this.maxRecords = maxRecords ?? null;
    this.keyConcurrency = keyConcurrency;
    this.fetchManager = createFetchManager<Batch>({
      logger: this.logger,
      getNodeIds: () => this.consumerGroup.getNodeIds(),
      fetch: (nodeId) => this.fetch(nodeId),
      handler: async (batch) => {
        const { partitionPipeline } = this.consumerGroup;
        partitionPipeline.beginProcessing(batch);
        try {
          await this.handleBatch(batch);
        } finally {
          partitionPipeline.endProcessing(batch);
        }
      },
      concurrency,
      prefetchMaxBatches,
      prefetchMaxBytes,
      getBatchBytes: (batch) => estimatePrefetchBytes(batch),
      isBatchCurrent: (batch) => this.consumerGroup.partitionPipeline.isBatchCurrent(batch),
      settleBatch: (batch) => this.consumerGroup.partitionPipeline.settle(batch),
    });
  }

  get consuming(): boolean {
    return this.#consuming;
  }

  set consuming(value: boolean) {
    if (this.#consuming !== value) {
      this.#consuming = value;
      this.emit(value ? CONSUMING_START : CONSUMING_STOP);
    }
  }

  async start(): Promise<void> {
    if (this.running || this.shuttingDown) return;

    this.#starting = true;
    try {
      await this.consumerGroup.connect();
      if (this.shuttingDown) return;
      await this.consumerGroup.joinAndSync();
      if (this.shuttingDown) {
        await this.consumerGroup.leave();
        return;
      }
    } catch (e) {
      await this.onCrash(e as Error);
      return;
    } finally {
      this.#starting = false;
    }

    this.running = true;
    this.scheduleFetchManager();
  }

  scheduleFetchManager = (): void => {
    if (!this.running || this.shuttingDown) {
      this.consuming = false;
      this.logger.info('consumer not running, exiting', {
        groupId: this.consumerGroup.groupId,
        memberId: this.consumerGroup.memberId,
      });
      return;
    }

    this.consuming = true;

    this.retrier(async (bail, retryCount, retryTime) => {
      if (!this.running || this.shuttingDown) return;

      try {
        await this.fetchManager.start();
      } catch (e) {
        const error = e as Error & { type?: string };

        if (isRebalancing(error)) {
          if (!this.running || this.shuttingDown) return;

          this.logger.warn('The group is rebalancing, re-joining', {
            groupId: this.consumerGroup.groupId,
            memberId: this.consumerGroup.memberId,
            error: error.message,
          });

          this.instrumentationEmitter.emit(REBALANCING, {
            groupId: this.consumerGroup.groupId,
            memberId: this.consumerGroup.memberId,
          });

          await this.consumerGroup.joinAndSync();
          return;
        }

        if (isRejectedMember(error)) {
          if (!this.running || this.shuttingDown) return;

          this.logger.error('The coordinator is not aware of this member, re-joining the group', {
            groupId: this.consumerGroup.groupId,
            memberId: this.consumerGroup.memberId,
            error: error.message,
          });

          await this.consumerGroup.recoverRejectedMember(error);
          await this.consumerGroup.joinAndSync();
          return;
        }

        if (error.name === 'KafkaNotImplemented' || error.name === 'KafkaNoBrokerAvailableError') {
          bail(error);
          return;
        }

        this.logger.debug('Error while scheduling fetch manager, trying again...', {
          groupId: this.consumerGroup.groupId,
          memberId: this.consumerGroup.memberId,
          error: error.message,
          stack: error.stack,
          retryCount,
          retryTime,
        });

        throw error;
      }
    })
      .then(() => {
        this.scheduleFetchManager();
      })
      .catch((e: Error) => {
        void this.onCrash(e);
        this.consuming = false;
        this.running = false;
      });
  };

  async stop(): Promise<void> {
    this.#stopPromise ??= this.#performStop();
    return this.#stopPromise;
  }

  async #performStop(): Promise<void> {
    this.shuttingDown = true;
    this.consumerGroup.shuttingDown = true;
    clearTimeout(this.#heartbeatTimer);

    const shouldCleanup = this.running || this.#starting || this.#consuming;
    this.running = false;

    if (!shouldCleanup) return;

    this.logger.debug('stop consumer group', {
      groupId: this.consumerGroup.groupId,
      memberId: this.consumerGroup.memberId,
    });

    try {
      await this.consumerGroup.flushPendingCommits?.();
      await this.fetchManager.stop();
      await this.waitForConsumer();
      try {
        await this.consumerGroup.flushPendingCommits?.();
        await this.autoCommitOffsets();
      } catch {
        // Best-effort final commit so interval/threshold users do not lose offsets on disconnect.
      }
      await this.consumerGroup.leave();
    } catch {
      // Swallow stop errors, matching the original shutdown behavior.
    }
  }

  waitForConsumer(): Promise<void> {
    return new Promise((resolve) => {
      if (!this.consuming) {
        resolve();
        return;
      }

      this.logger.debug('waiting for consumer to finish...', {
        groupId: this.consumerGroup.groupId,
        memberId: this.consumerGroup.memberId,
      });

      const timeoutId = setTimeout(resolve, 10_000);
      this.once(CONSUMING_STOP, () => {
        clearTimeout(timeoutId);
        resolve();
      });
    });
  }

  async heartbeat(): Promise<void> {
    try {
      await this.consumerGroup.heartbeat();
    } catch (e) {
      if (isRebalancing(e)) {
        await this.consumerGroup.flushPendingCommits?.();
        await this.autoCommitOffsets();
      }
      throw e;
    }
  }

  #refreshHeartbeatTimer(): void {
    const dueAt = this.shuttingDown ? Infinity : this.consumerGroup.nextHeartbeatAt;
    const delay = dueAt === Infinity ? Infinity : dueAt - Date.now();
    this.#heartbeatDue = delay <= 0;
    const timerAt = delay > 0 ? dueAt : Infinity;
    if (timerAt === this.#heartbeatTimerAt) return;

    clearTimeout(this.#heartbeatTimer);
    this.#heartbeatTimerAt = timerAt;
    if (timerAt !== Infinity) {
      this.#heartbeatTimer = setTimeout(
        () => {
          this.#heartbeatTimerAt = Infinity;
          this.#heartbeatDue = true;
        },
        Math.min(delay, INT_32_MAX_VALUE),
      );
      this.#heartbeatTimer.unref();
    }
  }

  heartbeatIfDue(): Promise<void> | undefined {
    this.#refreshHeartbeatTimer();
    return this.#heartbeatDue ? this.heartbeat() : undefined;
  }

  async processEachMessage(batch: Batch): Promise<void> {
    const { topic, partition, partitionState } = batch;
    const eachMessage = this.eachMessage;
    if (!eachMessage) return;
    const resolveOffset = this.consumerGroup.resolvePartitionOffset(topic, partition);
    this.#refreshHeartbeatTimer();

    const pause = (): (() => void) => {
      this.consumerGroup.pause([{ topic, partitions: [partition] }]);
      return () => this.consumerGroup.resume([{ topic, partitions: [partition] }]);
    };
    const heartbeat = (): Promise<void> => this.heartbeat();

    // `maxRecords` slices delivery to `eachMessage` (default 500), mirroring Java's
    // `max.poll.records`: the broker already returned the full batch (the Fetch request is
    // untouched). With `autoCommitInterval` or `autoCommitThreshold` set, a commit can happen
    // between slices; otherwise `handleBatch` commits once after the whole batch.
    const maxRecords = this.maxRecords ?? DEFAULT_MAX_RECORDS_EACH_MESSAGE;

    if (this.keyConcurrency > 1) {
      const windowSize = Math.max(maxRecords, this.keyConcurrency);
      await processBatchWithKeyConcurrency({
        batch,
        keyConcurrency: this.keyConcurrency,
        maxRecords,
        windowSize,
        eachMessage,
        hooks: this.hooks,
        logger: this.logger,
        isRunning: () => this.running && !this.shuttingDown,
        resolveOffset,
        pause,
        heartbeat,
        heartbeatIfDue: () => this.heartbeatIfDue(),
        isHeartbeatDue: () => this.#heartbeatDue,
        commitBetweenSlices: () => this.autoCommitOffsetsBetweenSlices(),
        autoCommitOnError: () => this.autoCommitOffsets(),
        registerActiveDrain: partitionState
          ? (waitUntilDrained) =>
              this.consumerGroup.partitionPipeline.registerActiveDrain(partitionState, waitUntilDrained)
          : undefined,
      });
      return;
    }

    let recordsInCurrentSlice = 0;
    let handledMessages = 0;
    let recordsUntilHeartbeatCheck = HEARTBEAT_CLOCK_CHECK_RECORDS;

    for (const message of batch.messages) {
      // Checked before every message: the handler, or anything else, may seek this partition.
      if (!this.running || this.shuttingDown || partitionState?.pendingSeek != null) {
        return;
      }

      try {
        if (this.hooks?.onConsume?.length) {
          await runHooks(this.hooks.onConsume, { topic, partition, message }, 'onConsume', this.logger);
        }
        const handled: unknown = eachMessage({ topic, partition, message, heartbeat, pause });
        // Skip the microtask hop for a handler that returns no promise; a synchronous throw
        // still lands in this catch.
        if (isPromiseLike(handled)) await handled;
      } catch (e) {
        if (!isKafkaError(e)) {
          this.logger.error(`Error when calling eachMessage`, {
            topic,
            partition,
            offset: message.offset,
            stack: (e as Error).stack,
            error: e,
          });
        }

        await this.autoCommitOffsets();
        throw e;
      }

      resolveOffset(message.offset);
      recordsInCurrentSlice += 1;
      handledMessages += 1;

      recordsUntilHeartbeatCheck -= 1;
      if (this.#heartbeatDue || recordsUntilHeartbeatCheck === 0) {
        recordsUntilHeartbeatCheck = HEARTBEAT_CLOCK_CHECK_RECORDS;
        const heartbeat = this.heartbeatIfDue();
        if (heartbeat) await heartbeat;
      }

      // Checked after every message: the handler may pause through `pause()` or `consumer.pause()`.
      if (partitionState?.isPaused === true) {
        return;
      }

      if (recordsInCurrentSlice >= maxRecords) {
        await this.autoCommitOffsetsBetweenSlices();
        recordsInCurrentSlice = 0;
      }
    }

    // Like `eachBatch`, move past trailing control or filtered records once every message was
    // handled, so the next fetch starts after the batch instead of refetching its tail.
    const lastOffset = batch.lastOffset();
    const lastMessage = batch.messages[batch.messages.length - 1];
    if (
      handledMessages === batch.messages.length &&
      lastMessage &&
      lastOffset > lastMessage.offset &&
      partitionState?.pendingSeek == null
    ) {
      resolveOffset(lastOffset);
    }
  }

  async processEachBatch(batch: Batch): Promise<void> {
    const { topic, partition, partitionState } = batch;
    const eachBatch = this.eachBatch;
    if (!eachBatch) return;

    const lastFilteredMessage = batch.messages[batch.messages.length - 1];

    const pause = (): (() => void) => {
      this.consumerGroup.pause([{ topic, partitions: [partition] }]);
      return () => this.consumerGroup.resume([{ topic, partitions: [partition] }]);
    };

    // `eachBatch` is unlimited by default (a batch handler is designed to receive a whole
    // batch); `maxRecords` only slices it when the caller sets it explicitly. Slicing is
    // client-side delivery only: the broker already returned every record in `batch`.
    const slices =
      this.maxRecords != null && batch.messages.length > this.maxRecords
        ? sliceBatchForMaxRecords(batch, this.maxRecords)
        : [batch];

    for (let i = 0; i < slices.length; i++) {
      const slice = slices[i]!;
      const isLastSlice = i === slices.length - 1;

      if (!this.running || this.shuttingDown || partitionState?.pendingSeek != null) {
        break;
      }

      try {
        if (this.hooks?.onConsume?.length) {
          await runHooks(this.hooks.onConsume, { topic, partition, batch: slice }, 'onConsume', this.logger);
        }
        await eachBatch({
          batch: slice,
          resolveOffset: (offset) => {
            /**
             * The transactional producer writes a control record as the last record of a
             * RecordBatch. That record is filtered before it reaches `eachBatch`. When
             * auto-resolve is disabled, user code can never resolve the control-record
             * offset, and the consumer would stall.
             *
             * Resolving the last filtered message offset therefore also resolves the batch's
             * last offset (the control record). See
             * https://github.com/apache/kafka/blob/trunk/clients/src/main/java/org/apache/kafka/clients/consumer/internals/Fetcher.java
             */
            const offsetToResolve =
              lastFilteredMessage && offset === lastFilteredMessage.offset ? batch.lastOffset() : offset;
            this.consumerGroup.resolveOffset({ topic, partition, offset: offsetToResolve });
          },
          heartbeat: () => this.heartbeat(),
          pause,
          commitOffsetsIfNecessary: async (offsets) => {
            return offsets ? this.consumerGroup.commitOffsets(offsets) : this.consumerGroup.commitOffsetsIfNecessary();
          },
          uncommittedOffsets: () => this.consumerGroup.uncommittedOffsets(),
          isRunning: () => this.running && !this.shuttingDown,
          isStale: () => partitionState?.pendingSeek != null,
        });
      } catch (e) {
        if (!isKafkaError(e)) {
          this.logger.error(`Error when calling eachBatch`, {
            topic,
            partition,
            offset: slice.firstOffset(),
            stack: (e as Error).stack,
            error: e,
          });
        }

        await this.autoCommitOffsets();
        throw e;
      }

      if (this.eachBatchAutoResolve) {
        // Interim slices resolve up to their own last message. The final slice resolves the
        // *original* batch's last offset, matching the unsliced behavior: that can be past the
        // last real message when a trailing control record was filtered out of `batch.messages`.
        this.consumerGroup.resolveOffset({
          topic,
          partition,
          offset: isLastSlice ? batch.lastOffset() : slice.lastOffset(),
        });
      }

      if (!isLastSlice) {
        // Moving to the next maxRecords slice of this already-fetched batch (no re-fetch, no
        // dropped records); `handleBatch` commits after the last one.
        await this.autoCommitOffsetsBetweenSlices();
      }
    }
  }

  async fetch(nodeId: string): Promise<Batch[]> {
    if (!this.running || this.shuttingDown) {
      this.logger.debug('consumer not running, exiting', {
        groupId: this.consumerGroup.groupId,
        memberId: this.consumerGroup.memberId,
      });
      return [];
    }

    const startFetch = Date.now();
    this.instrumentationEmitter.emit(FETCH_START, { nodeId });

    const batches = await this.consumerGroup.fetch(nodeId);

    this.instrumentationEmitter.emit(FETCH, {
      // Always 0: fetchers deliver batches asynchronously, so a count isn't available here.
      // Kept for compatibility with existing instrumentation listeners.
      numberOfBatches: 0,
      duration: Date.now() - startFetch,
      nodeId,
    });

    if (batches.length === 0) {
      await this.heartbeatIfDue();
    }

    return batches;
  }

  async handleBatch(batch: Batch): Promise<void> {
    if (!this.running || this.shuttingDown) {
      this.logger.debug('consumer not running, exiting', {
        groupId: this.consumerGroup.groupId,
        memberId: this.consumerGroup.memberId,
      });
      return;
    }

    const isEmptyDueToFiltering = batch.isEmptyDueToFiltering();
    if (!isEmptyDueToFiltering && batch.isEmpty()) {
      await this.heartbeatIfDue();
      return;
    }

    const startBatchProcess = Date.now();
    const batchSize = batch.messages.length;
    const payload = this.instrumentationEmitter.hasListeners(START_BATCH_PROCESS)
      ? createBatchProcessPayload(batch, batchSize)
      : undefined;

    if (isEmptyDueToFiltering) {
      if (payload) {
        this.instrumentationEmitter.emit(START_BATCH_PROCESS, payload);
      }
      this.consumerGroup.resolveOffset({
        topic: batch.topic,
        partition: batch.partition,
        offset: batch.lastOffset(),
      });
      await this.autoCommitOffsetsIfNecessary();
      this.#emitEndBatchProcess(batch, batchSize, payload, startBatchProcess);
      await this.heartbeatIfDue();
      return;
    }

    if (payload) {
      this.instrumentationEmitter.emit(START_BATCH_PROCESS, payload);
    }

    if (this.eachMessage) {
      await this.processEachMessage(batch);
    } else if (this.eachBatch) {
      await this.processEachBatch(batch);
    }

    this.#emitEndBatchProcess(batch, batchSize, payload, startBatchProcess);

    // With `keyConcurrency > 1`, when the partition is revoking or was unassigned during
    // processing, `changeAssignment` owns the revoked partition's commit and reconciliation
    // (or the partition was lost and must not be committed).
    if (
      this.keyConcurrency <= 1 ||
      (batch.partitionState?.isRevoking !== true && batch.partitionState?.isAssigned !== false)
    ) {
      // With neither autoCommitInterval nor autoCommitThreshold set, this is the batch's only commit.
      await this.autoCommitOffsetsIfNecessary();
      await this.heartbeatIfDue();
    }
  }

  #emitEndBatchProcess(
    batch: Batch,
    batchSize: number,
    payload: BatchProcessPayload | undefined,
    startBatchProcess: number,
  ): void {
    if (!this.instrumentationEmitter.hasListeners(END_BATCH_PROCESS)) return;
    // `offsetLag`, `firstOffset`, and `lastOffset` read `messagesWithinOffset`, so building the
    // END-only payload after the handler runs is unaffected by handler mutations to `batch.messages`.
    this.instrumentationEmitter.emit(END_BATCH_PROCESS, {
      ...(payload ?? createBatchProcessPayload(batch, batchSize)),
      duration: Date.now() - startBatchProcess,
    });
  }

  autoCommitOffsets(): Promise<void> | undefined {
    if (this.autoCommit) {
      return this.consumerGroup.commitOffsets();
    }
    return undefined;
  }

  autoCommitOffsetsIfNecessary(): Promise<void> | undefined {
    if (this.autoCommit) {
      return this.consumerGroup.commitOffsetsIfNecessary();
    }
    return undefined;
  }

  /**
   * Commit check between `maxRecords` slices of one fetched batch. Only a due
   * `autoCommitInterval` or `autoCommitThreshold` commits here; with neither set, the commit
   * waits for the end of the batch, so the default cadence is one OffsetCommit per batch.
   */
  autoCommitOffsetsBetweenSlices(): Promise<void> | undefined {
    if (!this.hasAutoCommitCadence) return undefined;
    return this.autoCommitOffsetsIfNecessary();
  }

  commitOffsets(offsets: Offsets): Promise<void> | undefined {
    if (!this.running || this.shuttingDown) {
      this.logger.debug('consumer not running, exiting', {
        groupId: this.consumerGroup.groupId,
        memberId: this.consumerGroup.memberId,
        offsets,
      });
      return undefined;
    }

    if (this.consumerGroup.commitLingerMs && this.consumerGroup.enqueueCommitOffsets) {
      if (offsets.topics.length === 0) {
        return (this.consumerGroup.flushPendingCommits?.() ?? Promise.resolve()).then(() =>
          this.#commitOffsetsWithRetry(offsets),
        );
      }
      return this.consumerGroup.enqueueCommitOffsets(offsets);
    }

    return this.#commitOffsetsWithRetry(offsets);
  }

  #commitOffsetsWithRetry(offsets: Offsets): Promise<void> {
    return this.retrier(async (bail, retryCount, retryTime) => {
      try {
        await this.consumerGroup.commitOffsets(offsets);
      } catch (e) {
        const error = e as Error;

        if (!this.running || this.shuttingDown) {
          this.logger.debug('consumer not running, exiting', {
            error: error.message,
            groupId: this.consumerGroup.groupId,
            memberId: this.consumerGroup.memberId,
            offsets,
          });
          return;
        }

        if (error.name === 'KafkaNotImplemented') {
          bail(error);
          return;
        }

        this.logger.debug('Error while committing offsets, trying again...', {
          groupId: this.consumerGroup.groupId,
          memberId: this.consumerGroup.memberId,
          error: error.message,
          stack: error.stack,
          retryCount,
          retryTime,
          offsets,
        });

        throw error;
      }
    });
  }
}
