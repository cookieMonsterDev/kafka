import { afterEach, describe, expect, it, vi } from 'vitest';
import type { Cluster } from '../cluster/index';
import { KafkaNotImplemented, KafkaNumberOfRetriesExceeded, KafkaProtocolError } from '../errors';
import { InstrumentationEventEmitter } from '../instrumentation/emitter';
import { createLogger, LOG_LEVELS } from '../loggers/index';
import { createErrorFromCode, ERROR_CODES } from '../protocol/error-codes';
import { ISOLATION_LEVEL } from '../protocol/enums/isolation-level';
import { TIMESTAMP_TYPES } from '../protocol/enums/timestamp-types';
import { sleep, waitFor } from '../utils/wait';
import { Batch } from './batch';
import { ConsumerGroup, type ConsumerGroupHandle } from './consumer-group';
import { END_BATCH_PROCESS, REBALANCING, START_BATCH_PROCESS } from './instrumentation-events';
import { PartitionPipeline, type PartitionState } from './partition-pipeline';
import { Runner } from './runner';
import type { ConsumerRunConfig, EachBatchHandler, EachMessagePayload, KafkaMessage, OnConsumeEvent } from './types';
import { withSend } from '../broker/test-send';

const silentLogger = createLogger({ level: LOG_LEVELS.NOTHING, logCreator: () => () => {} });
const REBALANCE_IN_PROGRESS = 27;
const UNKNOWN = -1;

const defaultBatchContext = {
  firstOffset: 0n,
  firstTimestamp: 0n,
  partitionLeaderEpoch: 0,
  inTransaction: false,
  isControlBatch: false,
  lastOffsetDelta: 0,
  producerId: -1n,
  producerEpoch: 0,
  firstSequence: 0,
  maxTimestamp: 0n,
  timestampType: TIMESTAMP_TYPES.CREATE_TIME,
  magicByte: 2,
};

function kafkaMessage(offset: bigint): KafkaMessage {
  return {
    magicByte: 2,
    attributes: 0,
    timestamp: 0n,
    offset,
    key: Buffer.from('1'),
    value: Buffer.from('2'),
    headers: {},
    isControlRecord: false,
    batchContext: defaultBatchContext,
    byteSize: 0,
  };
}

const STALE_MEMBER_EPOCH = 113;

function rebalancingError(): KafkaProtocolError {
  return new KafkaProtocolError(createErrorFromCode(REBALANCE_IN_PROGRESS));
}

describe('consumer/runner', () => {
  let runner: Runner | undefined;
  const topicName = 'topic-test';
  const partition = 0;

  /** A pipeline with the test partition assigned, reading its position from `readPosition`. */
  function assignedPipeline(readPosition: () => bigint = () => 0n): PartitionPipeline {
    const pipeline = new PartitionPipeline({ readPosition });
    pipeline.assign([{ topic: topicName, partitions: [partition] }]);
    return pipeline;
  }

  function partitionState(pipeline: PartitionPipeline): PartitionState {
    const state = pipeline.state(topicName, partition);
    if (!state) throw new Error('expected the test partition to be assigned');
    return state;
  }

  function fakeConsumerGroup(overrides: Partial<Record<string, unknown>> = {}): ConsumerGroupHandle {
    const resolveOffset = overrides.resolveOffset as ConsumerGroupHandle['resolveOffset'] | undefined;
    const resolve = resolveOffset ?? vi.fn();
    return withSend({
      groupId: 'group',
      memberId: 'member',
      getNodeIds: vi.fn(() => ['1', '2', '3']),
      connect: vi.fn(async () => undefined),
      joinAndSync: vi.fn(async () => undefined),
      leave: vi.fn(async () => undefined),
      fetch: vi.fn(async () => [new Batch(topicName, 0n, { partition, highWatermark: 5n, messages: [] })]),
      resolveOffset: resolve,
      resolvePartitionOffset: (topic: string, partition: number) => (offset: bigint) =>
        resolve({ topic, partition, offset }),
      commitOffsets: vi.fn(async () => undefined),
      commitOffsetsIfNecessary: vi.fn(async () => undefined),
      uncommittedOffsets: vi.fn(() => ({ topics: [] })),
      heartbeat: vi.fn(async () => undefined),
      nextHeartbeatAt: Infinity,
      assigned: vi.fn(() => []),
      isLeader: vi.fn(() => true),
      partitionPipeline: new PartitionPipeline({ readPosition: () => 0n }),
      pause: vi.fn(),
      resume: vi.fn(),
      recoverRejectedMember: vi.fn(async () => undefined),
      position: vi.fn(() => null),
      ...overrides,
    }) as unknown as ConsumerGroupHandle;
  }

  afterEach(async () => {
    if (runner) await runner.stop();
  });

  it('recovers from rebalance during start and still schedules the fetch manager', async () => {
    const consumerGroup = fakeConsumerGroup();
    const onCrash = vi.fn();
    runner = new Runner({
      consumerGroup,
      onCrash,
      instrumentationEmitter: new InstrumentationEventEmitter(),
      logger: silentLogger,
      eachBatch: vi.fn(async () => undefined),
      concurrency: 1,
    });
    runner.scheduleFetchManager = vi.fn();
    await runner.start();
    expect(runner.scheduleFetchManager).toHaveBeenCalled();
    expect(onCrash).not.toHaveBeenCalled();
  });

  it('still emits REBALANCING and rejoins (not lost) when a fetch reports the group is rebalancing', async () => {
    const error = rebalancingError();
    const consumerGroup = fakeConsumerGroup(
      withSend({
        fetch: vi.fn().mockRejectedValueOnce(error).mockResolvedValue([]),
      }),
    );
    const instrumentationEmitter = new InstrumentationEventEmitter();
    const rebalancingEvents: unknown[] = [];
    instrumentationEmitter.addListener(REBALANCING, (event) => rebalancingEvents.push(event));
    runner = new Runner({
      consumerGroup,
      onCrash: vi.fn(),
      instrumentationEmitter,
      logger: silentLogger,
      eachBatch: vi.fn(async () => undefined),
      concurrency: 1,
      retry: { retries: 0 },
    });

    await runner.start();
    await waitFor(() => vi.mocked(consumerGroup.joinAndSync).mock.calls.length > 1 || false);

    expect(rebalancingEvents).toHaveLength(1);
    // REBALANCE_IN_PROGRESS is a normal mid-membership signal to rejoin, not a fenced/kicked
    // member - the current assignment must not be reported lost for it.
    expect(consumerGroup.recoverRejectedMember).not.toHaveBeenCalled();
  });

  it('asks the group to recover the rejected member before rejoining after UNKNOWN_MEMBER_ID', async () => {
    const error = createErrorFromCode(ERROR_CODES.find((entry) => entry.type === 'UNKNOWN_MEMBER_ID')!.code);
    const consumerGroup = fakeConsumerGroup(
      withSend({
        fetch: vi.fn().mockRejectedValueOnce(error).mockResolvedValue([]),
      }),
    );
    runner = new Runner({
      consumerGroup,
      onCrash: vi.fn(),
      instrumentationEmitter: new InstrumentationEventEmitter(),
      logger: silentLogger,
      eachBatch: vi.fn(async () => undefined),
      concurrency: 1,
      retry: { retries: 0 },
    });

    await runner.start();
    await waitFor(() => vi.mocked(consumerGroup.joinAndSync).mock.calls.length > 1 || false);

    expect(consumerGroup.recoverRejectedMember).toHaveBeenCalledExactlyOnceWith(error);
    expect(vi.mocked(consumerGroup.recoverRejectedMember).mock.invocationCallOrder[0]).toBeLessThan(
      vi.mocked(consumerGroup.joinAndSync).mock.invocationCallOrder[1]!,
    );
  });

  it('rejoins with the consumer protocol and installs the new assignment after a fence found mid-fetch', async () => {
    const topicId = Buffer.from('0123456789abcdef');
    const heartbeatResponse = (memberEpoch: number, partitions?: number[]) => ({
      memberId: 'member',
      memberEpoch,
      heartbeatIntervalMs: 60_000,
      assignment: partitions ? { topicPartitions: [{ topicId, partitions }] } : null,
    });
    const consumerGroupHeartbeat = vi
      .fn()
      .mockResolvedValueOnce(heartbeatResponse(1, [0, 1]))
      .mockResolvedValueOnce(heartbeatResponse(1))
      // The rejoin is not accepted on the first heartbeat, so the join has to keep heartbeating.
      .mockResolvedValueOnce(heartbeatResponse(0))
      .mockResolvedValueOnce(heartbeatResponse(3, [1]))
      .mockResolvedValue(heartbeatResponse(3));
    const consumerGroup = new ConsumerGroup({
      logger: silentLogger,
      topics: [topicName],
      topicConfigurations: {},
      cluster: withSend({
        connect: vi.fn(async () => undefined),
        refreshMetadataIfNecessary: vi.fn(async () => undefined),
        refreshMetadata: vi.fn(async () => undefined),
        getNodeIds: vi.fn(() => ['1']),
        findGroupCoordinator: vi.fn(async () => withSend({ consumerGroupHeartbeat })),
        findTopicPartitionMetadata: vi.fn(() => [{ partitionId: 0 }, { partitionId: 1 }]),
        committedOffset: vi.fn(() => undefined),
        markOffsetAsCommitted: vi.fn(),
        forgetCommittedOffset: vi.fn(),
      }) as unknown as Cluster,
      groupId: 'group',
      assigners: [],
      sessionTimeout: 30_000,
      rebalanceTimeout: 60_000,
      heartbeatInterval: 60_000,
      maxBytesPerPartition: 1024,
      minBytes: 1,
      maxBytes: 1024,
      maxWaitTimeInMs: 100,
      instrumentationEmitter: new InstrumentationEventEmitter(),
      isolationLevel: ISOLATION_LEVEL.READ_COMMITTED,
      rackId: '',
      metadataMaxAge: 300_000,
      autoCommit: false,
      autoCommitInterval: null,
      autoCommitThreshold: null,
      groupProtocol: 'consumer',
      retry: { retries: 0 },
    });
    const fenced = createErrorFromCode(ERROR_CODES.find((entry) => entry.type === 'FENCED_MEMBER_EPOCH')!.code);
    vi.spyOn(consumerGroup, 'fetch')
      .mockRejectedValueOnce(fenced)
      .mockImplementation(async () => {
        await sleep(10);
        return [];
      });
    runner = new Runner({
      consumerGroup,
      onCrash: vi.fn(),
      instrumentationEmitter: new InstrumentationEventEmitter(),
      logger: silentLogger,
      eachBatch: vi.fn(async () => undefined),
      concurrency: 1,
      retry: { retries: 0 },
    });

    const joinAndSync = vi.spyOn(consumerGroup, 'joinAndSync');

    await runner.start();
    await waitFor(() => joinAndSync.mock.results.length > 1);
    await joinAndSync.mock.results[1]?.value;

    expect(consumerGroupHeartbeat.mock.calls[2]?.[0]).toMatchObject({ memberId: 'member', memberEpoch: 0 });
    expect(consumerGroup.assigned()).toEqual([{ topic: topicName, partitions: [1] }]);
    expect(consumerGroup.generationId).toBe(3);
  });

  it('commits offsets during handleBatch', async () => {
    const consumerGroup = fakeConsumerGroup();
    const eachBatch = vi.fn(async () => undefined);
    const onCrash = vi.fn();
    runner = new Runner({
      consumerGroup,
      onCrash,
      instrumentationEmitter: new InstrumentationEventEmitter(),
      logger: silentLogger,
      eachBatch,
      concurrency: 1,
    });
    runner.scheduleFetchManager = vi.fn();
    await runner.start();

    const batch = new Batch(topicName, 0n, {
      partition,
      highWatermark: 5n,
      messages: [kafkaMessage(4n)],
    });
    await runner.handleBatch(batch);
    expect(eachBatch).toHaveBeenCalled();
    expect(consumerGroup.commitOffsetsIfNecessary).toHaveBeenCalled();
    expect(consumerGroup.commitOffsets).not.toHaveBeenCalled();
    expect(onCrash).not.toHaveBeenCalled();
  });

  it('drops a prefetched batch whose fetch offset the partition has already moved past', async () => {
    let position = 0n;
    let releasePrefetch: (() => void) | undefined;
    const prefetched = new Promise<void>((resolve) => {
      releasePrefetch = resolve;
    });
    const pipeline = assignedPipeline(() => position);
    const batchFromZero = (): Batch => {
      const batch = new Batch(
        topicName,
        0n,
        { partition, highWatermark: 3n, messages: [kafkaMessage(0n), kafkaMessage(1n)] },
        partitionState(pipeline),
      );
      pipeline.track(batch);
      return batch;
    };
    const consumerGroup = fakeConsumerGroup(
      withSend({
        partitionPipeline: pipeline,
        getNodeIds: vi.fn(() => ['1']),
        // The second fetch is issued while the first batch is in flight, so it still reads from 0
        // and only returns once that batch has been processed.
        fetch: vi
          .fn()
          .mockResolvedValueOnce([batchFromZero()])
          .mockImplementationOnce(async () => {
            await prefetched;
            return [batchFromZero()];
          })
          .mockResolvedValue([]),
        resolveOffset: vi.fn(({ offset }: { offset: bigint }) => {
          position = offset + 1n;
          if (position === 2n) setTimeout(() => releasePrefetch?.(), 10);
        }),
      }),
    );
    const seenOffsets: bigint[] = [];
    runner = new Runner({
      consumerGroup,
      onCrash: vi.fn(),
      instrumentationEmitter: new InstrumentationEventEmitter(),
      logger: silentLogger,
      eachMessage: async ({ message }) => {
        seenOffsets.push(message.offset);
      },
      concurrency: 1,
    });

    await runner.start();
    await waitFor(() => vi.mocked(consumerGroup.fetch).mock.calls.length > 3);

    expect(seenOffsets).toEqual([0n, 1n]);
  });

  it('keeps a seek pending for a partition still being processed so the worker stops at it', async () => {
    const pipeline = assignedPipeline();
    const consumerGroup = fakeConsumerGroup(
      withSend({
        partitionPipeline: pipeline,
        getNodeIds: vi.fn(() => ['1']),
        // Mirrors ConsumerGroup.fetch: applying every pending seek it is allowed to.
        fetch: vi
          .fn()
          .mockResolvedValueOnce([
            new Batch(
              topicName,
              0n,
              { partition, highWatermark: 3n, messages: [kafkaMessage(0n), kafkaMessage(1n), kafkaMessage(2n)] },
              partitionState(pipeline),
            ),
          ])
          .mockImplementation(async (): Promise<Batch[]> => {
            await pipeline.applyPendingSeeks([{ topic: topicName, partitions: [partition] }], async () => undefined);
            await new Promise((resolve) => setTimeout(resolve, 1));
            return [];
          }),
      }),
    );
    const seenOffsets: bigint[] = [];
    runner = new Runner({
      consumerGroup,
      onCrash: vi.fn(),
      instrumentationEmitter: new InstrumentationEventEmitter(),
      logger: silentLogger,
      eachMessage: async ({ message }) => {
        seenOffsets.push(message.offset);
        if (message.offset === 0n) {
          pipeline.seek({ topic: topicName, partition, offset: 0n });
          const fetchCalls = vi.mocked(consumerGroup.fetch).mock.calls.length;
          await waitFor(() => vi.mocked(consumerGroup.fetch).mock.calls.length > fetchCalls + 1);
        }
      },
      concurrency: 1,
    });

    await runner.start();
    // handleBatch ends with an auto-commit check once the batch has been fully processed.
    await waitFor(() => vi.mocked(consumerGroup.commitOffsetsIfNecessary).mock.calls.length > 0);

    expect(seenOffsets).toEqual([0n]);
  });

  it('allows providing offsets to commitOffsetsIfNecessary from eachBatch', async () => {
    const consumerGroup = fakeConsumerGroup();
    const eachBatch = vi.fn<EachBatchHandler>(async () => undefined);
    runner = new Runner({
      consumerGroup,
      onCrash: vi.fn(),
      instrumentationEmitter: new InstrumentationEventEmitter(),
      logger: silentLogger,
      eachBatch,
      concurrency: 1,
    });
    runner.scheduleFetchManager = vi.fn();
    await runner.start();

    const batch = new Batch(topicName, 0n, { partition, highWatermark: 5n, messages: [kafkaMessage(4n)] });
    await runner.handleBatch(batch);

    const payload = eachBatch.mock.calls[0]?.[0];
    expect(payload).toBeDefined();
    const { commitOffsetsIfNecessary } = payload!;
    vi.mocked(consumerGroup.commitOffsetsIfNecessary).mockClear();
    vi.mocked(consumerGroup.commitOffsets).mockClear();

    await commitOffsetsIfNecessary();
    expect(consumerGroup.commitOffsetsIfNecessary).toHaveBeenCalledTimes(1);
    expect(consumerGroup.commitOffsets).toHaveBeenCalledTimes(0);

    vi.mocked(consumerGroup.commitOffsetsIfNecessary).mockClear();
    vi.mocked(consumerGroup.commitOffsets).mockClear();

    const offsets = { topics: [{ topic: topicName, partitions: [{ offset: 1n, partition: 0 }] }] };
    await commitOffsetsIfNecessary(offsets);
    expect(consumerGroup.commitOffsetsIfNecessary).toHaveBeenCalledTimes(0);
    expect(consumerGroup.commitOffsets).toHaveBeenCalledTimes(1);
    expect(consumerGroup.commitOffsets).toHaveBeenCalledWith(offsets);
  });

  it('does not call resolveOffset with the last offset when eachBatchAutoResolve is false', async () => {
    const consumerGroup = fakeConsumerGroup();
    runner = new Runner({
      consumerGroup,
      onCrash: vi.fn(),
      instrumentationEmitter: new InstrumentationEventEmitter(),
      logger: silentLogger,
      eachBatch: vi.fn(async () => undefined),
      eachBatchAutoResolve: false,
      concurrency: 1,
    });
    runner.scheduleFetchManager = vi.fn();
    await runner.start();

    const batch = new Batch(topicName, 0n, { partition, highWatermark: 5n, messages: [kafkaMessage(4n)] });
    await runner.handleBatch(batch);
    expect(consumerGroup.resolveOffset).not.toHaveBeenCalled();
  });

  it('does not commit offsets when autoCommit is false', async () => {
    const consumerGroup = fakeConsumerGroup();
    const eachBatch: EachBatchHandler = async ({ uncommittedOffsets }) => {
      uncommittedOffsets();
    };
    runner = new Runner({
      consumerGroup,
      onCrash: vi.fn(),
      instrumentationEmitter: new InstrumentationEventEmitter(),
      logger: silentLogger,
      eachBatch,
      autoCommit: false,
      concurrency: 1,
    });
    runner.scheduleFetchManager = vi.fn();
    await runner.start();

    const batch = new Batch(topicName, 0n, { partition, highWatermark: 5n, messages: [kafkaMessage(4n)] });
    await runner.handleBatch(batch);

    expect(consumerGroup.commitOffsets).not.toHaveBeenCalled();
    expect(consumerGroup.commitOffsetsIfNecessary).not.toHaveBeenCalled();
    expect(consumerGroup.uncommittedOffsets).toHaveBeenCalled();
  });

  it('calls onCrash for unknown join errors', async () => {
    const unknownError = new KafkaProtocolError(createErrorFromCode(UNKNOWN));
    const onCrash = vi.fn();
    const consumerGroup = fakeConsumerGroup({
      joinAndSync: vi.fn(async () => {
        throw unknownError;
      }),
    });
    runner = new Runner({
      consumerGroup,
      onCrash,
      instrumentationEmitter: new InstrumentationEventEmitter(),
      logger: silentLogger,
      eachBatch: vi.fn(async () => undefined),
      concurrency: 1,
    });
    runner.scheduleFetchManager = vi.fn();
    await runner.start();
    expect(runner.scheduleFetchManager).not.toHaveBeenCalled();
    expect(onCrash).toHaveBeenCalledWith(unknownError);
  });

  it('crashes on KafkaNotImplemented errors from fetch', async () => {
    const notImplementedError = new KafkaNotImplemented('not implemented');
    const onCrash = vi.fn();
    const consumerGroup = fakeConsumerGroup(
      withSend({
        fetch: vi.fn(async () => {
          throw notImplementedError;
        }),
      }),
    );
    runner = new Runner({
      consumerGroup,
      onCrash,
      instrumentationEmitter: new InstrumentationEventEmitter(),
      logger: silentLogger,
      eachBatch: vi.fn(async () => undefined),
      concurrency: 1,
    });
    await runner.start();
    await waitFor(() => onCrash.mock.calls.length > 0);
    expect(onCrash).toHaveBeenCalledWith(notImplementedError);
  });

  it('commits offsets while running', async () => {
    const consumerGroup = fakeConsumerGroup();
    runner = new Runner({
      consumerGroup,
      onCrash: vi.fn(),
      instrumentationEmitter: new InstrumentationEventEmitter(),
      logger: silentLogger,
      eachBatch: vi.fn(async () => undefined),
      concurrency: 1,
    });
    await runner.start();
    const offsets = { topics: [{ topic: topicName, partitions: [{ offset: 1n, partition }] }] };
    await runner.commitOffsets(offsets);
    expect(consumerGroup.commitOffsets).toHaveBeenCalledWith(offsets);
  });

  it('retries a commit the coordinator rejected with STALE_MEMBER_EPOCH', async () => {
    const consumerGroup = fakeConsumerGroup({
      commitOffsets: vi
        .fn()
        .mockRejectedValueOnce(createErrorFromCode(STALE_MEMBER_EPOCH))
        .mockResolvedValue(undefined),
    });
    runner = new Runner({
      consumerGroup,
      onCrash: vi.fn(),
      instrumentationEmitter: new InstrumentationEventEmitter(),
      logger: silentLogger,
      eachBatch: vi.fn(async () => undefined),
      concurrency: 1,
      retry: { retries: 1, initialRetryTime: 1 },
    });
    runner.scheduleFetchManager = vi.fn();
    await runner.start();
    const offsets = { topics: [{ topic: topicName, partitions: [{ offset: 1n, partition }] }] };

    await expect(runner.commitOffsets(offsets)).resolves.toBeUndefined();
    expect(consumerGroup.commitOffsets).toHaveBeenCalledTimes(2);
  });

  it('throws when commitOffsets hits a rebalance error', async () => {
    const error = rebalancingError();
    const consumerGroup = fakeConsumerGroup({
      commitOffsets: vi.fn(async () => {
        throw error;
      }),
    });
    runner = new Runner({
      consumerGroup,
      onCrash: vi.fn(),
      instrumentationEmitter: new InstrumentationEventEmitter(),
      logger: silentLogger,
      eachBatch: vi.fn(async () => undefined),
      concurrency: 1,
      retry: { retries: 0 },
    });
    runner.scheduleFetchManager = vi.fn();
    await runner.start();
    const offsets = { topics: [{ topic: topicName, partitions: [{ offset: 1n, partition }] }] };
    await expect(runner.commitOffsets(offsets)).rejects.toThrow(error.message);
  });

  it('catches exceptions in parallel eachBatch processing', async () => {
    const onCrash = vi.fn();
    const consumerGroup = fakeConsumerGroup();
    const batch = new Batch(topicName, 0n, { partition, highWatermark: 5n, messages: [kafkaMessage(4n)] });
    vi.mocked(consumerGroup.fetch)
      .mockImplementationOnce(async () => new Promise((resolve) => setTimeout(() => resolve([]), 100)))
      .mockImplementationOnce(async () => [batch]);

    runner = new Runner({
      consumerGroup,
      onCrash,
      instrumentationEmitter: new InstrumentationEventEmitter(),
      logger: silentLogger,
      eachBatchAutoResolve: false,
      eachBatch: async () => {
        throw new Error('Error while processing batches in parallel');
      },
      concurrency: 10,
      retry: { retries: 0 },
    });
    await runner.start();
    await waitFor(() => onCrash.mock.calls.length > 0);
    expect(onCrash).toHaveBeenCalledWith(expect.any(KafkaNumberOfRetriesExceeded));
  });

  it('stops while joinAndSync is still in progress', async () => {
    let releaseJoin: () => void = () => {};
    const joinGate = new Promise<void>((resolve) => {
      releaseJoin = resolve;
    });
    const consumerGroup = fakeConsumerGroup({
      joinAndSync: vi.fn(async () => joinGate),
    });
    const onCrash = vi.fn();
    runner = new Runner({
      consumerGroup,
      onCrash,
      instrumentationEmitter: new InstrumentationEventEmitter(),
      logger: silentLogger,
      eachBatch: vi.fn(async () => undefined),
      concurrency: 1,
    });
    runner.scheduleFetchManager = vi.fn();

    const startPromise = runner.start();
    await runner.stop();
    expect(runner.shuttingDown).toBe(true);
    expect(runner.running).toBe(false);

    releaseJoin();
    await startPromise;

    expect(runner.scheduleFetchManager).not.toHaveBeenCalled();
    expect(consumerGroup.leave).toHaveBeenCalled();
    expect(onCrash).not.toHaveBeenCalled();
  });

  it('does not deadlock when stop is called from eachBatch', async () => {
    const consumerGroup = fakeConsumerGroup();
    const onCrash = vi.fn();
    runner = new Runner({
      consumerGroup,
      onCrash,
      instrumentationEmitter: new InstrumentationEventEmitter(),
      logger: silentLogger,
      eachBatch: async () => {
        void runner!.stop();
      },
      concurrency: 1,
    });
    runner.scheduleFetchManager = vi.fn();
    await runner.start();

    const batch = new Batch(topicName, 0n, { partition, highWatermark: 5n, messages: [kafkaMessage(4n)] });
    await expect(runner.handleBatch(batch)).resolves.toBeUndefined();
    await runner.stop();
    expect(runner.running).toBe(false);
    expect(consumerGroup.leave).toHaveBeenCalled();
  });

  it('does not heartbeat or OffsetCommit after every eachMessage record', async () => {
    const consumerGroup = fakeConsumerGroup();
    const offsets: bigint[] = [];
    runner = new Runner({
      consumerGroup,
      onCrash: vi.fn(),
      instrumentationEmitter: new InstrumentationEventEmitter(),
      logger: silentLogger,
      eachMessage: async ({ message }) => {
        offsets.push(message.offset);
      },
      concurrency: 1,
    });
    runner.scheduleFetchManager = vi.fn();
    await runner.start();

    const batch = new Batch(topicName, 0n, {
      partition,
      highWatermark: 5n,
      messages: [kafkaMessage(1n), kafkaMessage(2n), kafkaMessage(3n)],
    });
    await runner.handleBatch(batch);

    expect(offsets).toEqual([1n, 2n, 3n]);
    expect(consumerGroup.heartbeat).not.toHaveBeenCalled();
    expect(consumerGroup.commitOffsetsIfNecessary).toHaveBeenCalledTimes(1);
    expect(consumerGroup.commitOffsets).not.toHaveBeenCalled();
  });

  it('heartbeats from the runner only when the interval has elapsed', async () => {
    vi.useFakeTimers();
    try {
      let dueAt = Date.now() + 100;
      const order: string[] = [];
      let finishFirstHandler = (): void => {};
      const firstHandler = new Promise<void>((resolve) => {
        finishFirstHandler = resolve;
      });
      const consumerGroup = fakeConsumerGroup({
        heartbeat: vi.fn(async () => {
          order.push('heartbeat');
          dueAt = Infinity;
        }),
      });
      Object.defineProperty(consumerGroup, 'nextHeartbeatAt', { get: () => dueAt });
      runner = new Runner({
        consumerGroup,
        onCrash: vi.fn(),
        instrumentationEmitter: new InstrumentationEventEmitter(),
        logger: silentLogger,
        eachMessage: async ({ message }) => {
          order.push(`message ${message.offset}`);
          if (message.offset === 1n) await firstHandler;
        },
        concurrency: 1,
      });
      runner.scheduleFetchManager = vi.fn();
      await runner.start();

      const handling = runner.handleBatch(
        new Batch(topicName, 0n, {
          partition,
          highWatermark: 5n,
          messages: [kafkaMessage(1n), kafkaMessage(2n)],
        }),
      );
      await vi.advanceTimersByTimeAsync(100);
      expect(order).toEqual(['message 1']);
      finishFirstHandler();
      await handling;
      expect(order).toEqual(['message 1', 'heartbeat', 'message 2']);
    } finally {
      vi.useRealTimers();
    }
  });

  it('honors autoCommitInterval after eachBatch instead of committing every batch', async () => {
    const consumerGroup = fakeConsumerGroup();
    runner = new Runner({
      consumerGroup,
      onCrash: vi.fn(),
      instrumentationEmitter: new InstrumentationEventEmitter(),
      logger: silentLogger,
      eachBatch: vi.fn(async () => undefined),
      concurrency: 1,
    });
    runner.scheduleFetchManager = vi.fn();
    await runner.start();

    const batch = new Batch(topicName, 0n, { partition, highWatermark: 5n, messages: [kafkaMessage(4n)] });
    await runner.handleBatch(batch);
    await runner.handleBatch(batch);

    expect(consumerGroup.commitOffsetsIfNecessary).toHaveBeenCalledTimes(2);
    expect(consumerGroup.commitOffsets).not.toHaveBeenCalled();
  });

  it('commits offsets on stop so disconnect does not drop the last batch', async () => {
    const consumerGroup = fakeConsumerGroup();
    runner = new Runner({
      consumerGroup,
      onCrash: vi.fn(),
      instrumentationEmitter: new InstrumentationEventEmitter(),
      logger: silentLogger,
      eachMessage: async () => undefined,
      concurrency: 1,
    });
    runner.scheduleFetchManager = vi.fn();
    await runner.start();
    vi.mocked(consumerGroup.commitOffsets).mockClear();
    await runner.stop();
    expect(consumerGroup.commitOffsets).toHaveBeenCalledTimes(1);
    runner = undefined;
  });

  describe('hooks', () => {
    it('fires onConsume in registration order before eachMessage, once per message', async () => {
      const consumerGroup = fakeConsumerGroup();
      const order: string[] = [];
      const first = vi.fn((_event: OnConsumeEvent) => {
        order.push('onConsume-1');
      });
      const second = vi.fn((_event: OnConsumeEvent) => {
        order.push('onConsume-2');
      });
      const eachMessage = vi.fn(async () => {
        order.push('eachMessage');
      });
      runner = new Runner({
        consumerGroup,
        onCrash: vi.fn(),
        instrumentationEmitter: new InstrumentationEventEmitter(),
        logger: silentLogger,
        eachMessage,
        concurrency: 1,
        hooks: { onConsume: [first, second] },
      });
      runner.scheduleFetchManager = vi.fn();
      await runner.start();

      const batch = new Batch(topicName, 0n, {
        partition,
        highWatermark: 5n,
        messages: [kafkaMessage(1n), kafkaMessage(2n)],
      });
      await runner.handleBatch(batch);

      expect(order).toEqual(['onConsume-1', 'onConsume-2', 'eachMessage', 'onConsume-1', 'onConsume-2', 'eachMessage']);
      expect(first).toHaveBeenCalledWith(
        expect.objectContaining({ topic: topicName, partition, message: expect.any(Object) }),
      );
      const event = first.mock.calls[0]?.[0];
      expect(event?.batch).toBeUndefined();
    });

    it('fires onConsume once per batch, before eachBatch', async () => {
      const consumerGroup = fakeConsumerGroup();
      const order: string[] = [];
      const onConsume = vi.fn((_event: OnConsumeEvent) => {
        order.push('onConsume');
      });
      const eachBatch = vi.fn(async () => {
        order.push('eachBatch');
      });
      runner = new Runner({
        consumerGroup,
        onCrash: vi.fn(),
        instrumentationEmitter: new InstrumentationEventEmitter(),
        logger: silentLogger,
        eachBatch,
        concurrency: 1,
        hooks: { onConsume: [onConsume] },
      });
      runner.scheduleFetchManager = vi.fn();
      await runner.start();

      const batch = new Batch(topicName, 0n, {
        partition,
        highWatermark: 5n,
        messages: [kafkaMessage(1n), kafkaMessage(2n)],
      });
      await runner.handleBatch(batch);

      expect(order).toEqual(['onConsume', 'eachBatch']);
      expect(onConsume).toHaveBeenCalledTimes(1);
      const event = onConsume.mock.calls[0]?.[0];
      expect(event?.message).toBeUndefined();
      expect(event?.batch).toBe(batch);
    });

    it('does not fail eachMessage processing when an onConsume hook throws', async () => {
      const consumerGroup = fakeConsumerGroup();
      const throwingHook = vi.fn(() => {
        throw new Error('onConsume boom');
      });
      const eachMessage = vi.fn(async () => undefined);
      runner = new Runner({
        consumerGroup,
        onCrash: vi.fn(),
        instrumentationEmitter: new InstrumentationEventEmitter(),
        logger: silentLogger,
        eachMessage,
        concurrency: 1,
        hooks: { onConsume: [throwingHook] },
      });
      runner.scheduleFetchManager = vi.fn();
      await runner.start();

      const batch = new Batch(topicName, 0n, { partition, highWatermark: 5n, messages: [kafkaMessage(4n)] });
      await expect(runner.handleBatch(batch)).resolves.toBeUndefined();

      expect(throwingHook).toHaveBeenCalledTimes(1);
      expect(eachMessage).toHaveBeenCalledTimes(1);
      expect(consumerGroup.resolveOffset).toHaveBeenCalledWith({ topic: topicName, partition, offset: 4n });
    });
  });

  it('does not commit on stop when autoCommit is false', async () => {
    const consumerGroup = fakeConsumerGroup();
    runner = new Runner({
      consumerGroup,
      onCrash: vi.fn(),
      instrumentationEmitter: new InstrumentationEventEmitter(),
      logger: silentLogger,
      eachMessage: async () => undefined,
      autoCommit: false,
      concurrency: 1,
    });
    runner.scheduleFetchManager = vi.fn();
    await runner.start();
    await runner.stop();
    expect(consumerGroup.commitOffsets).not.toHaveBeenCalled();
    expect(consumerGroup.commitOffsetsIfNecessary).not.toHaveBeenCalled();
    runner = undefined;
  });

  describe('eachMessage loop', () => {
    const threeMessages = (state: PartitionState | null = null): Batch =>
      new Batch(
        topicName,
        0n,
        { partition, highWatermark: 5n, messages: [kafkaMessage(1n), kafkaMessage(2n), kafkaMessage(3n)] },
        state,
      );

    async function startRunner(
      consumerGroup: ConsumerGroupHandle,
      eachMessage: NonNullable<ConsumerRunConfig['eachMessage']>,
    ): Promise<Runner> {
      const started = new Runner({
        consumerGroup,
        onCrash: vi.fn(),
        instrumentationEmitter: new InstrumentationEventEmitter(),
        logger: silentLogger,
        eachMessage,
        concurrency: 1,
      });
      started.scheduleFetchManager = vi.fn();
      await started.start();
      return started;
    }

    function resolvedOffsets(consumerGroup: ConsumerGroupHandle): bigint[] {
      return vi.mocked(consumerGroup.resolveOffset).mock.calls.map(([{ offset }]) => offset);
    }

    it('stops after the message whose handler pauses the partition', async () => {
      const pipeline = assignedPipeline();
      const consumerGroup = fakeConsumerGroup({
        partitionPipeline: pipeline,
        pause: vi.fn((topicPartitions: { topic: string; partitions?: number[] }[]) => pipeline.pause(topicPartitions)),
      });
      const seen: bigint[] = [];
      runner = await startRunner(consumerGroup, async ({ message, pause }) => {
        seen.push(message.offset);
        if (message.offset === 2n) pause();
      });

      await runner.handleBatch(threeMessages(partitionState(pipeline)));

      expect(seen).toEqual([1n, 2n]);
      expect(resolvedOffsets(consumerGroup)).toEqual([1n, 2n]);
      expect(consumerGroup.pause).toHaveBeenCalledWith([{ topic: topicName, partitions: [partition] }]);
    });

    it('stops before the next message once the handler seeks the partition', async () => {
      const pipeline = assignedPipeline();
      const consumerGroup = fakeConsumerGroup({ partitionPipeline: pipeline });
      const seen: bigint[] = [];
      runner = await startRunner(consumerGroup, async ({ message }) => {
        seen.push(message.offset);
        pipeline.seek({ topic: topicName, partition, offset: 0n });
      });

      await runner.handleBatch(threeMessages(partitionState(pipeline)));

      expect(seen).toEqual([1n]);
      expect(resolvedOffsets(consumerGroup)).toEqual([1n]);
    });

    it('hands every message the same heartbeat callback, which heartbeats the group', async () => {
      const consumerGroup = fakeConsumerGroup();
      const heartbeats: EachMessagePayload['heartbeat'][] = [];
      runner = await startRunner(consumerGroup, async ({ heartbeat }) => {
        heartbeats.push(heartbeat);
      });

      await runner.handleBatch(threeMessages());
      expect(new Set(heartbeats).size).toBe(1);
      expect(consumerGroup.heartbeat).not.toHaveBeenCalled();

      await heartbeats[0]!();
      expect(consumerGroup.heartbeat).toHaveBeenCalledTimes(1);
    });

    it('resolves an async handler message only after its promise settles', async () => {
      const order: string[] = [];
      const consumerGroup = fakeConsumerGroup({
        resolveOffset: vi.fn(({ offset }: { offset: bigint }) => order.push(`resolve ${offset}`)),
      });
      runner = await startRunner(consumerGroup, async ({ message }) => {
        order.push(`start ${message.offset}`);
        await new Promise((resolve) => setTimeout(resolve, 1));
        order.push(`end ${message.offset}`);
      });

      await runner.handleBatch(threeMessages());

      expect(order).toEqual([
        'start 1',
        'end 1',
        'resolve 1',
        'start 2',
        'end 2',
        'resolve 2',
        'start 3',
        'end 3',
        'resolve 3',
      ]);
    });

    it('accepts a handler that returns no promise, and handles its synchronous throw', async () => {
      const consumerGroup = fakeConsumerGroup();
      const failure = new Error('sync handler failure');
      const seen: bigint[] = [];
      const syncHandler = ({ message }: EachMessagePayload): void => {
        seen.push(message.offset);
        if (message.offset === 2n) throw failure;
      };
      runner = await startRunner(consumerGroup, syncHandler);

      await expect(runner.handleBatch(threeMessages())).rejects.toBe(failure);

      expect(seen).toEqual([1n, 2n]);
      expect(resolvedOffsets(consumerGroup)).toEqual([1n]);
      // The error path commits what was processed before rethrowing.
      expect(consumerGroup.commitOffsets).toHaveBeenCalledTimes(1);
    });

    it('stops after the message whose synchronous handler pauses the partition', async () => {
      const pipeline = assignedPipeline();
      const consumerGroup = fakeConsumerGroup({
        partitionPipeline: pipeline,
        pause: vi.fn((topicPartitions: { topic: string; partitions?: number[] }[]) => pipeline.pause(topicPartitions)),
      });
      const seen: bigint[] = [];
      runner = await startRunner(consumerGroup, ({ message, pause }) => {
        seen.push(message.offset);
        if (message.offset === 2n) pause();
      });

      await runner.handleBatch(threeMessages(partitionState(pipeline)));

      expect(seen).toEqual([1n, 2n]);
      expect(resolvedOffsets(consumerGroup)).toEqual([1n, 2n]);
      expect(consumerGroup.pause).toHaveBeenCalledWith([{ topic: topicName, partitions: [partition] }]);
    });

    it('stops before the next message once a synchronous handler seeks the partition', async () => {
      const pipeline = assignedPipeline();
      const consumerGroup = fakeConsumerGroup({ partitionPipeline: pipeline });
      const seen: bigint[] = [];
      runner = await startRunner(consumerGroup, ({ message }) => {
        seen.push(message.offset);
        pipeline.seek({ topic: topicName, partition, offset: 0n });
      });

      await runner.handleBatch(threeMessages(partitionState(pipeline)));

      expect(seen).toEqual([1n]);
      expect(resolvedOffsets(consumerGroup)).toEqual([1n]);
    });

    it('hands a synchronous handler a payload it can keep after returning', async () => {
      const consumerGroup = fakeConsumerGroup();
      const retained: EachMessagePayload[] = [];
      runner = await startRunner(consumerGroup, (payload) => {
        retained.push(payload);
      });

      await runner.handleBatch(threeMessages());

      expect(retained.map(({ topic, partition, message }) => [topic, partition, message.offset])).toEqual([
        [topicName, partition, 1n],
        [topicName, partition, 2n],
        [topicName, partition, 3n],
      ]);
      expect(new Set(retained).size).toBe(3);
    });

    it('waits only for the messages whose handler returns a promise', async () => {
      const order: string[] = [];
      const consumerGroup = fakeConsumerGroup({
        resolveOffset: vi.fn(({ offset }: { offset: bigint }) => order.push(`resolve ${offset}`)),
      });
      runner = await startRunner(consumerGroup, ({ message }) => {
        order.push(`handle ${message.offset}`);
        if (message.offset !== 2n) return;
        return new Promise<void>((resolve) =>
          setTimeout(() => {
            order.push('commit');
            resolve();
          }, 1),
        );
      });

      await runner.handleBatch(threeMessages());

      expect(order).toEqual(['handle 1', 'resolve 1', 'handle 2', 'commit', 'resolve 2', 'handle 3', 'resolve 3']);
    });

    it('rejects with the error of a promise that a plain function handler returns', async () => {
      const consumerGroup = fakeConsumerGroup();
      const failure = new Error('returned promise failure');
      runner = await startRunner(consumerGroup, ({ message }) =>
        message.offset === 2n ? Promise.reject(failure) : undefined,
      );

      await expect(runner.handleBatch(threeMessages())).rejects.toBe(failure);

      expect(resolvedOffsets(consumerGroup)).toEqual([1n]);
      expect(consumerGroup.commitOffsets).toHaveBeenCalledTimes(1);
    });

    it('rejects with the error of an async handler and commits what was processed', async () => {
      const consumerGroup = fakeConsumerGroup();
      const failure = new Error('async handler failure');
      runner = await startRunner(consumerGroup, async ({ message }) => {
        if (message.offset === 3n) throw failure;
      });

      await expect(runner.handleBatch(threeMessages())).rejects.toBe(failure);

      expect(resolvedOffsets(consumerGroup)).toEqual([1n, 2n]);
      expect(consumerGroup.commitOffsets).toHaveBeenCalledTimes(1);
    });

    it('resolves past trailing control records once every message is handled', async () => {
      const consumerGroup = fakeConsumerGroup();
      runner = await startRunner(consumerGroup, async () => undefined);

      const controlRecord = { ...kafkaMessage(4n), isControlRecord: true };
      await runner.handleBatch(
        new Batch(topicName, 0n, {
          partition,
          highWatermark: 5n,
          messages: [kafkaMessage(1n), kafkaMessage(2n), controlRecord],
        }),
      );

      expect(resolvedOffsets(consumerGroup)).toEqual([1n, 2n, 4n]);
    });

    it('does not resolve past trailing control records when the handler pauses the partition', async () => {
      const pipeline = assignedPipeline();
      const consumerGroup = fakeConsumerGroup({
        partitionPipeline: pipeline,
        pause: vi.fn((topicPartitions: { topic: string; partitions?: number[] }[]) => pipeline.pause(topicPartitions)),
      });
      runner = await startRunner(consumerGroup, async ({ message, pause }) => {
        if (message.offset === 2n) pause();
      });

      const controlRecord = { ...kafkaMessage(4n), isControlRecord: true };
      await runner.handleBatch(
        new Batch(
          topicName,
          0n,
          { partition, highWatermark: 5n, messages: [kafkaMessage(1n), kafkaMessage(2n), controlRecord] },
          partitionState(pipeline),
        ),
      );

      expect(resolvedOffsets(consumerGroup)).toEqual([1n, 2n]);
    });
  });

  describe('maxRecords', () => {
    function messagesRange(count: number, startOffset = 1n): KafkaMessage[] {
      return Array.from({ length: count }, (_, index) => kafkaMessage(startOffset + BigInt(index)));
    }

    it('defaults to 500-record slices for eachMessage and commits once per batch', async () => {
      const consumerGroup = fakeConsumerGroup();
      const seenOffsets: bigint[] = [];
      runner = new Runner({
        consumerGroup,
        onCrash: vi.fn(),
        instrumentationEmitter: new InstrumentationEventEmitter(),
        logger: silentLogger,
        eachMessage: async ({ message }) => {
          seenOffsets.push(message.offset);
        },
        concurrency: 1,
      });
      runner.scheduleFetchManager = vi.fn();
      await runner.start();

      const messages = messagesRange(1200, 1n);
      const batch = new Batch(topicName, 0n, { partition, highWatermark: 2000n, messages });
      await runner.handleBatch(batch);

      // Every record is still delivered, in order, none dropped or duplicated across slices.
      expect(seenOffsets).toHaveLength(1200);
      expect(seenOffsets[0]).toBe(1n);
      expect(seenOffsets[seenOffsets.length - 1]).toBe(1200n);

      // Neither autoCommitInterval nor autoCommitThreshold is set: no commit between the
      // 500-record slices, only the one `handleBatch` issues after the whole batch.
      expect(consumerGroup.commitOffsetsIfNecessary).toHaveBeenCalledTimes(1);
      expect(consumerGroup.commitOffsets).not.toHaveBeenCalled();
    });

    it('checks for a due commit between eachMessage slices when an interval or threshold is set', async () => {
      const consumerGroup = fakeConsumerGroup();
      runner = new Runner({
        consumerGroup,
        onCrash: vi.fn(),
        instrumentationEmitter: new InstrumentationEventEmitter(),
        logger: silentLogger,
        eachMessage: async () => undefined,
        concurrency: 1,
        hasAutoCommitCadence: true,
      });
      runner.scheduleFetchManager = vi.fn();
      await runner.start();

      const batch = new Batch(topicName, 0n, { partition, highWatermark: 2000n, messages: messagesRange(1200, 1n) });
      await runner.handleBatch(batch);

      // After offsets 500 and 1000, plus the end-of-batch check.
      expect(consumerGroup.commitOffsetsIfNecessary).toHaveBeenCalledTimes(3);
      expect(consumerGroup.commitOffsets).not.toHaveBeenCalled();
    });

    it('delivers a batch smaller than maxRecords in a single internal cycle', async () => {
      const consumerGroup = fakeConsumerGroup();
      const seenOffsets: bigint[] = [];
      runner = new Runner({
        consumerGroup,
        onCrash: vi.fn(),
        instrumentationEmitter: new InstrumentationEventEmitter(),
        logger: silentLogger,
        eachMessage: async ({ message }) => {
          seenOffsets.push(message.offset);
        },
        maxRecords: 5,
        concurrency: 1,
      });
      runner.scheduleFetchManager = vi.fn();
      await runner.start();

      const batch = new Batch(topicName, 0n, { partition, highWatermark: 10n, messages: messagesRange(3, 1n) });
      await runner.handleBatch(batch);

      expect(seenOffsets).toEqual([1n, 2n, 3n]);
      // 3 < maxRecords(5): no mid-batch checkpoint, only the end-of-batch commit.
      expect(consumerGroup.commitOffsetsIfNecessary).toHaveBeenCalledTimes(1);
    });

    it('does not truncate eachBatch by default even for a very large batch', async () => {
      const consumerGroup = fakeConsumerGroup();
      const eachBatch = vi.fn<EachBatchHandler>(async () => undefined);
      runner = new Runner({
        consumerGroup,
        onCrash: vi.fn(),
        instrumentationEmitter: new InstrumentationEventEmitter(),
        logger: silentLogger,
        eachBatch,
        concurrency: 1,
      });
      runner.scheduleFetchManager = vi.fn();
      await runner.start();

      const messages = messagesRange(10_000, 1n);
      const batch = new Batch(topicName, 0n, { partition, highWatermark: 20_000n, messages });
      await runner.handleBatch(batch);

      expect(eachBatch).toHaveBeenCalledTimes(1);
      expect(eachBatch.mock.calls[0]?.[0].batch.messages).toHaveLength(10_000);
    });

    it('slices eachBatch into maxRecords-sized sub-batches when set explicitly', async () => {
      const consumerGroup = fakeConsumerGroup();
      const receivedSizes: number[] = [];
      const receivedOffsets: bigint[] = [];
      const eachBatch: EachBatchHandler = async ({ batch: slice, resolveOffset }) => {
        receivedSizes.push(slice.messages.length);
        for (const message of slice.messages) {
          receivedOffsets.push(message.offset);
          resolveOffset(message.offset);
        }
      };
      runner = new Runner({
        consumerGroup,
        onCrash: vi.fn(),
        instrumentationEmitter: new InstrumentationEventEmitter(),
        logger: silentLogger,
        eachBatch,
        maxRecords: 5,
        concurrency: 1,
      });
      runner.scheduleFetchManager = vi.fn();
      await runner.start();

      const messages = messagesRange(12, 1n);
      const batch = new Batch(topicName, 0n, { partition, highWatermark: 20n, messages });
      await runner.handleBatch(batch);

      expect(receivedSizes).toEqual([5, 5, 2]);
      expect(receivedOffsets).toEqual(messages.map((message) => message.offset));
      // No interval or threshold: one commit after the last slice.
      expect(consumerGroup.commitOffsetsIfNecessary).toHaveBeenCalledTimes(1);
    });

    it('checks for a due commit between eachBatch slices when an interval or threshold is set', async () => {
      const consumerGroup = fakeConsumerGroup();
      runner = new Runner({
        consumerGroup,
        onCrash: vi.fn(),
        instrumentationEmitter: new InstrumentationEventEmitter(),
        logger: silentLogger,
        eachBatch: async () => undefined,
        maxRecords: 5,
        hasAutoCommitCadence: true,
        concurrency: 1,
      });
      runner.scheduleFetchManager = vi.fn();
      await runner.start();

      const batch = new Batch(topicName, 0n, { partition, highWatermark: 20n, messages: messagesRange(12, 1n) });
      await runner.handleBatch(batch);

      // Between the 2 slice boundaries, plus the end-of-batch check.
      expect(consumerGroup.commitOffsetsIfNecessary).toHaveBeenCalledTimes(3);
    });

    it('does not pass maxRecords into the Fetch call, leaving maxBytes/maxBytesPerPartition untouched', async () => {
      const consumerGroup = fakeConsumerGroup();
      runner = new Runner({
        consumerGroup,
        onCrash: vi.fn(),
        instrumentationEmitter: new InstrumentationEventEmitter(),
        logger: silentLogger,
        eachMessage: async () => undefined,
        maxRecords: 1,
        concurrency: 1,
      });
      runner.scheduleFetchManager = vi.fn();
      await runner.start();

      await runner.fetch('1');

      // `Runner#fetch` only forwards the node id: `maxRecords` never reaches the Fetch request,
      // so the wire-level `maxBytes`/`maxBytesPerPartition` configured on the consumer group
      // (owned by `ConsumerGroup`, not `Runner`) are never altered by it.
      expect(consumerGroup.fetch).toHaveBeenCalledWith('1');
      expect(consumerGroup.fetch).toHaveBeenCalledTimes(1);
    });
  });

  describe('batch instrumentation', () => {
    it('skips computing batch payload fields when no start/end listeners are attached', async () => {
      const consumerGroup = fakeConsumerGroup();
      runner = new Runner({
        consumerGroup,
        onCrash: vi.fn(),
        instrumentationEmitter: new InstrumentationEventEmitter(),
        logger: silentLogger,
        eachBatch: async () => undefined,
        eachBatchAutoResolve: false,
        concurrency: 1,
      });
      runner.scheduleFetchManager = vi.fn();
      await runner.start();

      const batch = new Batch(topicName, 0n, {
        partition,
        highWatermark: 10n,
        messages: [kafkaMessage(1n), kafkaMessage(2n)],
      });
      const offsetLagSpy = vi.spyOn(batch, 'offsetLag');
      const offsetLagLowSpy = vi.spyOn(batch, 'offsetLagLow');
      const firstOffsetSpy = vi.spyOn(batch, 'firstOffset');
      const lastOffsetSpy = vi.spyOn(batch, 'lastOffset');

      await runner.handleBatch(batch);

      expect(offsetLagSpy).not.toHaveBeenCalled();
      expect(offsetLagLowSpy).not.toHaveBeenCalled();
      expect(firstOffsetSpy).not.toHaveBeenCalled();
      expect(lastOffsetSpy).not.toHaveBeenCalled();
    });

    it('emits START_BATCH_PROCESS and END_BATCH_PROCESS once each when both listeners are attached', async () => {
      const consumerGroup = fakeConsumerGroup();
      const instrumentationEmitter = new InstrumentationEventEmitter();
      const startEvents: unknown[] = [];
      const endEvents: unknown[] = [];
      instrumentationEmitter.addListener(START_BATCH_PROCESS, (event) => startEvents.push(event.payload));
      instrumentationEmitter.addListener(END_BATCH_PROCESS, (event) => endEvents.push(event.payload));

      runner = new Runner({
        consumerGroup,
        onCrash: vi.fn(),
        instrumentationEmitter,
        logger: silentLogger,
        eachMessage: async () => undefined,
        concurrency: 1,
      });
      runner.scheduleFetchManager = vi.fn();
      await runner.start();

      const batch = new Batch(topicName, 0n, {
        partition,
        highWatermark: 10n,
        messages: [kafkaMessage(1n), kafkaMessage(2n)],
      });
      const offsetLagSpy = vi.spyOn(batch, 'offsetLag');

      await runner.handleBatch(batch);

      expect(offsetLagSpy).toHaveBeenCalledTimes(1);
      expect(startEvents).toEqual([
        {
          topic: topicName,
          partition,
          highWatermark: 10n,
          offsetLag: 7n,
          offsetLagLow: 8n,
          batchSize: 2,
          firstOffset: 1n,
          lastOffset: 2n,
        },
      ]);
      expect(endEvents).toEqual([
        {
          topic: topicName,
          partition,
          highWatermark: 10n,
          offsetLag: 7n,
          offsetLagLow: 8n,
          batchSize: 2,
          firstOffset: 1n,
          lastOffset: 2n,
          duration: expect.any(Number),
        },
      ]);
    });

    it('preserves original batchSize for END_BATCH_PROCESS-only listeners even if eachBatch mutates batch.messages', async () => {
      const consumerGroup = fakeConsumerGroup();
      const instrumentationEmitter = new InstrumentationEventEmitter();
      const endEvents: unknown[] = [];
      instrumentationEmitter.addListener(END_BATCH_PROCESS, (event) => endEvents.push(event.payload));

      runner = new Runner({
        consumerGroup,
        onCrash: vi.fn(),
        instrumentationEmitter,
        logger: silentLogger,
        eachBatch: async ({ batch }) => {
          batch.messages.length = 0;
        },
        concurrency: 1,
      });
      runner.scheduleFetchManager = vi.fn();
      await runner.start();

      const batch = new Batch(topicName, 0n, {
        partition,
        highWatermark: 10n,
        messages: [kafkaMessage(1n), kafkaMessage(2n)],
      });

      await runner.handleBatch(batch);

      expect(endEvents).toEqual([
        {
          topic: topicName,
          partition,
          highWatermark: 10n,
          offsetLag: 7n,
          offsetLagLow: 8n,
          batchSize: 2,
          firstOffset: 1n,
          lastOffset: 2n,
          duration: expect.any(Number),
        },
      ]);
    });

    it('skips payload computation for empty batches even when listeners are attached', async () => {
      const consumerGroup = fakeConsumerGroup();
      const instrumentationEmitter = new InstrumentationEventEmitter();
      const startListener = vi.fn();
      const endListener = vi.fn();
      instrumentationEmitter.addListener(START_BATCH_PROCESS, startListener);
      instrumentationEmitter.addListener(END_BATCH_PROCESS, endListener);

      runner = new Runner({
        consumerGroup,
        onCrash: vi.fn(),
        instrumentationEmitter,
        logger: silentLogger,
        eachMessage: async () => undefined,
        concurrency: 1,
      });
      runner.scheduleFetchManager = vi.fn();
      await runner.start();

      const batch = new Batch(topicName, 0n, { partition, highWatermark: 10n, messages: [] });
      const offsetLagSpy = vi.spyOn(batch, 'offsetLag');

      await runner.handleBatch(batch);

      expect(offsetLagSpy).not.toHaveBeenCalled();
      expect(startListener).not.toHaveBeenCalled();
      expect(endListener).not.toHaveBeenCalled();
    });

    it('emits start and end events for batches empty due to filtering only when listeners exist', async () => {
      const consumerGroup = fakeConsumerGroup();
      const instrumentationEmitter = new InstrumentationEventEmitter();
      runner = new Runner({
        consumerGroup,
        onCrash: vi.fn(),
        instrumentationEmitter,
        logger: silentLogger,
        eachMessage: async () => undefined,
        concurrency: 1,
      });
      runner.scheduleFetchManager = vi.fn();
      await runner.start();

      const controlRecord: KafkaMessage = { ...kafkaMessage(4n), isControlRecord: true };
      const unmonitoredBatch = new Batch(topicName, 0n, {
        partition,
        highWatermark: 5n,
        messages: [controlRecord],
      });
      const offsetLagSpy = vi.spyOn(unmonitoredBatch, 'offsetLag');
      await runner.handleBatch(unmonitoredBatch);
      expect(offsetLagSpy).not.toHaveBeenCalled();

      const startEvents: unknown[] = [];
      const endEvents: unknown[] = [];
      instrumentationEmitter.addListener(START_BATCH_PROCESS, (event) => startEvents.push(event.payload));
      instrumentationEmitter.addListener(END_BATCH_PROCESS, (event) => endEvents.push(event.payload));

      const monitoredBatch = new Batch(topicName, 0n, {
        partition,
        highWatermark: 5n,
        messages: [controlRecord],
      });
      await runner.handleBatch(monitoredBatch);

      expect(startEvents).toHaveLength(1);
      expect(endEvents).toHaveLength(1);
      expect(endEvents[0]).toMatchObject({
        topic: topicName,
        partition,
        batchSize: 0,
        lastOffset: 4n,
        duration: expect.any(Number),
      });
    });

    it('emits START_BATCH_PROCESS once and skips END_BATCH_PROCESS when only a start listener is attached', async () => {
      const consumerGroup = fakeConsumerGroup();
      const instrumentationEmitter = new InstrumentationEventEmitter();
      const startEvents: unknown[] = [];
      instrumentationEmitter.addListener(START_BATCH_PROCESS, (event) => startEvents.push(event.payload));

      runner = new Runner({
        consumerGroup,
        onCrash: vi.fn(),
        instrumentationEmitter,
        logger: silentLogger,
        eachMessage: async () => undefined,
        concurrency: 1,
      });
      runner.scheduleFetchManager = vi.fn();
      await runner.start();

      const batch = new Batch(topicName, 0n, {
        partition,
        highWatermark: 10n,
        messages: [kafkaMessage(1n), kafkaMessage(2n)],
      });
      const offsetLagSpy = vi.spyOn(batch, 'offsetLag');

      await runner.handleBatch(batch);

      expect(offsetLagSpy).toHaveBeenCalledTimes(1);
      expect(startEvents).toHaveLength(1);
    });

    it('reports elapsed duration when an END_BATCH_PROCESS listener is attached while the batch is running', async () => {
      const consumerGroup = fakeConsumerGroup();
      const instrumentationEmitter = new InstrumentationEventEmitter();
      const endEvents: { duration: number }[] = [];
      let now = 1_000;
      const nowSpy = vi.spyOn(Date, 'now').mockImplementation(() => now);

      try {
        runner = new Runner({
          consumerGroup,
          onCrash: vi.fn(),
          instrumentationEmitter,
          logger: silentLogger,
          eachBatch: async () => {
            now = 1_250;
            instrumentationEmitter.addListener(END_BATCH_PROCESS, (event) => {
              endEvents.push(event.payload as { duration: number });
            });
          },
          concurrency: 1,
        });
        runner.scheduleFetchManager = vi.fn();
        await runner.start();

        const batch = new Batch(topicName, 0n, {
          partition,
          highWatermark: 10n,
          messages: [kafkaMessage(1n)],
        });
        await runner.handleBatch(batch);

        expect(endEvents).toHaveLength(1);
        expect(endEvents[0]?.duration).toBe(250);
      } finally {
        nowSpy.mockRestore();
      }
    });

    it('does not emit END_BATCH_PROCESS when the handler throws', async () => {
      const consumerGroup = fakeConsumerGroup();
      const instrumentationEmitter = new InstrumentationEventEmitter();
      const startListener = vi.fn();
      const endListener = vi.fn();
      instrumentationEmitter.addListener(START_BATCH_PROCESS, startListener);
      instrumentationEmitter.addListener(END_BATCH_PROCESS, endListener);

      runner = new Runner({
        consumerGroup,
        onCrash: vi.fn(),
        instrumentationEmitter,
        logger: silentLogger,
        eachBatch: async () => {
          throw new Error('boom');
        },
        concurrency: 1,
      });
      runner.scheduleFetchManager = vi.fn();
      await runner.start();

      const batch = new Batch(topicName, 0n, {
        partition,
        highWatermark: 10n,
        messages: [kafkaMessage(1n)],
      });
      await expect(runner.handleBatch(batch)).rejects.toThrow('boom');

      expect(startListener).toHaveBeenCalledTimes(1);
      expect(endListener).not.toHaveBeenCalled();
    });
  });

  describe('commitLingerMs', () => {
    afterEach(() => {
      vi.useRealTimers();
    });

    it('routes manual commitOffsets through enqueueCommitOffsets when commitLingerMs > 0 and flushes before empty commit', async () => {
      const order: string[] = [];
      const enqueueCommitOffsets = vi.fn(async () => {
        order.push('enqueue');
      });
      const flushPendingCommits = vi.fn(async () => {
        order.push('flush');
      });
      const commitOffsets = vi.fn(async () => {
        order.push('directCommit');
      });
      const consumerGroup = fakeConsumerGroup({
        commitLingerMs: 25,
        enqueueCommitOffsets,
        flushPendingCommits,
        commitOffsets,
      });
      runner = new Runner({
        consumerGroup,
        onCrash: vi.fn(),
        instrumentationEmitter: new InstrumentationEventEmitter(),
        logger: silentLogger,
        eachBatch: vi.fn(async () => undefined),
        concurrency: 1,
      });
      runner.scheduleFetchManager = vi.fn();
      await runner.start();

      const offsets = { topics: [{ topic: topicName, partitions: [{ partition, offset: 1n }] }] };
      await runner.commitOffsets(offsets);
      expect(enqueueCommitOffsets).toHaveBeenCalledExactlyOnceWith(offsets);
      expect(commitOffsets).not.toHaveBeenCalled();

      await runner.commitOffsets({ topics: [] });
      expect(order).toEqual(['enqueue', 'flush', 'directCommit']);
    });

    it('flushes pending coalesced commits before autoCommitOffsets when heartbeat hits REBALANCE_IN_PROGRESS', async () => {
      const order: string[] = [];
      const consumerGroup = fakeConsumerGroup({
        commitLingerMs: 50,
        heartbeat: vi.fn(async () => {
          throw rebalancingError();
        }),
        flushPendingCommits: vi.fn(async () => {
          order.push('flushPendingCommits');
        }),
        commitOffsets: vi.fn(async () => {
          order.push('autoCommitOffsets');
        }),
      });
      runner = new Runner({
        consumerGroup,
        onCrash: vi.fn(),
        instrumentationEmitter: new InstrumentationEventEmitter(),
        logger: silentLogger,
        eachBatch: vi.fn(async () => undefined),
        concurrency: 1,
        autoCommit: true,
      });
      runner.scheduleFetchManager = vi.fn();
      await runner.start();

      await expect(runner.heartbeat()).rejects.toThrow(/rebalancing/i);
      expect(order).toEqual(['flushPendingCommits', 'autoCommitOffsets']);
    });

    it('stop() flushes pending coalesced commits to unblock an awaiting eachMessage and before leave()', async () => {
      vi.useFakeTimers();
      const order: string[] = [];
      const offsetCommit = vi.fn(async () => {
        order.push('offsetCommit');
      });
      const leaveGroup = vi.fn(async () => {
        order.push('leaveGroup');
      });
      const coordinator = withSend({
        nodeId: 1,
        isConnected: () => true,
        joinGroup: vi.fn(async () => ({
          generationId: 1,
          leaderId: 'other-member',
          memberId: 'member-1',
          members: [],
          groupProtocol: 'eager',
        })),
        syncGroup: vi.fn(async () => ({
          memberAssignment: Buffer.from([
            0,
            0, // version 0
            0,
            0,
            0,
            1, // 1 topic
            0,
            10,
            ...Buffer.from(topicName), // topicName ('topic-test')
            0,
            0,
            0,
            1, // 1 partition
            0,
            0,
            0,
            0, // partition 0
            0,
            0,
            0,
            0, // userData
          ]),
        })),
        offsetCommit,
        leaveGroup,
      });
      const consumerGroup = new ConsumerGroup({
        logger: silentLogger,
        topics: [topicName],
        topicConfigurations: {},
        cluster: withSend({
          connect: vi.fn(async () => undefined),
          refreshMetadataIfNecessary: vi.fn(async () => undefined),
          refreshMetadata: vi.fn(async () => undefined),
          getNodeIds: vi.fn(() => ['1']),
          findGroupCoordinator: vi.fn(async () => coordinator),
          findBroker: vi.fn(async () => coordinator),
          findTopicPartitionMetadata: vi.fn(() => [{ partitionId: 0, leader: 1 }]),
          findTopicPartitionMetadataMap: vi.fn(() => new Map([[0, { partitionId: 0, leader: 1 }]])),
          findTopicId: vi.fn(() => undefined),
          committedOffset: vi.fn(() => undefined),
          markOffsetAsCommitted: vi.fn(),
          forgetCommittedOffset: vi.fn(),
        }) as unknown as Cluster,
        groupId: 'group',
        assigners: [
          {
            name: 'eager',
            version: 0,
            protocolType: 'eager',
            assign: vi.fn(async () => []),
            protocol: vi.fn(() => ({ name: 'eager', metadata: Buffer.alloc(0) })),
          },
        ],
        sessionTimeout: 30_000,
        rebalanceTimeout: 60_000,
        heartbeatInterval: 3_000,
        commitLingerMs: 10_000,
        maxBytesPerPartition: 1024,
        minBytes: 1,
        maxBytes: 1024,
        maxWaitTimeInMs: 100,
        instrumentationEmitter: new InstrumentationEventEmitter(),
        isolationLevel: ISOLATION_LEVEL.READ_COMMITTED,
        rackId: '',
        metadataMaxAge: 300_000,
        autoCommit: false,
        autoCommitInterval: null,
        autoCommitThreshold: null,
      });

      let handlerStarted!: () => void;
      const startedPromise = new Promise<void>((resolve) => {
        handlerStarted = resolve;
      });
      let handlerCommitResolved = false;

      runner = new Runner({
        consumerGroup,
        onCrash: vi.fn(),
        instrumentationEmitter: new InstrumentationEventEmitter(),
        logger: silentLogger,
        autoCommit: false,
        eachMessage: async ({ topic, partition: p, message }) => {
          handlerStarted();
          await runner!.commitOffsets({
            topics: [{ topic, partitions: [{ partition: p, offset: message.offset + 1n }] }],
          });
          handlerCommitResolved = true;
        },
        concurrency: 1,
      });
      runner.scheduleFetchManager = vi.fn();
      await runner.start();

      const batch = new Batch(topicName, 0n, {
        partition: 0,
        highWatermark: 5n,
        messages: [kafkaMessage(7n)],
      });
      const handling = runner.handleBatch(batch);
      await startedPromise;

      // Without advancing the 10_000ms linger timer, stop() must flush immediately and unblock eachMessage.
      await runner.stop();
      await handling;

      expect(handlerCommitResolved).toBe(true);
      expect(order).toEqual(['offsetCommit', 'leaveGroup']);
      expect(offsetCommit).toHaveBeenCalledWith(
        expect.objectContaining({
          topics: [{ topic: topicName, topicId: undefined, partitions: [{ partition: 0, offset: 8n }] }],
        }),
      );
    });
  });

  describe('keyConcurrency', () => {
    it('rejects non-positive or non-integer keyConcurrency', () => {
      const consumerGroup = fakeConsumerGroup();
      for (const keyConcurrency of [0, -2, 2.5, Number.NaN, Number.POSITIVE_INFINITY]) {
        expect(
          () =>
            new Runner({
              consumerGroup,
              onCrash: vi.fn(),
              instrumentationEmitter: new InstrumentationEventEmitter(),
              logger: silentLogger,
              eachMessage: async () => undefined,
              concurrency: 1,
              keyConcurrency,
            }),
        ).toThrow('Consumer keyConcurrency must be a positive integer.');
      }
    });

    it('processes distinct keys concurrently and commits between maxRecords slices when cadence is set', async () => {
      const consumerGroup = fakeConsumerGroup();
      let active = 0;
      let peak = 0;
      const perKey: Record<string, bigint[]> = {};

      runner = new Runner({
        consumerGroup,
        onCrash: vi.fn(),
        instrumentationEmitter: new InstrumentationEventEmitter(),
        logger: silentLogger,
        eachMessage: async ({ message }) => {
          const key = message.key!.toString('utf8');
          active += 1;
          peak = Math.max(peak, active);
          await sleep(key === 'a' ? 5 : 1);
          (perKey[key] ??= []).push(message.offset);
          active -= 1;
        },
        concurrency: 1,
        keyConcurrency: 3,
        maxRecords: 4,
        hasAutoCommitCadence: true,
      });
      runner.scheduleFetchManager = vi.fn();
      await runner.start();

      const keys = ['a', 'b', 'c', 'a', 'b', 'c', 'a', 'b', 'c'];
      const messages = keys.map((key, index) => ({
        ...kafkaMessage(BigInt(index + 1)),
        key: Buffer.from(key),
      }));
      const batch = new Batch(topicName, 0n, { partition, highWatermark: 10n, messages });

      await runner.handleBatch(batch);

      expect(peak).toBe(3);
      expect(perKey).toEqual({
        a: [1n, 4n, 7n],
        b: [2n, 5n, 8n],
        c: [3n, 6n, 9n],
      });
      // After 4 and 8 resolved messages, plus the end-of-batch commit check.
      expect(consumerGroup.commitOffsetsIfNecessary).toHaveBeenCalledTimes(3);
    });

    it('drains in-flight messages and commits revoked partition offsets before KIP-848 onPartitionsRevoked', async () => {
      const topicId = Buffer.from('0123456789abcdef');
      const events: string[] = [];
      const offsetCommit = vi.fn(async (payload: { topics: unknown[] }) => {
        events.push(
          `commit:${JSON.stringify(payload.topics, (_k, v: unknown) => (typeof v === 'bigint' ? v.toString() : v))}`,
        );
      });
      const heartbeatResponse = (memberEpoch: number, partitions?: number[]) => ({
        memberId: 'member',
        memberEpoch,
        heartbeatIntervalMs: 1,
        assignment: partitions ? { topicPartitions: [{ topicId, partitions }] } : null,
      });
      const consumerGroupHeartbeat = vi
        .fn()
        .mockResolvedValueOnce(heartbeatResponse(1, [0, 1]))
        .mockResolvedValueOnce(heartbeatResponse(1))
        // Revoke partition 0 while retaining partition 1.
        .mockResolvedValueOnce(heartbeatResponse(1, [1]))
        .mockResolvedValue(heartbeatResponse(2));

      const committed = new Map<string, bigint>();
      const cluster = withSend({
        connect: vi.fn(async () => undefined),
        refreshMetadataIfNecessary: vi.fn(async () => undefined),
        refreshMetadata: vi.fn(async () => undefined),
        getNodeIds: vi.fn(() => ['1']),
        findGroupCoordinator: vi.fn(async () =>
          withSend({ consumerGroupHeartbeat, offsetCommit, isConnected: () => true }),
        ),
        findTopicId: vi.fn(() => topicId),
        findTopicPartitionMetadata: vi.fn(() => [{ partitionId: 0 }, { partitionId: 1 }]),
        committedOffset: vi.fn(({ topic, partition: p }: { topic: string; partition: number }) =>
          committed.get(`${topic}:${p}`),
        ),
        markOffsetAsCommitted: vi.fn(
          ({ topic, partition: p, offset }: { topic: string; partition: number; offset: bigint }) => {
            committed.set(`${topic}:${p}`, offset);
          },
        ),
        forgetCommittedOffset: vi.fn(({ topic, partition: p }: { topic: string; partition: number }) => {
          committed.delete(`${topic}:${p}`);
        }),
      }) as unknown as Cluster;

      const consumerGroup = new ConsumerGroup({
        logger: silentLogger,
        topics: [topicName],
        topicConfigurations: {},
        cluster,
        groupId: 'group',
        assigners: [],
        sessionTimeout: 30_000,
        rebalanceTimeout: 60_000,
        heartbeatInterval: 1,
        maxBytesPerPartition: 1024,
        minBytes: 1,
        maxBytes: 1024,
        maxWaitTimeInMs: 100,
        instrumentationEmitter: new InstrumentationEventEmitter(),
        isolationLevel: ISOLATION_LEVEL.READ_COMMITTED,
        rackId: '',
        metadataMaxAge: 300_000,
        autoCommit: true,
        autoCommitInterval: null,
        autoCommitThreshold: null,
        groupProtocol: 'consumer',
        onPartitionsRevoked: (revoked) => {
          events.push(`revoked:${revoked.map((r) => r.partition).join(',')}`);
        },
        retry: { retries: 0 },
      });

      const releaseA = { resolve: () => {} };
      const gateA = new Promise<void>((resolve) => {
        releaseA.resolve = resolve;
      });
      const releaseB = { resolve: () => {} };
      const gateB = new Promise<void>((resolve) => {
        releaseB.resolve = resolve;
      });

      const started: bigint[] = [];
      runner = new Runner({
        consumerGroup,
        onCrash: vi.fn(),
        instrumentationEmitter: new InstrumentationEventEmitter(),
        logger: silentLogger,
        eachMessage: async ({ message }) => {
          started.push(message.offset);
          if (message.offset === 0n) {
            await gateA;
          } else if (message.offset === 1n) {
            await gateB;
          }
          events.push(`done:${message.offset}`);
        },
        concurrency: 1,
        keyConcurrency: 2,
        autoCommit: true,
      });
      runner.scheduleFetchManager = vi.fn();
      await runner.start();

      const state = consumerGroup.partitionPipeline.state(topicName, 0)!;
      const batch = new Batch(
        topicName,
        0n,
        {
          partition: 0,
          highWatermark: 4n,
          messages: [
            { ...kafkaMessage(0n), key: Buffer.from('a') },
            { ...kafkaMessage(1n), key: Buffer.from('b') },
            { ...kafkaMessage(2n), key: Buffer.from('c') },
          ],
        },
        state,
      );

      const handlePromise = runner.handleBatch(batch);
      expect(started).toEqual([0n, 1n]);

      // Force the next heartbeat to be due deterministically and trigger revocation of partition 0.
      const nowSpy = vi.spyOn(Date, 'now').mockReturnValue(consumerGroup.nextHeartbeatAt);
      const heartbeatPromise = consumerGroup.heartbeat();
      nowSpy.mockRestore();

      await vi.waitFor(() => expect(state.isRevoking).toBe(true));

      // onPartitionsRevoked must NOT have fired yet while offsets 0 and 1 are in flight.
      expect(events).toEqual([]);

      releaseB.resolve();
      await vi.waitFor(() => expect(events).toEqual(['done:1']));

      releaseA.resolve();
      await Promise.all([heartbeatPromise, handlePromise]);

      // Both in-flight messages finished, revoked partition's offset (2n) was committed, THEN onPartitionsRevoked ran.
      // Offset 2 was never started.
      expect(started).toEqual([0n, 1n]);
      expect(events[0]).toBe('done:1');
      expect(events[1]).toBe('done:0');
      expect(events[2]).toContain('"partition":0,"offset":"2"');
      expect(events[3]).toBe('revoked:0');
    });

    it('continues KIP-848 revocation reconciliation when auto-committing revoked partition offsets fails', async () => {
      const topicId = Buffer.from('0123456789abcdef');
      const offsetCommit = vi.fn(async () => {
        throw createErrorFromCode(ERROR_CODES.find((entry) => entry.type === 'STALE_MEMBER_EPOCH')!.code);
      });
      const heartbeatResponse = (memberEpoch: number, partitions?: number[]) => ({
        memberId: 'member',
        memberEpoch,
        heartbeatIntervalMs: 5_000,
        assignment: partitions ? { topicPartitions: [{ topicId, partitions }] } : null,
      });
      const consumerGroupHeartbeat = vi
        .fn()
        .mockResolvedValueOnce(heartbeatResponse(1, [0, 1]))
        .mockResolvedValueOnce(heartbeatResponse(1))
        .mockResolvedValueOnce(heartbeatResponse(1, [1]))
        .mockResolvedValue(heartbeatResponse(2));

      const committed = new Map<string, bigint>();
      const cluster = withSend({
        connect: vi.fn(async () => undefined),
        refreshMetadataIfNecessary: vi.fn(async () => undefined),
        refreshMetadata: vi.fn(async () => undefined),
        getNodeIds: vi.fn(() => ['1']),
        findGroupCoordinator: vi.fn(async () =>
          withSend({ consumerGroupHeartbeat, offsetCommit, isConnected: () => true }),
        ),
        findTopicId: vi.fn(() => topicId),
        findTopicPartitionMetadata: vi.fn(() => [{ partitionId: 0 }, { partitionId: 1 }]),
        committedOffset: vi.fn(({ topic, partition: p }: { topic: string; partition: number }) =>
          committed.get(`${topic}:${p}`),
        ),
        markOffsetAsCommitted: vi.fn(
          ({ topic, partition: p, offset }: { topic: string; partition: number; offset: bigint }) => {
            committed.set(`${topic}:${p}`, offset);
          },
        ),
        forgetCommittedOffset: vi.fn(({ topic, partition: p }: { topic: string; partition: number }) => {
          committed.delete(`${topic}:${p}`);
        }),
      }) as unknown as Cluster;

      const revokedCalls: number[][] = [];
      const consumerGroup = new ConsumerGroup({
        logger: silentLogger,
        topics: [topicName],
        topicConfigurations: {},
        cluster,
        groupId: 'group',
        assigners: [],
        sessionTimeout: 30_000,
        rebalanceTimeout: 60_000,
        heartbeatInterval: 5_000,
        maxBytesPerPartition: 1024,
        minBytes: 1,
        maxBytes: 1024,
        maxWaitTimeInMs: 100,
        instrumentationEmitter: new InstrumentationEventEmitter(),
        isolationLevel: ISOLATION_LEVEL.READ_COMMITTED,
        rackId: '',
        metadataMaxAge: 300_000,
        autoCommit: true,
        autoCommitInterval: null,
        autoCommitThreshold: null,
        groupProtocol: 'consumer',
        onPartitionsRevoked: (revoked) => {
          revokedCalls.push(revoked.map((r) => r.partition));
        },
        retry: { retries: 0 },
      });

      let release!: () => void;
      const gate = new Promise<void>((resolve) => {
        release = resolve;
      });
      runner = new Runner({
        consumerGroup,
        onCrash: vi.fn(),
        instrumentationEmitter: new InstrumentationEventEmitter(),
        logger: silentLogger,
        eachMessage: async () => {
          await gate;
        },
        concurrency: 1,
        keyConcurrency: 2,
        autoCommit: true,
      });
      runner.scheduleFetchManager = vi.fn();
      await runner.start();

      const state = consumerGroup.partitionPipeline.state(topicName, 0)!;
      const batch = new Batch(
        topicName,
        0n,
        { partition: 0, highWatermark: 2n, messages: [{ ...kafkaMessage(0n), key: Buffer.from('a') }] },
        state,
      );
      const handlePromise = runner.handleBatch(batch);

      const nowSpy = vi.spyOn(Date, 'now').mockReturnValue(consumerGroup.nextHeartbeatAt);
      const heartbeatPromise = consumerGroup.heartbeat();
      nowSpy.mockRestore();

      await vi.waitFor(() => expect(state.isRevoking).toBe(true));
      release();
      await Promise.all([heartbeatPromise, handlePromise]);

      // Commit failed, but revocation still completed and installed the new assignment.
      expect(offsetCommit).toHaveBeenCalledTimes(1);
      expect(revokedCalls).toEqual([[0]]);
      expect(consumerGroup.assigned()).toEqual([{ topic: topicName, partitions: [1] }]);
    });

    it('commits a just-finished keyConcurrency batch when its own trailing background heartbeat revokes the partition', async () => {
      const topicId = Buffer.from('0123456789abcdef');
      const offsetCommit = vi.fn(async () => undefined);
      const heartbeatResponse = (memberEpoch: number, partitions?: number[]) => ({
        memberId: 'member',
        memberEpoch,
        heartbeatIntervalMs: 5_000,
        assignment: partitions ? { topicPartitions: [{ topicId, partitions }] } : null,
      });
      const consumerGroupHeartbeat = vi
        .fn()
        .mockResolvedValueOnce(heartbeatResponse(1, [0, 1]))
        .mockResolvedValueOnce(heartbeatResponse(1))
        .mockResolvedValueOnce(heartbeatResponse(1, [1]))
        .mockResolvedValue(heartbeatResponse(2));

      const committed = new Map<string, bigint>();
      const cluster = withSend({
        connect: vi.fn(async () => undefined),
        refreshMetadataIfNecessary: vi.fn(async () => undefined),
        refreshMetadata: vi.fn(async () => undefined),
        getNodeIds: vi.fn(() => ['1']),
        findGroupCoordinator: vi.fn(async () =>
          withSend({ consumerGroupHeartbeat, offsetCommit, isConnected: () => true }),
        ),
        findTopicId: vi.fn(() => topicId),
        findTopicPartitionMetadata: vi.fn(() => [{ partitionId: 0 }, { partitionId: 1 }]),
        committedOffset: vi.fn(({ topic, partition: p }: { topic: string; partition: number }) =>
          committed.get(`${topic}:${p}`),
        ),
        markOffsetAsCommitted: vi.fn(
          ({ topic, partition: p, offset }: { topic: string; partition: number; offset: bigint }) => {
            committed.set(`${topic}:${p}`, offset);
          },
        ),
        forgetCommittedOffset: vi.fn(({ topic, partition: p }: { topic: string; partition: number }) => {
          committed.delete(`${topic}:${p}`);
        }),
      }) as unknown as Cluster;

      const consumerGroup = new ConsumerGroup({
        logger: silentLogger,
        topics: [topicName],
        topicConfigurations: {},
        cluster,
        groupId: 'group',
        assigners: [],
        sessionTimeout: 30_000,
        rebalanceTimeout: 60_000,
        heartbeatInterval: 5_000,
        maxBytesPerPartition: 1024,
        minBytes: 1,
        maxBytes: 1024,
        maxWaitTimeInMs: 100,
        instrumentationEmitter: new InstrumentationEventEmitter(),
        isolationLevel: ISOLATION_LEVEL.READ_COMMITTED,
        rackId: '',
        metadataMaxAge: 300_000,
        autoCommit: true,
        autoCommitInterval: null,
        autoCommitThreshold: null,
        groupProtocol: 'consumer',
        retry: { retries: 0 },
      });

      runner = new Runner({
        consumerGroup,
        onCrash: vi.fn(),
        instrumentationEmitter: new InstrumentationEventEmitter(),
        logger: silentLogger,
        // Synchronous handler: all messages finish before the background heartbeat resolves.
        eachMessage: () => undefined,
        concurrency: 1,
        keyConcurrency: 2,
        autoCommit: true,
      });
      runner.scheduleFetchManager = vi.fn();
      await runner.start();

      const state = consumerGroup.partitionPipeline.state(topicName, 0)!;
      const batch = new Batch(
        topicName,
        0n,
        {
          partition: 0,
          highWatermark: 3n,
          messages: [
            { ...kafkaMessage(0n), key: Buffer.from('a') },
            { ...kafkaMessage(1n), key: Buffer.from('b') },
          ],
        },
        state,
      );

      // Make the heartbeat due right when the batch runs so the processor launches a background heartbeat.
      const nowSpy = vi.spyOn(Date, 'now').mockReturnValue(consumerGroup.nextHeartbeatAt);
      try {
        await runner.handleBatch(batch);
      } finally {
        nowSpy.mockRestore();
      }

      // Even though all sync handlers finished before the heartbeat response arrived, the drain
      // stayed registered through the background heartbeat and committed offset 2n before revoke.
      expect(offsetCommit).toHaveBeenCalledTimes(1);
      expect(offsetCommit).toHaveBeenCalledWith(
        expect.objectContaining({
          topics: [{ topic: topicName, topicId, partitions: [{ partition: 0, offset: 2n }] }],
        }),
      );
      expect(consumerGroup.assigned()).toEqual([{ topic: topicName, partitions: [1] }]);
    });

    it('keeps sequential handleBatch commit and heartbeat behavior unchanged when keyConcurrency is unset', async () => {
      const pipeline = assignedPipeline();
      const state = partitionState(pipeline);
      const consumerGroup = fakeConsumerGroup({ partitionPipeline: pipeline });
      runner = new Runner({
        consumerGroup,
        onCrash: vi.fn(),
        instrumentationEmitter: new InstrumentationEventEmitter(),
        logger: silentLogger,
        eachMessage: async () => {
          // Simulate a concurrent revocation occurring during sequential processing.
          await pipeline.drainRevoking([{ topic: topicName, partitions: [partition] }]);
        },
        concurrency: 1,
      });
      runner.scheduleFetchManager = vi.fn();
      await runner.start();

      const batch = new Batch(topicName, 0n, { partition, highWatermark: 2n, messages: [kafkaMessage(0n)] }, state);
      await runner.handleBatch(batch);

      // Default sequential path: drainRevoking does not mark isRevoking and handleBatch still commits.
      expect(state.isRevoking).toBe(false);
      expect(consumerGroup.commitOffsetsIfNecessary).toHaveBeenCalledTimes(1);
    });
  });
});
