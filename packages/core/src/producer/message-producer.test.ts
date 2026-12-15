import { afterEach, describe, expect, it, vi } from 'vitest';
import type { Cluster, PartitionMetadata } from '../cluster/index';
import {
  KafkaConnectionError,
  KafkaDeliveryTimeoutError,
  KafkaMessageTooLargeError,
  KafkaNonRetriableError,
} from '../errors';
import { createLogger, LOG_LEVELS } from '../loggers/index';
import { CONNECTION_STATUS } from '../network/connection-status';
import { COMPRESSION_TYPES } from '../protocol/compression/index';
import { retrier } from '../retry/index';
import { createIdempotenceLedger, type IdempotenceLedger, type ProducerIdentity } from './idempotence-ledger';
import { createMessageProducer, type MessageProducerOptions } from './message-producer';
import type { ProducerAckHookEvent, ProducerSendHookEvent } from './types';
import { withSend } from '../broker/test-send';

const silentLogger = createLogger({ level: LOG_LEVELS.NOTHING, logCreator: () => () => {} });
const topic = 'topic-name';

function fakeProduceResponse(topicName: string, partition: number) {
  return {
    throttleTime: 0,
    clientSideThrottleTime: 0,
    topics: [
      {
        topicName,
        partitions: [
          { partition, errorCode: 0, baseOffset: BigInt(partition), logAppendTime: -1n, logStartOffset: 0n },
        ],
      },
    ],
  };
}

function fakeBroker(nodeId: number) {
  return withSend({
    nodeId,
    produce: vi.fn().mockImplementation(() => Promise.resolve(fakeProduceResponse(topic, 0))),
  });
}

function fakePartitionMetadata(): PartitionMetadata {
  return {
    partitionErrorCode: 0,
    partitionId: 0,
    leader: 1,
    replicas: [1],
    isr: [1],
    offlineReplicas: [],
  };
}

/** Sequences and gates run on a real ledger with an in-memory InitProducerId. */
function inMemoryLedger(): IdempotenceLedger {
  return createIdempotenceLedger(
    withSend({
      logger: silentLogger,
      initProducerId: (current: ProducerIdentity) =>
        Promise.resolve({ producerId: 1000n, producerEpoch: current.producerEpoch + 1 }),
    }),
  );
}

/** An idempotent producer's ledger, its producer id already initialized. */
async function idempotentLedger(): Promise<IdempotenceLedger> {
  const ledger = inMemoryLedger();
  await ledger.initProducerId();
  return ledger;
}

function sentFirstSequences(broker: ReturnType<typeof fakeBroker>): (number | undefined)[] {
  return broker.produce.mock.calls.map((call) => {
    const request = call[0] as { topicData: { partitions: { firstSequence?: number }[] }[] };
    return request.topicData[0]?.partitions[0]?.firstSequence;
  });
}

function fakeCluster(broker: ReturnType<typeof fakeBroker>) {
  return {
    addMultipleTargetTopics: vi.fn().mockResolvedValue(undefined),
    hasLoadedTargetTopics: vi.fn().mockReturnValue(false),
    needsMetadataRefresh: vi.fn().mockReturnValue(true),
    connectedBroker: vi.fn().mockReturnValue(undefined),
    refreshMetadata: vi.fn().mockResolvedValue(undefined),
    refreshStaleMetadata: vi.fn().mockResolvedValue(undefined),
    refreshMetadataIfNecessary: vi.fn().mockResolvedValue(undefined),
    findTopicPartitionMetadata: vi.fn().mockReturnValue([fakePartitionMetadata()]),
    findTopicId: vi.fn().mockReturnValue(undefined),
    findLeaderForPartitions: vi.fn().mockReturnValue({ 1: [0] }),
    findBroker: vi.fn().mockResolvedValue(broker),
    onConnectionClosed: vi.fn(() => false),
    connect: vi.fn().mockResolvedValue(undefined),
    targetTopics: new Set<string>(),
    isConnected: vi.fn().mockReturnValue(true),
    brokerPool: { versions: undefined },
  };
}

function producedMessages(broker: ReturnType<typeof fakeBroker>, callIndex = 0) {
  const arg = broker.produce.mock.calls[callIndex]?.[0] as {
    topicData: Array<{ partitions: Array<{ messages: Array<{ value: unknown }> }> }>;
  };
  return arg.topicData[0]?.partitions[0]?.messages.map((message) => message.value) ?? [];
}

function createTestProducer(broker: ReturnType<typeof fakeBroker>, overrides: Partial<MessageProducerOptions> = {}) {
  return createMessageProducer({
    logger: silentLogger,
    cluster: fakeCluster(broker) as unknown as Cluster,
    partitioner: () => 0,
    ledger: inMemoryLedger(),
    idempotent: false,
    retrier: retrier({ retries: 0 }),
    getConnectionStatus: () => CONNECTION_STATUS.CONNECTED,
    ...overrides,
  });
}

describe('producer/messageProducer', () => {
  it('rejects through the returned promise when a send or sendBatch option throws', async () => {
    const producer = createTestProducer(fakeBroker(1));
    const error = new Error('cannot read options');
    const options = {
      topic,
      messages: [{ value: 'value' }],
      get acks(): number {
        throw error;
      },
    };
    await expect(producer.send(options)).rejects.toBe(error);
    await expect(producer.sendBatch(options)).rejects.toBe(error);
  });

  afterEach(() => {
    // Restore spies before the fake timers, or restoring a spy would reinstall a fake setTimeout.
    vi.restoreAllMocks();
    vi.useRealTimers();
  });

  it('sends immediately when lingerMs is 0', async () => {
    vi.useFakeTimers();
    const broker = fakeBroker(1);
    const producer = createTestProducer(broker, { lingerMs: 0 });

    const sendPromise = producer.send({ topic, messages: [{ value: 'a' }] });
    await sendPromise;

    expect(broker.produce).toHaveBeenCalledTimes(1);
    expect(broker.produce).toHaveBeenCalledWith(expect.objectContaining({ acks: -1 }));
  });

  it('defaults lingerMs to 5 so a send waits for the linger timer', async () => {
    vi.useFakeTimers();
    const broker = fakeBroker(1);
    const producer = createTestProducer(broker);

    const sendPromise = producer.send({ topic, messages: [{ value: 'a' }] });
    await Promise.resolve();
    expect(broker.produce).not.toHaveBeenCalled();

    await vi.advanceTimersByTimeAsync(4);
    expect(broker.produce).not.toHaveBeenCalled();

    await vi.advanceTimersByTimeAsync(1);
    await sendPromise;
    expect(broker.produce).toHaveBeenCalledTimes(1);
  });

  it('defaults batchSize to 16384 and flushes when buffered bytes reach it', async () => {
    vi.useFakeTimers();
    const broker = fakeBroker(1);
    const producer = createTestProducer(broker, { lingerMs: 10_000 });

    const sendPromise = producer.send({ topic, messages: [{ value: 'a'.repeat(16_384) }] });
    await sendPromise;

    expect(broker.produce).toHaveBeenCalledTimes(1);
  });

  it('uses producer default acks when send omits acks, and lets the call override', async () => {
    const broker = fakeBroker(1);
    const producer = createTestProducer(broker, { defaultAcks: 1 });

    await producer.send({ topic, messages: [{ value: 'a' }] });
    expect(broker.produce).toHaveBeenCalledWith(expect.objectContaining({ acks: 1 }));

    await producer.send({ topic, messages: [{ value: 'b' }], acks: -1 });
    expect(broker.produce).toHaveBeenLastCalledWith(expect.objectContaining({ acks: -1 }));
  });

  it('uses producer default compression when send omits compression, and lets the call override', async () => {
    const broker = fakeBroker(1);
    const producer = createTestProducer(broker, { defaultCompression: COMPRESSION_TYPES.GZIP });

    await producer.send({ topic, messages: [{ value: 'a' }] });
    expect(broker.produce).toHaveBeenCalledWith(expect.objectContaining({ compression: COMPRESSION_TYPES.GZIP }));

    await producer.send({ topic, messages: [{ value: 'b' }], compression: COMPRESSION_TYPES.None });
    expect(broker.produce).toHaveBeenLastCalledWith(expect.objectContaining({ compression: COMPRESSION_TYPES.None }));
  });

  it('uses producer default compressionLevel when send omits it, and lets the call override', async () => {
    const broker = fakeBroker(1);
    const producer = createTestProducer(broker, {
      defaultCompression: COMPRESSION_TYPES.GZIP,
      defaultCompressionLevel: 9,
    });

    await producer.send({ topic, messages: [{ value: 'a' }] });
    expect(broker.produce).toHaveBeenCalledWith(expect.objectContaining({ compressionLevel: 9 }));

    await producer.send({ topic, messages: [{ value: 'b' }], compressionLevel: 1 });
    expect(broker.produce).toHaveBeenLastCalledWith(expect.objectContaining({ compressionLevel: 1 }));
  });

  it('rejects an idempotent send when resolved acks is not -1', async () => {
    const broker = fakeBroker(1);
    const producer = createTestProducer(broker, { idempotent: true, defaultAcks: 1 });

    await expect(producer.send({ topic, messages: [{ value: 'a' }] })).rejects.toThrow(
      /idempotent producer's EoS guarantees/,
    );
    expect(broker.produce).not.toHaveBeenCalled();
  });

  it('flush sends linger-buffered records without waiting for the timer', async () => {
    vi.useFakeTimers();
    const broker = fakeBroker(1);
    const producer = createTestProducer(broker, { lingerMs: 10_000 });

    const sendPromise = producer.send({ topic, messages: [{ value: 'a' }] });
    await Promise.resolve();
    expect(broker.produce).not.toHaveBeenCalled();

    await producer.flush();
    await sendPromise;
    expect(broker.produce).toHaveBeenCalledTimes(1);
  });

  describe('pipelined flushes with linger', () => {
    it('pipelines flushes for distinct partitions in parallel while preserving per-partition idempotent sequence order', async () => {
      vi.useFakeTimers();
      const pendingResponses: { partition: number; resolve: () => void }[] = [];
      const broker = fakeBroker(1);
      broker.produce.mockImplementation(
        (request: { topicData: { partitions: { partition: number; firstSequence?: number }[] }[] }) => {
          const partition = request.topicData[0]?.partitions[0]?.partition ?? 0;
          return new Promise((resolve) => {
            pendingResponses.push({
              partition,
              resolve: () => resolve(fakeProduceResponse(topic, partition)),
            });
          });
        },
      );
      const cluster = fakeCluster(broker);
      cluster.findTopicPartitionMetadata.mockReturnValue([
        fakePartitionMetadata(),
        { ...fakePartitionMetadata(), partitionId: 1 },
      ]);
      cluster.findLeaderForPartitions.mockImplementation((_topic: string, partitions: number[]) => ({ 1: partitions }));

      const ledger = await idempotentLedger();
      const producer = createMessageProducer({
        logger: silentLogger,
        cluster: cluster as unknown as Cluster,
        partitioner: ({ message }) => (message.key === 'p1' ? 1 : 0),
        ledger,
        idempotent: true,
        retrier: retrier({ retries: 0 }),
        getConnectionStatus: () => CONNECTION_STATUS.CONNECTED,
        lingerMs: 50,
        maxInFlightRequests: 5,
      });

      // Window 1: partition 0.
      const p0First = producer.send({ topic, messages: [{ key: 'p0', value: 'a' }] });
      await vi.advanceTimersByTimeAsync(50);
      expect(broker.produce).toHaveBeenCalledTimes(1);

      // Window 2: partition 1 — pipelines in parallel while partition 0 is still in flight.
      const p1First = producer.send({ topic, messages: [{ key: 'p1', value: 'b' }] });
      await vi.advanceTimersByTimeAsync(50);
      expect(broker.produce).toHaveBeenCalledTimes(2);

      // Window 3: partition 0 again — gated by IdempotenceLedger until p0First finishes.
      const p0Second = producer.send({ topic, messages: [{ key: 'p0', value: 'c' }] });
      await vi.advanceTimersByTimeAsync(50);
      expect(broker.produce).toHaveBeenCalledTimes(2);

      // Finish partition 1 first; partition 0's second send still waits on p0First.
      pendingResponses[1]?.resolve();
      await expect(p1First).resolves.toHaveLength(1);
      expect(broker.produce).toHaveBeenCalledTimes(2);

      // Finish partition 0's first send; p0Second now acquires the gate with sequence 1.
      pendingResponses[0]?.resolve();
      await expect(p0First).resolves.toHaveLength(1);
      await vi.waitFor(() => expect(broker.produce).toHaveBeenCalledTimes(3));
      pendingResponses[2]?.resolve();
      await expect(p0Second).resolves.toHaveLength(1);

      expect(sentFirstSequences(broker)).toEqual([0, 0, 1]);
    });

    it('prevents a subset-partition pipelined flush from overtaking an earlier multi-partition flush', async () => {
      vi.useFakeTimers();
      const pendingResponses: { partitions: number[]; resolve: () => void }[] = [];
      const broker = fakeBroker(1);
      broker.produce.mockImplementation(
        (request: { topicData: { topic: string; partitions: { partition: number }[] }[] }) => {
          const partitions = request.topicData[0]?.partitions.map(({ partition }) => partition) ?? [];
          return new Promise((resolve) => {
            pendingResponses.push({
              partitions,
              resolve: () =>
                resolve({
                  throttleTime: 0,
                  clientSideThrottleTime: 0,
                  topics: [
                    {
                      topicName: topic,
                      partitions: partitions.map((partition) => ({
                        partition,
                        errorCode: 0,
                        baseOffset: 0n,
                        logAppendTime: -1n,
                        logStartOffset: 0n,
                      })),
                    },
                  ],
                }),
            });
          });
        },
      );
      const cluster = fakeCluster(broker);
      cluster.hasLoadedTargetTopics.mockReturnValue(true);
      cluster.needsMetadataRefresh.mockReturnValue(false);
      cluster.findTopicPartitionMetadata.mockReturnValue([
        fakePartitionMetadata(),
        { ...fakePartitionMetadata(), partitionId: 1 },
      ]);
      cluster.findLeaderForPartitions.mockImplementation((_topic: string, partitions: number[]) => ({ 1: partitions }));

      const ledger = await idempotentLedger();
      const producer = createMessageProducer({
        logger: silentLogger,
        cluster: cluster as unknown as Cluster,
        partitioner: ({ message }) => (message.key === 'p1' ? 1 : 0),
        ledger,
        idempotent: true,
        retrier: retrier({ retries: 0 }),
        getConnectionStatus: () => CONNECTION_STATUS.CONNECTED,
        lingerMs: 50,
        maxInFlightRequests: 5,
      });

      // Chunk 0 holds partition 0.
      const chunk0 = producer.send({ topic, messages: [{ key: 'p0', value: 'c0-p0' }] });
      await vi.advanceTimersByTimeAsync(50);
      expect(broker.produce).toHaveBeenCalledTimes(1);

      // Chunk 1 spans {p0, p1}: waits on p0 AND reserves its FIFO slot on p1.
      const chunk1 = producer.send({
        topic,
        messages: [
          { key: 'p0', value: 'c1-p0' },
          { key: 'p1', value: 'c1-p1' },
        ],
      });
      await vi.advanceTimersByTimeAsync(50);
      expect(broker.produce).toHaveBeenCalledTimes(1);

      // Chunk 2 targets only p1 — must NOT overtake Chunk 1 on p1!
      const chunk2 = producer.send({ topic, messages: [{ key: 'p1', value: 'c2-p1' }] });
      await vi.advanceTimersByTimeAsync(50);
      expect(broker.produce).toHaveBeenCalledTimes(1);

      // Finish Chunk 0 -> Chunk 1 dispatches with p0 seq 1 and p1 seq 0.
      pendingResponses[0]?.resolve();
      await expect(chunk0).resolves.toHaveLength(1);
      await vi.waitFor(() => expect(broker.produce).toHaveBeenCalledTimes(2));

      // Finish Chunk 1 -> Chunk 2 dispatches with p1 seq 1.
      pendingResponses[1]?.resolve();
      await expect(chunk1).resolves.toHaveLength(2);
      await vi.waitFor(() => expect(broker.produce).toHaveBeenCalledTimes(3));

      pendingResponses[2]?.resolve();
      await expect(chunk2).resolves.toHaveLength(1);

      const p1Dispatches = broker.produce.mock.calls
        .flatMap((call) => {
          const req = call[0] as {
            topicData: {
              partitions: { partition: number; firstSequence?: number; messages: { value: unknown }[] }[];
            }[];
          };
          return req.topicData[0]?.partitions.filter(({ partition }) => partition === 1) ?? [];
        })
        .map(({ firstSequence, messages }) => ({ seq: firstSequence, values: messages.map(({ value }) => value) }));

      expect(p1Dispatches).toEqual([
        { seq: 0, values: ['c1-p1'] },
        { seq: 1, values: ['c2-p1'] },
      ]);
    });

    it('keeps per-partition idempotent order when an earlier multi-topic flush awaits metadata for a new topic', async () => {
      vi.useFakeTimers();
      const loadedTopics = new Set<string>(['t1']);
      let finishLoadingT2: () => void = () => {};
      const broker = fakeBroker(1);
      broker.produce.mockImplementation(
        (request: { topicData: { topic: string; partitions: { partition: number }[] }[] }) =>
          Promise.resolve({
            throttleTime: 0,
            clientSideThrottleTime: 0,
            topics: request.topicData.map(({ topic: topicName, partitions }) => ({
              topicName,
              partitions: partitions.map(({ partition }) => ({
                partition,
                errorCode: 0,
                baseOffset: 0n,
                logAppendTime: -1n,
                logStartOffset: 0n,
              })),
            })),
          }),
      );
      const cluster = fakeCluster(broker);
      cluster.hasLoadedTargetTopics.mockImplementation((topics: readonly string[]) =>
        topics.every((name) => loadedTopics.has(name)),
      );
      cluster.needsMetadataRefresh.mockReturnValue(false);
      cluster.addMultipleTargetTopics.mockImplementation(
        (topics: readonly string[]) =>
          new Promise<void>((resolve) => {
            finishLoadingT2 = () => {
              for (const name of topics) loadedTopics.add(name);
              resolve();
            };
          }),
      );

      const ledger = await idempotentLedger();
      const producer = createMessageProducer({
        logger: silentLogger,
        cluster: cluster as unknown as Cluster,
        partitioner: () => 0,
        ledger,
        idempotent: true,
        retrier: retrier({ retries: 0 }),
        getConnectionStatus: () => CONNECTION_STATUS.CONNECTED,
        lingerMs: 50,
        maxInFlightRequests: 5,
      });

      // Flush A touches {t1, t2} where t2 is unloaded, so it suspends in addMultipleTargetTopics.
      const flushA = producer.sendBatch({
        topicMessages: [
          { topic: 't1', messages: [{ value: 'a1' }] },
          { topic: 't2', messages: [{ value: 'a2' }] },
        ],
      });
      await vi.advanceTimersByTimeAsync(50);
      expect(broker.produce).not.toHaveBeenCalled();

      // Flush B touches only {t1} (already loaded), yet must not overtake Flush A on t1.
      const flushB = producer.send({ topic: 't1', messages: [{ value: 'b1' }] });
      await vi.advanceTimersByTimeAsync(50);
      expect(broker.produce).not.toHaveBeenCalled();

      // Once t2 finishes loading, Flush A acquires t1's gate first (seq 0), then Flush B gets seq 1.
      finishLoadingT2();
      await Promise.all([flushA, flushB]);

      const t1Calls = broker.produce.mock.calls.map((call) => {
        const req = call[0] as {
          topicData: { topic: string; partitions: { firstSequence?: number; messages: { value: unknown }[] }[] }[];
        };
        const t1 = req.topicData.find((entry) => entry.topic === 't1');
        return {
          seq: t1?.partitions[0]?.firstSequence,
          values: t1?.partitions[0]?.messages.map(({ value }) => value),
        };
      });
      expect(t1Calls).toEqual([
        { seq: 0, values: ['a1'] },
        { seq: 1, values: ['b1'] },
      ]);
    });

    it('keeps per-partition order across KafkaMetadataNotLoaded retries without blocking disjoint topics', async () => {
      vi.useFakeTimers();
      let t2MetadataReady = false;
      const broker = fakeBroker(1);
      broker.produce.mockImplementation(
        (request: { topicData: { topic: string; partitions: { partition: number }[] }[] }) =>
          Promise.resolve({
            throttleTime: 0,
            clientSideThrottleTime: 0,
            topics: request.topicData.map(({ topic: topicName, partitions }) => ({
              topicName,
              partitions: partitions.map(({ partition }) => ({
                partition,
                errorCode: 0,
                baseOffset: 0n,
                logAppendTime: -1n,
                logStartOffset: 0n,
              })),
            })),
          }),
      );
      const cluster = fakeCluster(broker);
      cluster.hasLoadedTargetTopics.mockReturnValue(true);
      cluster.needsMetadataRefresh.mockReturnValue(false);
      cluster.findTopicPartitionMetadata.mockImplementation((name: string) =>
        name === 't2' && !t2MetadataReady ? [] : [fakePartitionMetadata()],
      );
      cluster.refreshStaleMetadata.mockImplementation(() => {
        t2MetadataReady = true;
        return Promise.resolve();
      });

      const ledger = await idempotentLedger();
      const producer = createMessageProducer({
        logger: silentLogger,
        cluster: cluster as unknown as Cluster,
        partitioner: () => 0,
        ledger,
        idempotent: true,
        retrier: retrier({ retries: 3, initialRetryTime: 100, maxRetryTime: 100, factor: 0, multiplier: 1 }),
        getConnectionStatus: () => CONNECTION_STATUS.CONNECTED,
        lingerMs: 20,
        maxInFlightRequests: 5,
      });

      // Flush A hits KafkaMetadataNotLoaded on t2 and schedules a 100ms retry.
      const flushA = producer.sendBatch({
        topicMessages: [
          { topic: 't1', messages: [{ value: 'a1' }] },
          { topic: 't2', messages: [{ value: 'a2' }] },
        ],
      });
      await vi.advanceTimersByTimeAsync(20);
      expect(broker.produce).not.toHaveBeenCalled();

      // Flush B on overlapping t1 waits behind Flush A; Flush C on disjoint t3 sends immediately.
      const flushB = producer.send({ topic: 't1', messages: [{ value: 'b1' }] });
      await vi.advanceTimersByTimeAsync(20);
      expect(broker.produce).not.toHaveBeenCalled();

      const flushC = producer.send({ topic: 't3', messages: [{ value: 'c1' }] });
      await vi.advanceTimersByTimeAsync(20);
      await expect(flushC).resolves.toHaveLength(1);
      expect(broker.produce).toHaveBeenCalledTimes(1);

      // Once Flush A's retry fires, Flush A takes t1 seq 0 and Flush B takes t1 seq 1.
      await vi.advanceTimersByTimeAsync(100);
      await Promise.all([flushA, flushB]);

      const t1Calls = broker.produce.mock.calls
        .map((call) => {
          const req = call[0] as {
            topicData: { topic: string; partitions: { firstSequence?: number; messages: { value: unknown }[] }[] }[];
          };
          return req.topicData.find((entry) => entry.topic === 't1');
        })
        .filter((entry) => entry != null)
        .map((entry) => ({
          seq: entry.partitions[0]?.firstSequence,
          values: entry.partitions[0]?.messages.map(({ value }) => value),
        }));
      expect(t1Calls).toEqual([
        { seq: 0, values: ['a1'] },
        { seq: 1, values: ['b1'] },
      ]);
    });

    it('pipelines linger flushes across distinct partitions inside a transaction and flushes all before settling', async () => {
      vi.useFakeTimers();
      const pendingResponses: (() => void)[] = [];
      const broker = fakeBroker(1);
      broker.produce.mockImplementation(
        (request: { topicData: { partitions: { partition: number }[] }[] }) =>
          new Promise((resolve) => {
            const partition = request.topicData[0]?.partitions[0]?.partition ?? 0;
            pendingResponses.push(() => resolve(fakeProduceResponse(topic, partition)));
          }),
      );
      const cluster = fakeCluster(broker);
      cluster.findTopicPartitionMetadata.mockReturnValue([
        fakePartitionMetadata(),
        { ...fakePartitionMetadata(), partitionId: 1 },
      ]);
      cluster.findLeaderForPartitions.mockImplementation((_topic: string, partitions: number[]) => ({ 1: partitions }));
      const transaction = {
        transactionalId: 'txn-pipelined',
        isTransactionV2Enabled: () => true,
        enrollPartitions: vi.fn((): Promise<void> | undefined => undefined),
        sendFailed: vi.fn(),
      };
      const producer = createMessageProducer({
        logger: silentLogger,
        cluster: cluster as unknown as Cluster,
        partitioner: ({ message }) => (message.key === 'p1' ? 1 : 0),
        ledger: await idempotentLedger(),
        transaction,
        idempotent: true,
        retrier: retrier({ retries: 0 }),
        getConnectionStatus: () => CONNECTION_STATUS.CONNECTED,
        lingerMs: 50,
        maxInFlightRequests: 5,
      });

      const first = producer.send({ topic, messages: [{ key: 'p0', value: 'a' }] });
      await vi.advanceTimersByTimeAsync(50);
      const second = producer.send({ topic, messages: [{ key: 'p1', value: 'b' }] });
      await vi.advanceTimersByTimeAsync(50);
      expect(broker.produce).toHaveBeenCalledTimes(2);

      let flushed = false;
      const flushing = producer.flush().then(() => {
        flushed = true;
      });
      pendingResponses[0]?.();
      await vi.advanceTimersByTimeAsync(0);
      expect(flushed).toBe(false);

      pendingResponses[1]?.();
      await flushing;
      expect(flushed).toBe(true);
      await Promise.all([first, second]);
    });

    it('honors maxInFlightRequests: 1 and null on non-idempotent linger flushes', async () => {
      vi.useFakeTimers();
      const pendingResponses: (() => void)[] = [];
      const broker = fakeBroker(1);
      broker.produce.mockImplementation(
        () =>
          new Promise((resolve) => {
            pendingResponses.push(() => resolve(fakeProduceResponse(topic, 0)));
          }),
      );

      // maxInFlightRequests: 1 serializes flushes strictly.
      const serial = createTestProducer(broker, { lingerMs: 50, maxInFlightRequests: 1 });
      const s1 = serial.send({ topic, messages: [{ value: 'a' }] });
      await vi.advanceTimersByTimeAsync(50);
      const s2 = serial.send({ topic, messages: [{ value: 'b' }] });
      await vi.advanceTimersByTimeAsync(50);
      expect(broker.produce).toHaveBeenCalledTimes(1);

      pendingResponses[0]?.();
      await expect(s1).resolves.toHaveLength(1);
      await vi.advanceTimersByTimeAsync(0);
      expect(broker.produce).toHaveBeenCalledTimes(2);
      pendingResponses[1]?.();
      await expect(s2).resolves.toHaveLength(1);

      // maxInFlightRequests: null uncaps concurrent flushes.
      broker.produce.mockClear();
      pendingResponses.length = 0;
      const uncapped = createTestProducer(broker, { lingerMs: 50, maxInFlightRequests: null });
      const sends: Promise<unknown>[] = [];
      for (let index = 0; index < 7; index++) {
        sends.push(uncapped.send({ topic, messages: [{ value: `m-${index}` }] }));
        await vi.advanceTimersByTimeAsync(50);
      }
      expect(broker.produce).toHaveBeenCalledTimes(7);
      for (const resolve of pendingResponses) resolve();
      await Promise.all(sends);
    });
  });

  describe('same-turn sends with lingerMs 0', () => {
    it('sends calls made in the same turn as one Produce request', async () => {
      const broker = fakeBroker(1);
      const producer = createTestProducer(broker, { lingerMs: 0 });

      const first = producer.send({ topic, messages: [{ value: 'a' }] });
      const second = producer.send({ topic, messages: [{ value: 'b' }] });
      expect(broker.produce).not.toHaveBeenCalled();
      await Promise.all([first, second]);

      expect(broker.produce).toHaveBeenCalledTimes(1);
      expect(producedMessages(broker, 0)).toEqual(['a', 'b']);
    });

    it('sends awaited calls separately, sharing one deadline timer', async () => {
      vi.useFakeTimers();
      const setTimeoutSpy = vi.spyOn(globalThis, 'setTimeout');
      const broker = fakeBroker(1);
      const producer = createTestProducer(broker, { lingerMs: 0, deliveryTimeoutMs: 500 });

      for (const value of ['a', 'b']) {
        const sendPromise = producer.send({ topic, messages: [{ value }] });
        await Promise.resolve();
        expect(vi.getTimerCount()).toBe(1);
        await sendPromise;
      }

      expect(setTimeoutSpy).toHaveBeenCalledOnce();
      expect(broker.produce).toHaveBeenCalledTimes(2);
      expect(producedMessages(broker, 0)).toEqual(['a']);
      expect(producedMessages(broker, 1)).toEqual(['b']);
    });

    it('shares one deadline timer for a shared request and rejects every caller in it at the deadline', async () => {
      vi.useFakeTimers();
      const broker = fakeBroker(1);
      broker.produce.mockImplementation(() => new Promise(() => {}));
      const producer = createTestProducer(broker, { lingerMs: 0, deliveryTimeoutMs: 500 });

      const sends = [
        producer.send({ topic, messages: [{ value: 'a' }] }),
        producer.send({ topic, messages: [{ value: 'b' }] }),
      ];
      // Attach the matchers before the fake timer fires.
      const assertions = sends.map((sendPromise) =>
        expect(sendPromise).rejects.toBeInstanceOf(KafkaDeliveryTimeoutError),
      );
      await vi.advanceTimersByTimeAsync(0);
      expect(broker.produce).toHaveBeenCalledTimes(1);
      expect(vi.getTimerCount()).toBe(1);

      await vi.advanceTimersByTimeAsync(500);
      await Promise.all(assertions);
    });

    it('assigns one sequence range to same-turn calls of an idempotent producer', async () => {
      const broker = fakeBroker(1);
      const ledger = await idempotentLedger();
      const producer = createTestProducer(broker, { lingerMs: 0, ledger, idempotent: true });

      await Promise.all([
        producer.send({ topic, messages: [{ value: 'a' }] }),
        producer.send({ topic, messages: [{ value: 'b' }, { value: 'c' }] }),
      ]);
      await producer.send({ topic, messages: [{ value: 'd' }] });

      expect(sentFirstSequences(broker)).toEqual([0, 3]);
    });

    it('adds the partitions of same-turn transactional calls to the transaction once', async () => {
      const broker = fakeBroker(1);
      const transaction = {
        transactionalId: 'transactional-id',
        isTransactionV2Enabled: () => false,
        enrollPartitions: vi.fn((): Promise<void> | undefined => undefined),
        sendFailed: vi.fn(),
      };
      const producer = createTestProducer(broker, {
        lingerMs: 0,
        ledger: await idempotentLedger(),
        transaction,
        idempotent: true,
      });

      await Promise.all([
        producer.send({ topic, messages: [{ value: 'a' }] }),
        producer.send({ topic, messages: [{ value: 'b' }] }),
      ]);

      expect(broker.produce).toHaveBeenCalledTimes(1);
      expect(broker.produce).toHaveBeenCalledWith(expect.objectContaining({ transactionalId: 'transactional-id' }));
      expect(transaction.enrollPartitions).toHaveBeenCalledTimes(1);
    });

    it.each([
      {
        name: 'merges a later call into the next request while one is in flight',
        isTransactional: false,
        defers: true,
      },
      {
        name: 'sends a later call in a transaction at once while one is in flight',
        isTransactional: true,
        defers: false,
      },
    ])('$name', async ({ isTransactional, defers }) => {
      const setImmediateSpy = vi.spyOn(globalThis, 'setImmediate');
      const broker = fakeBroker(1);
      let answerFirst: () => void = () => {};
      broker.produce.mockReturnValueOnce(
        new Promise((resolve) => (answerFirst = () => resolve(fakeProduceResponse(topic, 0)))),
      );
      const transaction = {
        transactionalId: 'transactional-id',
        isTransactionV2Enabled: () => true,
        enrollPartitions: vi.fn((): Promise<void> | undefined => undefined),
        sendFailed: vi.fn(),
      };
      const producer = createTestProducer(broker, {
        lingerMs: 0,
        ...(isTransactional && { ledger: await idempotentLedger(), transaction, idempotent: true }),
      });

      const first = producer.send({ topic, messages: [{ value: 'a' }] });
      await vi.waitFor(() => expect(broker.produce).toHaveBeenCalledOnce());
      const later = producer.send({ topic, messages: [{ value: 'b' }] });
      await Promise.resolve();

      expect(setImmediateSpy).toHaveBeenCalledTimes(defers ? 1 : 0);
      answerFirst();
      await Promise.all([first, later]);
      expect(broker.produce).toHaveBeenCalledTimes(2);
    });
  });

  describe('deliveryTimeoutMs', () => {
    it('rejects with KafkaDeliveryTimeoutError once the deadline elapses, without waiting out the send', async () => {
      vi.useFakeTimers();
      const broker = fakeBroker(1);
      broker.produce.mockImplementation(() => new Promise(() => {})); // never settles
      const producer = createTestProducer(broker, { deliveryTimeoutMs: 500 });

      const sendPromise = producer.send({ topic, messages: [{ value: 'a' }] });
      // eslint-disable-next-line vitest/valid-expect -- attach the matcher before the fake timer fires
      const assertion = expect(sendPromise).rejects.toBeInstanceOf(KafkaDeliveryTimeoutError);
      await vi.advanceTimersByTimeAsync(500);
      await assertion;
    });

    it('does not reject before the deadline while the produce is still pending', async () => {
      vi.useFakeTimers();
      const broker = fakeBroker(1);
      broker.produce.mockImplementation(() => new Promise(() => {}));
      const producer = createTestProducer(broker, { deliveryTimeoutMs: 500 });

      const sendPromise = producer.send({ topic, messages: [{ value: 'a' }] });
      let settled = false;
      sendPromise.then(
        () => (settled = true),
        () => (settled = true),
      );

      await vi.advanceTimersByTimeAsync(499);
      expect(settled).toBe(false);

      await vi.advanceTimersByTimeAsync(1);
      expect(settled).toBe(true);
      await expect(sendPromise).rejects.toBeInstanceOf(KafkaDeliveryTimeoutError);
    });

    it('rejects while retries are still scheduled, ahead of the retrier giving up on its own', async () => {
      vi.useFakeTimers();
      const broker = fakeBroker(1);
      broker.produce.mockImplementation(() => Promise.reject(new KafkaConnectionError('connection reset')));
      const producer = createTestProducer(broker, {
        retrier: retrier({ retries: 10, initialRetryTime: 1000, maxRetryTime: 1000, factor: 0, multiplier: 1 }),
        deliveryTimeoutMs: 500,
      });

      const sendPromise = producer.send({ topic, messages: [{ value: 'a' }] });
      // eslint-disable-next-line vitest/valid-expect -- attach the matcher before the fake timer fires
      const assertion = expect(sendPromise).rejects.toBeInstanceOf(KafkaDeliveryTimeoutError);
      await vi.advanceTimersByTimeAsync(500);
      await assertion;
      // Only the first attempt had time to run before the deadline beat the retrier to it.
      expect(broker.produce).toHaveBeenCalledTimes(1);
    });

    it('stops retrying and releases the partition gates once the deadline elapses', async () => {
      vi.useFakeTimers();
      const broker = fakeBroker(1);
      broker.produce.mockImplementation(() => Promise.reject(new KafkaConnectionError('connection reset')));
      const producer = createTestProducer(broker, {
        ledger: await idempotentLedger(),
        retrier: retrier({ retries: 10, initialRetryTime: 1000, maxRetryTime: 1000, factor: 0, multiplier: 1 }),
        deliveryTimeoutMs: 500,
      });

      const sendPromise = producer.send({ topic, messages: [{ value: 'a' }] });
      // eslint-disable-next-line vitest/valid-expect -- attach the matcher before the fake timer fires
      const assertion = expect(sendPromise).rejects.toBeInstanceOf(KafkaDeliveryTimeoutError);
      await vi.advanceTimersByTimeAsync(500);
      await assertion;

      // The caller was told the send failed, so it must not keep retrying in the background.
      await vi.advanceTimersByTimeAsync(20_000);
      expect(broker.produce).toHaveBeenCalledTimes(1);

      // A gate still held would keep the next send on the partition waiting until its own deadline.
      broker.produce.mockImplementation(() => Promise.resolve(fakeProduceResponse(topic, 0)));
      const nextSend = producer.send({ topic, messages: [{ value: 'b' }] });
      await vi.advanceTimersByTimeAsync(10);
      await expect(nextSend).resolves.toHaveLength(1);
    });

    describe('without linger', () => {
      it('rejects with KafkaDeliveryTimeoutError once the deadline elapses', async () => {
        vi.useFakeTimers();
        const broker = fakeBroker(1);
        broker.produce.mockImplementation(() => new Promise(() => {}));
        const producer = createTestProducer(broker, { lingerMs: 0, deliveryTimeoutMs: 500 });

        const sendPromise = producer.send({ topic, messages: [{ value: 'a' }] });
        let settled = false;
        sendPromise.then(
          () => (settled = true),
          () => (settled = true),
        );

        await vi.advanceTimersByTimeAsync(499);
        expect(settled).toBe(false);
        await vi.advanceTimersByTimeAsync(1);
        await expect(sendPromise).rejects.toBeInstanceOf(KafkaDeliveryTimeoutError);
      });

      it("keeps one deadline timer across sends, unref'd while no send is pending", async () => {
        vi.useFakeTimers();
        const setTimeoutSpy = vi.spyOn(globalThis, 'setTimeout');
        const broker = fakeBroker(1);
        let respond: (value: unknown) => void = () => {};
        broker.produce.mockImplementation(() => new Promise((resolve) => (respond = resolve)));
        const producer = createTestProducer(broker, { lingerMs: 0, deliveryTimeoutMs: 500 });

        for (const value of ['a', 'b']) {
          const sendPromise = producer.send({ topic, messages: [{ value }] });
          await vi.advanceTimersByTimeAsync(0);
          const deadlineTimer = setTimeoutSpy.mock.results[0]?.value as NodeJS.Timeout;
          expect(deadlineTimer.hasRef()).toBe(true);

          respond(fakeProduceResponse(topic, 0));
          await expect(sendPromise).resolves.toHaveLength(1);
          expect(deadlineTimer.hasRef()).toBe(false);
        }

        expect(broker.produce).toHaveBeenCalledTimes(2);
        expect(setTimeoutSpy).toHaveBeenCalledOnce();
      });

      it('creates no AbortController for a send that never waits', async () => {
        const abortController = vi.spyOn(globalThis, 'AbortController');
        const broker = fakeBroker(1);
        const producer = createTestProducer(broker, { lingerMs: 0, deliveryTimeoutMs: 500 });

        await expect(producer.send({ topic, messages: [{ value: 'a' }] })).resolves.toHaveLength(1);
        expect(abortController).not.toHaveBeenCalled();
      });

      it('stops retrying and releases the partition gates once the deadline elapses', async () => {
        vi.useFakeTimers();
        const broker = fakeBroker(1);
        broker.produce.mockImplementation(() => Promise.reject(new KafkaConnectionError('connection reset')));
        const producer = createTestProducer(broker, {
          ledger: await idempotentLedger(),
          lingerMs: 0,
          retrier: retrier({ retries: 10, initialRetryTime: 1000, maxRetryTime: 1000, factor: 0, multiplier: 1 }),
          deliveryTimeoutMs: 500,
        });

        const sendPromise = producer.send({ topic, messages: [{ value: 'a' }] });
        // eslint-disable-next-line vitest/valid-expect -- attach the matcher before the fake timer fires
        const assertion = expect(sendPromise).rejects.toBeInstanceOf(KafkaDeliveryTimeoutError);
        await vi.advanceTimersByTimeAsync(500);
        await assertion;

        await vi.advanceTimersByTimeAsync(20_000);
        expect(broker.produce).toHaveBeenCalledTimes(1);
        expect(vi.getTimerCount()).toBe(0);

        // A gate still held would keep the next send on the partition waiting until its own deadline.
        broker.produce.mockImplementation(() => Promise.resolve(fakeProduceResponse(topic, 0)));
        const nextSend = producer.send({ topic, messages: [{ value: 'b' }] });
        await vi.advanceTimersByTimeAsync(10);
        await expect(nextSend).resolves.toHaveLength(1);
      });

      it('arms no deadline timer when deliveryTimeoutMs is not positive', async () => {
        vi.useFakeTimers();
        const broker = fakeBroker(1);
        const producer = createTestProducer(broker, { lingerMs: 0, deliveryTimeoutMs: 0 });

        const sendPromise = producer.send({ topic, messages: [{ value: 'a' }] });
        expect(vi.getTimerCount()).toBe(0);
        await expect(sendPromise).resolves.toHaveLength(1);
      });
    });

    it('a non-positive deliveryTimeoutMs disables the deadline', async () => {
      const broker = fakeBroker(1);
      const producer = createTestProducer(broker, { deliveryTimeoutMs: 0 });

      await expect(producer.send({ topic, messages: [{ value: 'a' }] })).resolves.toBeTruthy();
    });

    it('does not reject a send that settles well before the (default) deadline', async () => {
      const broker = fakeBroker(1);
      const producer = createTestProducer(broker);

      await expect(producer.send({ topic, messages: [{ value: 'a' }] })).resolves.toBeTruthy();
    });
  });

  describe('maxRequestSize', () => {
    it('rejects a single record over maxRequestSize immediately, without buffering or dispatching it', async () => {
      const broker = fakeBroker(1);
      const producer = createTestProducer(broker, { lingerMs: 50, maxRequestSize: 10 });

      await expect(producer.send({ topic, messages: [{ value: 'a'.repeat(11) }] })).rejects.toBeInstanceOf(
        KafkaMessageTooLargeError,
      );
      expect(broker.produce).not.toHaveBeenCalled();
    });

    it('rejects a whole call whose combined records exceed maxRequestSize even when no record alone does', async () => {
      const broker = fakeBroker(1);
      const producer = createTestProducer(broker, { maxRequestSize: 10 });

      await expect(
        producer.send({ topic, messages: [{ value: 'abcde' }, { value: 'fghij' }, { value: 'k' }] }),
      ).rejects.toBeInstanceOf(KafkaMessageTooLargeError);
      expect(broker.produce).not.toHaveBeenCalled();
    });

    it('defaults to 1 MiB (1_048_576 bytes)', async () => {
      const broker = fakeBroker(1);
      const producer = createTestProducer(broker);

      await expect(producer.send({ topic, messages: [{ value: 'a'.repeat(1_048_576) }] })).resolves.toBeTruthy();
      await expect(producer.send({ topic, messages: [{ value: 'a'.repeat(1_048_577) }] })).rejects.toBeInstanceOf(
        KafkaMessageTooLargeError,
      );
    });

    it('is configurable', async () => {
      const broker = fakeBroker(1);
      const producer = createTestProducer(broker, { maxRequestSize: 5 });

      await expect(producer.send({ topic, messages: [{ value: 'abcde' }] })).resolves.toBeTruthy();
      await expect(producer.send({ topic, messages: [{ value: 'abcdef' }] })).rejects.toBeInstanceOf(
        KafkaMessageTooLargeError,
      );
    });

    it('counts UTF-8 byte lengths for string fields', async () => {
      const broker = fakeBroker(1);
      const producer = createTestProducer(broker, { maxRequestSize: 5 });

      // 3 UTF-16 code units, 6 UTF-8 bytes.
      await expect(producer.send({ topic, messages: [{ value: 'ééé' }] })).rejects.toBeInstanceOf(
        KafkaMessageTooLargeError,
      );
    });

    it('skips Buffer.byteLength for Buffer fields', async () => {
      const broker = fakeBroker(1);
      const producer = createTestProducer(broker, { maxRequestSize: 5 });

      const spy = vi.spyOn(Buffer, 'byteLength');
      try {
        await expect(
          producer.send({ topic, messages: [{ key: Buffer.from('ab'), value: Buffer.from('cde') }] }),
        ).resolves.toBeTruthy();
        expect(spy).not.toHaveBeenCalled();
      } finally {
        spy.mockRestore();
      }
    });

    it.each([123, { a: 1 }, [1, 2, 3], true])('rejects malformed runtime value %j with TypeError', async (badValue) => {
      const broker = fakeBroker(1);
      const producer = createTestProducer(broker);

      await expect(producer.send({ topic, messages: [{ value: badValue as unknown as string }] })).rejects.toThrow(
        TypeError,
      );
      await expect(
        producer.send({ topic, messages: [{ key: badValue as unknown as string, value: 'ok' }] }),
      ).rejects.toThrow(TypeError);
      expect(broker.produce).not.toHaveBeenCalled();
    });
  });

  describe('hooks', () => {
    it('fires onSend before dispatch and onAck with metadata after a successful send, in registration order', async () => {
      const broker = fakeBroker(1);
      const order: string[] = [];
      const onSendFirst = vi.fn((_event: ProducerSendHookEvent) => {
        order.push('onSend-1');
      });
      const onSendSecond = vi.fn((_event: ProducerSendHookEvent) => {
        order.push('onSend-2');
      });
      const onAckFirst = vi.fn((_event: ProducerAckHookEvent) => {
        order.push('onAck-1');
      });
      const onAckSecond = vi.fn((_event: ProducerAckHookEvent) => {
        order.push('onAck-2');
      });
      const producer = createTestProducer(broker, {
        hooks: { onSend: [onSendFirst, onSendSecond], onAck: [onAckFirst, onAckSecond] },
      });

      const metadata = await producer.send({ topic, messages: [{ value: 'a' }] });

      expect(order).toEqual(['onSend-1', 'onSend-2', 'onAck-1', 'onAck-2']);
      expect(onSendFirst).toHaveBeenCalledWith(
        expect.objectContaining({
          acks: -1,
          topicMessages: [{ topic, messages: [{ value: 'a' }] }],
        }),
      );
      expect(onAckFirst).toHaveBeenCalledWith(expect.objectContaining({ metadata }));
      const ackEvent = onAckFirst.mock.calls[0]?.[0];
      expect(ackEvent?.error).toBeUndefined();
    });

    it('fires onAck with the error, not metadata, when the send fails - and still rejects', async () => {
      const broker = fakeBroker(1);
      const sendError = new KafkaNonRetriableError('boom');
      broker.produce.mockImplementation(() => Promise.reject(sendError));
      const onAck = vi.fn((_event: ProducerAckHookEvent) => undefined);
      const producer = createTestProducer(broker, { hooks: { onAck: [onAck] } });

      await expect(producer.send({ topic, messages: [{ value: 'a' }] })).rejects.toThrow(sendError);

      expect(onAck).toHaveBeenCalledWith(expect.objectContaining({ error: sendError }));
      const event = onAck.mock.calls[0]?.[0];
      expect(event?.metadata).toBeUndefined();
    });

    it('does not fail the send when an onSend or onAck hook throws', async () => {
      const broker = fakeBroker(1);
      const throwingOnSend = vi.fn(() => {
        throw new Error('onSend boom');
      });
      const throwingOnAck = vi.fn(() => {
        throw new Error('onAck boom');
      });
      const producer = createTestProducer(broker, {
        hooks: { onSend: [throwingOnSend], onAck: [throwingOnAck] },
      });

      await expect(producer.send({ topic, messages: [{ value: 'a' }] })).resolves.toBeTruthy();
      expect(throwingOnSend).toHaveBeenCalledTimes(1);
      expect(throwingOnAck).toHaveBeenCalledTimes(1);
    });

    it('does not fail send() when a throwing onAck hook runs on the failure path', async () => {
      const broker = fakeBroker(1);
      const sendError = new KafkaNonRetriableError('boom');
      broker.produce.mockImplementation(() => Promise.reject(sendError));
      const throwingOnAck = vi.fn(() => {
        throw new Error('onAck boom');
      });
      const producer = createTestProducer(broker, { hooks: { onAck: [throwingOnAck] } });

      await expect(producer.send({ topic, messages: [{ value: 'a' }] })).rejects.toThrow(sendError);
      expect(throwingOnAck).toHaveBeenCalledTimes(1);
    });
  });
});
