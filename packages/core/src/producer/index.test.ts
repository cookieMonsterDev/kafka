import { afterEach, describe, expect, it, vi } from 'vitest';
import type { Cluster } from '../cluster/index';
import { KafkaNonRetriableError } from '../errors';
import { InstrumentationEventEmitter } from '../instrumentation/emitter';
import { createLogger, LOG_LEVELS } from '../loggers/index';
import { NETWORK_REQUEST } from '../network/instrumentation-events';
import { API_KEYS } from '../protocol/requests/api-keys';
import { COMPRESSION_TYPES } from '../protocol/compression/index';
import { createErrorFromCode, ERROR_CODES } from '../protocol/error-codes';
import { createProducer } from './index';
import { withSend } from '../broker/test-send';
import { fakeRunCluster } from '../cluster/test-run';

const silentLogger = createLogger({ level: LOG_LEVELS.NOTHING, logCreator: () => () => {} });

function fakeBroker() {
  return withSend({
    nodeId: 1,
    initProducerId: vi.fn().mockResolvedValue({
      producerId: 1000n,
      producerEpoch: 1,
      errorCode: 0,
      throttleTime: 0,
      clientSideThrottleTime: 0,
    }),
  });
}

function fakeCluster(overrides: Partial<Record<string, unknown>> = {}) {
  const broker = fakeBroker();
  const cluster = withSend({
    connect: vi.fn().mockResolvedValue(undefined),
    disconnect: vi.fn().mockResolvedValue(undefined),
    isConnected: vi.fn().mockReturnValue(true),
    refreshMetadataIfNecessary: vi.fn().mockResolvedValue(undefined),
    findControllerBroker: vi.fn().mockResolvedValue(broker),
    findGroupCoordinator: vi.fn().mockResolvedValue(broker),
    markOffsetAsCommitted: vi.fn(),
    clientInstanceId: vi.fn().mockReturnValue(null),
    listTopics: vi.fn().mockResolvedValue([]),
    partitionsFor: vi.fn().mockResolvedValue([]),
    brokerPool: {
      versions: {
        [API_KEYS.Produce]: { minVersion: 0, maxVersion: 7 },
        [API_KEYS.InitProducerId]: { minVersion: 0, maxVersion: 0 },
      },
      finalizedFeatures: {},
    },
    ...overrides,
  });
  // `Cluster.run` resolves the controller and coordinators through the stubs above, so a test can
  // replace them through `overrides`.
  const runCluster = fakeRunCluster({
    controller: () => (cluster as { findControllerBroker: () => Promise<object> }).findControllerBroker(),
    coordinator: (groupId, coordinatorType) =>
      (cluster as { findGroupCoordinator: (options: object) => Promise<object> }).findGroupCoordinator({
        groupId,
        coordinatorType,
      }),
  });
  return Object.assign(cluster, { run: runCluster.run, recover: runCluster.recover });
}

function produceResponse() {
  return {
    throttleTime: 0,
    clientSideThrottleTime: 0,
    topics: [
      {
        topicName: 'topic',
        partitions: [{ partition: 0, errorCode: 0, baseOffset: 0n, logAppendTime: -1n, logStartOffset: 0n }],
      },
    ],
  };
}

/** A cluster whose one broker answers Produce for partition 0 of `topic` through `produce`. */
function produceCluster(produce: ReturnType<typeof vi.fn>) {
  const broker = withSend({ nodeId: 1, produce });
  return fakeCluster({
    addMultipleTargetTopics: vi.fn().mockResolvedValue(undefined),
    hasLoadedTargetTopics: vi.fn().mockReturnValue(false),
    needsMetadataRefresh: vi.fn().mockReturnValue(true),
    connectedBroker: vi.fn().mockReturnValue(undefined),
    refreshMetadata: vi.fn().mockResolvedValue(undefined),
    refreshMetadataIfNecessary: vi.fn().mockResolvedValue(undefined),
    findTopicPartitionMetadata: vi
      .fn()
      .mockReturnValue([
        { partitionErrorCode: 0, partitionId: 0, leader: 1, replicas: [1], isr: [1], offlineReplicas: [] },
      ]),
    findTopicId: vi.fn().mockReturnValue(undefined),
    findLeaderForPartitions: vi.fn().mockReturnValue({ 1: [0] }),
    findBroker: vi.fn().mockResolvedValue(broker),
    onConnectionClosed: vi.fn(() => false),
    targetTopics: new Set<string>(),
    isConnected: vi.fn().mockReturnValue(true),
  });
}

describe('producer', () => {
  afterEach(() => {
    vi.useRealTimers();
  });

  it('throws when the topic is missing', async () => {
    const producer = createProducer({ cluster: fakeCluster() as unknown as Cluster, logger: silentLogger });
    await expect(producer.send({ acks: 1, topic: '', messages: [] })).rejects.toThrow('Invalid topic');
  });

  it('throws when the messages array is missing', async () => {
    const producer = createProducer({ cluster: fakeCluster() as unknown as Cluster, logger: silentLogger });
    await expect(producer.send({ acks: 1, topic: 'topic', messages: null as never })).rejects.toThrow(
      'Invalid messages array [null] for topic "topic"',
    );
  });

  it('throws for a message with a missing value', async () => {
    const producer = createProducer({ cluster: fakeCluster() as unknown as Cluster, logger: silentLogger });
    await expect(producer.send({ acks: 1, topic: 'topic', messages: [{ key: 'k' } as never] })).rejects.toThrow(
      'Invalid message without value for topic "topic"',
    );
  });

  it('throws a non-retriable error when headers are sent to a MessageSet broker', async () => {
    const cluster = fakeCluster({
      brokerPool: { versions: { [API_KEYS.Produce]: { minVersion: 0, maxVersion: 2 } } },
    });
    const producer = createProducer({ cluster: cluster as unknown as Cluster, logger: silentLogger });
    await producer.connect();

    await expect(
      producer.send({
        acks: 1,
        topic: 'topic',
        messages: [{ value: 'v', headers: { h: '1' } }],
      }),
    ).rejects.toEqual(
      new KafkaNonRetriableError('Message headers require Produce API version 3 or higher (Kafka 0.11+)'),
    );
  });

  it('throws a non-retriable error when an idempotent producer connects to a 0.10 broker', async () => {
    const cluster = fakeCluster({
      brokerPool: { versions: { [API_KEYS.Produce]: { minVersion: 0, maxVersion: 2 } } },
    });
    const producer = createProducer({
      cluster: cluster as unknown as Cluster,
      logger: silentLogger,
      idempotent: true,
    });

    await expect(producer.connect()).rejects.toEqual(
      new KafkaNonRetriableError('Idempotent and transactional producers require InitProducerId (Kafka 0.11+)'),
    );
  });

  it('throws a non-retriable error when a transactional producer connects to a 0.10 broker', async () => {
    const cluster = fakeCluster({
      brokerPool: { versions: { [API_KEYS.Produce]: { minVersion: 0, maxVersion: 2 } } },
    });
    const producer = createProducer({
      cluster: cluster as unknown as Cluster,
      logger: silentLogger,
      transactionalId: 'txn-id',
    });

    await expect(producer.connect()).rejects.toEqual(
      new KafkaNonRetriableError('Idempotent and transactional producers require InitProducerId (Kafka 0.11+)'),
    );
  });

  it('throws a non-retriable error when ZSTD is requested but Produce is below v7', async () => {
    const cluster = fakeCluster({
      brokerPool: { versions: { [API_KEYS.Produce]: { minVersion: 0, maxVersion: 6 } } },
    });
    const producer = createProducer({ cluster: cluster as unknown as Cluster, logger: silentLogger });
    await producer.connect();

    await expect(
      producer.send({
        acks: 1,
        topic: 'topic',
        compression: COMPRESSION_TYPES.ZSTD,
        messages: [{ value: 'v' }],
      }),
    ).rejects.toEqual(
      new KafkaNonRetriableError('ZSTD compression requires Produce API version 7 or higher (Kafka 2.1+)'),
    );
  });

  it('throws when sending while disconnected', async () => {
    const producer = createProducer({ cluster: fakeCluster() as unknown as Cluster, logger: silentLogger });
    await expect(producer.send({ topic: 'topic', messages: [{ key: 'key', value: 'value' }] })).rejects.toThrow(
      'The producer is disconnected',
    );
  });

  it('allows a null message value, for tombstones', async () => {
    const cluster = fakeCluster();
    const producer = createProducer({ cluster: cluster as unknown as Cluster, logger: silentLogger });
    await producer.connect();

    // The fake cluster doesn't implement enough of the real send path to succeed end to end, but
    // it fails for an unrelated reason (a missing mock method) - proving the value: null message
    // itself cleared the "Invalid message without value" validation.
    let rejection: unknown;
    try {
      await producer.send({ topic: 'topic', messages: [{ value: null }] });
    } catch (e) {
      rejection = e;
    }

    expect(rejection).toBeInstanceOf(Error);
    expect((rejection as Error).message).not.toMatch(/Invalid message/);
  });

  it('rejects an unknown event name', () => {
    const producer = createProducer({ cluster: fakeCluster() as unknown as Cluster, logger: silentLogger });
    expect(() => producer.on('NON_EXISTENT_EVENT' as never, () => {})).toThrow(
      /Event name should be one of producer\.events\./,
    );
  });

  it('emits connect/disconnect events', async () => {
    const cluster = fakeCluster();
    const producer = createProducer({ cluster: cluster as unknown as Cluster, logger: silentLogger });
    const connectListener = vi.fn();
    const disconnectListener = vi.fn();
    producer.on(producer.events.CONNECT, connectListener);
    producer.on(producer.events.DISCONNECT, disconnectListener);

    await producer.connect();
    expect(connectListener).toHaveBeenCalled();

    await producer.disconnect();
    expect(disconnectListener).toHaveBeenCalled();
  });

  it('forwards network request events, rewriting the event type back to the public name', async () => {
    const emitter = new InstrumentationEventEmitter();
    const cluster = fakeCluster();
    const producer = createProducer({
      cluster: cluster as unknown as Cluster,
      logger: silentLogger,
      instrumentationEmitter: emitter,
    });

    const requestListener = vi.fn();
    producer.on(producer.events.REQUEST, requestListener);

    emitter.emit(NETWORK_REQUEST, { apiName: 'Produce' });

    expect(requestListener).toHaveBeenCalledWith(
      expect.objectContaining({ type: 'producer.network.request', payload: { apiName: 'Produce' } }),
    );
  });

  it('reports itself as idempotent when configured that way', () => {
    const producer = createProducer({
      cluster: fakeCluster() as unknown as Cluster,
      logger: silentLogger,
      idempotent: true,
    });
    expect(producer.isIdempotent()).toBe(true);
  });

  it('is not idempotent by default', () => {
    const producer = createProducer({ cluster: fakeCluster() as unknown as Cluster, logger: silentLogger });
    expect(producer.isIdempotent()).toBe(false);
  });

  it('exposes flush', () => {
    const producer = createProducer({ cluster: fakeCluster() as unknown as Cluster, logger: silentLogger });
    expect(typeof producer.flush).toBe('function');
  });

  it('throws when an idempotent producer disallows retries', () => {
    expect(() =>
      createProducer({
        cluster: fakeCluster() as unknown as Cluster,
        logger: silentLogger,
        idempotent: true,
        retry: { retries: 0 },
      }),
    ).toThrow(new KafkaNonRetriableError('Idempotent producer must allow retries to protect against transient errors'));
  });

  it('only initializes the producer id once for an idempotent producer', async () => {
    const cluster = fakeCluster();
    const producer = createProducer({ cluster: cluster as unknown as Cluster, logger: silentLogger, idempotent: true });

    await producer.connect();
    await producer.connect();

    const broker = (await cluster.findControllerBroker()) as unknown as ReturnType<typeof fakeBroker>;
    expect(broker.initProducerId).toHaveBeenCalledTimes(1);
  });

  it('exposes its namespaced logger', () => {
    const producer = createProducer({ cluster: fakeCluster() as unknown as Cluster, logger: silentLogger });
    expect(producer.logger()).toBeDefined();
  });

  it('rejects connect when the signal is already aborted', async () => {
    const cluster = fakeCluster();
    const producer = createProducer({ cluster: cluster as unknown as Cluster, logger: silentLogger });
    await expect(producer.connect({ signal: AbortSignal.abort() })).rejects.toThrow(/aborted/i);
    expect(cluster.connect).not.toHaveBeenCalled();
  });

  it('disconnects through Symbol.asyncDispose', async () => {
    const cluster = fakeCluster();
    const producer = createProducer({ cluster: cluster as unknown as Cluster, logger: silentLogger });
    await producer[Symbol.asyncDispose]();
    expect(cluster.disconnect).toHaveBeenCalled();
  });

  it('flushes linger-buffered records before disconnect', async () => {
    vi.useFakeTimers();
    const produce = vi.fn().mockResolvedValue(produceResponse());
    const producer = createProducer({
      cluster: produceCluster(produce) as unknown as Cluster,
      logger: silentLogger,
      lingerMs: 10_000,
      createPartitioner: () => () => 0,
    });

    await producer.connect();
    const sendPromise = producer.send({ topic: 'topic', messages: [{ value: 'a' }] });
    await Promise.resolve();
    expect(produce).not.toHaveBeenCalled();

    await producer.disconnect();
    await sendPromise;
    expect(produce).toHaveBeenCalledTimes(1);
  });

  it('sends a lingerMs 0 batch deferred behind an in-flight request before disconnect', async () => {
    let answerFirst: () => void = () => {};
    const produce = vi
      .fn()
      .mockReturnValueOnce(new Promise((resolve) => (answerFirst = () => resolve(produceResponse()))))
      .mockResolvedValue(produceResponse());
    const cluster = produceCluster(produce);
    const producer = createProducer({
      cluster: cluster as unknown as Cluster,
      logger: silentLogger,
      lingerMs: 0,
      createPartitioner: () => () => 0,
    });

    await producer.connect();
    const first = producer.send({ topic: 'topic', messages: [{ value: 'a' }] });
    await vi.waitFor(() => expect(produce).toHaveBeenCalledOnce());
    const deferred = producer.send({ topic: 'topic', messages: [{ value: 'b' }] });

    await producer.disconnect();
    await expect(deferred).resolves.toHaveLength(1);
    expect(produce).toHaveBeenCalledTimes(2);
    expect(produce.mock.invocationCallOrder[1]!).toBeLessThan(cluster.disconnect.mock.invocationCallOrder[0]!);
    answerFirst();
    await first;
  });

  describe('transaction', () => {
    it('requires a transactionalId', async () => {
      const producer = createProducer({ cluster: fakeCluster() as unknown as Cluster, logger: silentLogger });
      await expect(producer.transaction()).rejects.toEqual(
        new KafkaNonRetriableError('Must provide transactional id for transactional producer'),
      );
    });

    it('rejects a second concurrent transaction', async () => {
      const cluster = fakeCluster();
      const producer = createProducer({
        cluster: cluster as unknown as Cluster,
        logger: silentLogger,
        transactionalId: 'txn-id',
      });

      await producer.transaction();
      await expect(producer.transaction()).rejects.toEqual(
        new KafkaNonRetriableError(
          'There is already an ongoing transaction for this producer. Please end the transaction before beginning another.',
        ),
      );
    });

    it('rejects every method once the transaction has ended', async () => {
      const cluster = fakeCluster();
      const producer = createProducer({
        cluster: cluster as unknown as Cluster,
        logger: silentLogger,
        transactionalId: 'txn-id',
      });

      const txn = await producer.transaction();
      expect(txn.isActive()).toBe(true);
      await txn.abort();
      expect(txn.isActive()).toBe(false);

      const ended = new KafkaNonRetriableError('Cannot continue to use transaction once ended');
      await expect(txn.send({ topic: 't', messages: [] })).rejects.toEqual(ended);
      await expect(txn.sendBatch({ topicMessages: [] })).rejects.toEqual(ended);
      await expect(txn.commit()).rejects.toEqual(ended);
      await expect(txn.abort()).rejects.toEqual(ended);
    });

    it('allows a new transaction after the previous one ended', async () => {
      const cluster = fakeCluster();
      const producer = createProducer({
        cluster: cluster as unknown as Cluster,
        logger: silentLogger,
        transactionalId: 'txn-id',
      });

      const first = await producer.transaction();
      await first.commit();

      await expect(producer.transaction()).resolves.toBeTruthy();
    });

    it('lets a commit whose EndTxn failed be retried', async () => {
      const coordinator = withSend({
        ...fakeBroker(),
        addOffsetsToTxn: vi.fn().mockResolvedValue(undefined),
        txnOffsetCommit: vi.fn().mockResolvedValue(undefined),
        endTxn: vi.fn().mockRejectedValueOnce(new Error('connection lost')).mockResolvedValue(undefined),
      });
      const producer = createProducer({
        cluster: fakeCluster(
          withSend({ findGroupCoordinator: vi.fn().mockResolvedValue(coordinator) }),
        ) as unknown as Cluster,
        logger: silentLogger,
        transactionalId: 'txn-id',
      });

      const txn = await producer.transaction();
      await txn.sendOffsets({ consumerGroupId: 'group', topics: [{ topic: 't', partitions: [] }] });
      await expect(txn.commit()).rejects.toThrow('connection lost');
      await expect(txn.send({ topic: 't', messages: [] })).rejects.toThrow('can only be aborted');
      await expect(txn.commit()).resolves.toBeUndefined();

      expect(coordinator.endTxn).toHaveBeenCalledTimes(2);
      await expect(producer.transaction()).resolves.toBeTruthy();
    });

    it('rejects every transaction call with a fenced error once EndTxn is fenced', async () => {
      const coordinator = withSend({
        ...fakeBroker(),
        addOffsetsToTxn: vi.fn().mockResolvedValue(undefined),
        txnOffsetCommit: vi.fn().mockResolvedValue(undefined),
        endTxn: vi
          .fn()
          .mockRejectedValue(createErrorFromCode(ERROR_CODES.find(({ type }) => type === 'PRODUCER_FENCED')!.code)),
      });
      const producer = createProducer({
        cluster: fakeCluster(
          withSend({ findGroupCoordinator: vi.fn().mockResolvedValue(coordinator) }),
        ) as unknown as Cluster,
        logger: silentLogger,
        transactionalId: 'txn-id',
      });

      const txn = await producer.transaction();
      await txn.sendOffsets({ consumerGroupId: 'group', topics: [{ topic: 't', partitions: [] }] });
      await expect(txn.commit()).rejects.toMatchObject({ type: 'PRODUCER_FENCED' });

      const fenced = 'fenced by a newer instance';
      await expect(txn.send({ topic: 't', messages: [] })).rejects.toThrow(fenced);
      await expect(txn.commit()).rejects.toThrow(fenced);
      await expect(txn.abort()).rejects.toThrow(fenced);
      await expect(producer.transaction()).rejects.toThrow(fenced);
    });

    it('commits offsets under transaction version 2 with the epoch EndTxn returned, without InitProducerId', async () => {
      const coordinator = withSend({
        ...fakeBroker(),
        addOffsetsToTxn: vi.fn().mockResolvedValue(undefined),
        txnOffsetCommit: vi.fn().mockResolvedValue(undefined),
        endTxn: vi.fn().mockResolvedValue({ errorCode: 0, producerId: 1000n, producerEpoch: 2 }),
      });
      const cluster = fakeCluster(withSend({ findGroupCoordinator: vi.fn().mockResolvedValue(coordinator) }));
      cluster.brokerPool.finalizedFeatures = { 'transaction.version': 2 };
      const producer = createProducer({
        cluster: cluster as unknown as Cluster,
        logger: silentLogger,
        transactionalId: 'txn-id',
      });
      const offsets = { consumerGroupId: 'group', topics: [{ topic: 't', partitions: [] }] };

      const first = await producer.transaction();
      await first.sendOffsets(offsets);
      await first.commit();
      const second = await producer.transaction();
      await second.sendOffsets(offsets);

      expect(coordinator.addOffsetsToTxn).not.toHaveBeenCalled();
      expect(coordinator.txnOffsetCommit).toHaveBeenLastCalledWith(
        expect.objectContaining({ producerEpoch: 2, isTransactionV2Enabled: true }),
      );
      expect(coordinator.initProducerId).toHaveBeenCalledTimes(1);
    });
  });

  describe('listTopics / partitionsFor', () => {
    it('delegates to the cluster after connecting', async () => {
      const partitions = [{ topic: 'orders', partitionId: 0, leader: 1, replicas: [1], isr: [1], offlineReplicas: [] }];
      const cluster = fakeCluster({
        listTopics: vi.fn().mockResolvedValue(['orders', 'payments']),
        partitionsFor: vi.fn().mockResolvedValue(partitions),
      });
      const producer = createProducer({ cluster: cluster as unknown as Cluster, logger: silentLogger });

      await expect(producer.listTopics()).resolves.toEqual(['orders', 'payments']);
      await expect(producer.partitionsFor('orders')).resolves.toEqual(partitions);
      expect(cluster.connect).toHaveBeenCalled();
      expect(cluster.listTopics).toHaveBeenCalledOnce();
      expect(cluster.partitionsFor).toHaveBeenCalledWith('orders');
    });

    it('exposes clientInstanceId from the cluster', () => {
      const id = Buffer.alloc(16, 4);
      const cluster = fakeCluster({ clientInstanceId: vi.fn().mockReturnValue(id) });
      const producer = createProducer({ cluster: cluster as unknown as Cluster, logger: silentLogger });
      expect(producer.clientInstanceId()).toEqual(id);
    });
  });
});
