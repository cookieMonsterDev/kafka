import { afterEach, beforeEach, describe, expect, it } from 'vitest';
import { createAdmin } from '../../../src/admin/index';
import { createConsumer } from '../../../src/consumer/index';
import { createProducer } from '../../../src/producer/index';
import { KafkaNonRetriableError } from '../../../src/errors';
import {
  createCluster,
  createModPartitioner,
  createTopic,
  generateMessages,
  newLogger,
  secureRandom,
  testIfKafkaAtLeast_4_0,
  waitForConsumerToJoinGroup,
  waitForMessages,
} from '../../helpers/index';

describe('consumer.commitOffsets', () => {
  let topicName: string;
  let groupId: string;
  let producer: ReturnType<typeof createProducer> | undefined;
  let consumer: ReturnType<typeof createConsumer> | undefined;
  let admin: ReturnType<typeof createAdmin> | undefined;

  beforeEach(async () => {
    topicName = `test-topic-${secureRandom()}`;
    groupId = `group-${secureRandom()}`;
    await createTopic({ topic: topicName });
    producer = createProducer({
      cluster: createCluster(),
      createPartitioner: createModPartitioner,
      logger: newLogger(),
    });
    consumer = createConsumer({
      cluster: createCluster(),
      groupId,
      maxWaitTimeInMs: 100,
      logger: newLogger(),
    });
    admin = createAdmin({ cluster: createCluster(), logger: newLogger() });
  });

  afterEach(async () => {
    await consumer?.disconnect();
    await producer?.disconnect();
    await admin?.disconnect();
  });

  it('rejects commit before run', async () => {
    await expect(consumer!.commitOffsets([{ topic: topicName, partition: 0, offset: 1n }])).rejects.toThrow(
      KafkaNonRetriableError,
    );
  });

  it('commits consumed offsets', async () => {
    await consumer!.connect();
    await producer!.connect();
    await admin!.connect();
    await consumer!.subscribe({ topic: topicName, fromBeginning: true });
    const consumed: unknown[] = [];
    const join = waitForConsumerToJoinGroup(consumer!);
    await consumer!.run({
      eachMessage: async (event) => {
        consumed.push(event);
      },
    });
    await join;
    await producer!.send({ acks: 1, topic: topicName, messages: generateMessages({ number: 5 }) });
    await waitForMessages(consumed, { number: 5 });
    await consumer!.commitOffsets([{ topic: topicName, partition: 0, offset: 5n }]);

    const offsets = await admin!.fetchOffsets({ groupId, topics: [topicName] });
    expect(offsets[0]?.partitions[0]?.offset).toBe(5n);
  });

  it('commits offset metadata that fetchOffsets can read back', async () => {
    await consumer!.connect();
    await producer!.connect();
    await admin!.connect();
    await consumer!.subscribe({ topic: topicName, fromBeginning: true });
    const consumed: unknown[] = [];
    const join = waitForConsumerToJoinGroup(consumer!);
    await consumer!.run({
      eachMessage: async (event) => {
        consumed.push(event);
      },
    });
    await join;
    await producer!.send({ acks: 1, topic: topicName, messages: generateMessages({ number: 2 }) });
    await waitForMessages(consumed, { number: 2 });
    await consumer!.commitOffsets([{ topic: topicName, partition: 0, offset: 2n, metadata: 'checkpoint' }]);

    const offsets = await admin!.fetchOffsets({ groupId, topics: [topicName] });
    expect(offsets[0]?.partitions[0]).toEqual(expect.objectContaining({ offset: 2n, metadata: 'checkpoint' }));
  });

  it('coalesces manual commitOffsets() calls with commitLingerMs and flushes on disconnect()', async () => {
    await consumer!.disconnect();
    consumer = createConsumer({
      cluster: createCluster(),
      groupId,
      commitLingerMs: 50,
      maxWaitTimeInMs: 100,
      logger: newLogger(),
    });

    const commitEvents: unknown[] = [];
    consumer.on(consumer.events.COMMIT_OFFSETS, (event) => {
      commitEvents.push(event.payload);
    });

    await consumer.connect();
    await producer!.connect();
    await admin!.connect();
    await consumer.subscribe({ topic: topicName, fromBeginning: true });

    const consumed: unknown[] = [];
    const join = waitForConsumerToJoinGroup(consumer);
    await consumer.run({
      autoCommit: false,
      eachMessage: async (event) => {
        consumed.push(event);
      },
    });
    await join;

    await producer!.send({ acks: 1, topic: topicName, messages: generateMessages({ number: 5 }) });
    await waitForMessages(consumed, { number: 5 });

    // Coalesce multiple manual commits within commitLingerMs into one OffsetCommit with highest offset.
    await Promise.all([
      consumer.commitOffsets([{ topic: topicName, partition: 0, offset: 1n }]),
      consumer.commitOffsets([{ topic: topicName, partition: 0, offset: 3n, metadata: 'mid' }]),
      consumer.commitOffsets([{ topic: topicName, partition: 0, offset: 2n }]),
    ]);

    expect(commitEvents).toHaveLength(1);
    const midOffsets = await admin!.fetchOffsets({ groupId, topics: [topicName] });
    expect(midOffsets[0]?.partitions[0]).toEqual(expect.objectContaining({ offset: 3n, metadata: 'mid' }));

    // A pending commit queued right before disconnect() is flushed before leaving the group.
    const finalCommit = consumer.commitOffsets([{ topic: topicName, partition: 0, offset: 5n, metadata: 'end' }]);
    await consumer.disconnect();
    await finalCommit;

    const finalOffsets = await admin!.fetchOffsets({ groupId, topics: [topicName] });
    expect(finalOffsets[0]?.partitions[0]).toEqual(expect.objectContaining({ offset: 5n, metadata: 'end' }));
  });

  testIfKafkaAtLeast_4_0('coalesces manual commitOffsets() calls under KIP-848 consumer protocol', async () => {
    await consumer!.disconnect();
    consumer = createConsumer({
      cluster: createCluster(),
      groupId,
      groupProtocol: 'consumer',
      commitLingerMs: 50,
      maxWaitTimeInMs: 100,
      logger: newLogger(),
    });

    const commitEvents: unknown[] = [];
    consumer.on(consumer.events.COMMIT_OFFSETS, (event) => {
      commitEvents.push(event.payload);
    });

    await consumer.connect();
    await producer!.connect();
    await admin!.connect();
    await consumer.subscribe({ topic: topicName, fromBeginning: true });

    const consumed: unknown[] = [];
    const join = new Promise<void>((resolve, reject) => {
      const timeoutId = setTimeout(() => reject(new Error('Timeout waiting for consumer-protocol assignment')), 20_000);
      consumer!.on(consumer!.events.GROUP_JOIN, (event) => {
        const assignment = (event.payload as { memberAssignment?: Record<string, number[]> }).memberAssignment ?? {};
        if (Object.values(assignment).flat().length > 0) {
          clearTimeout(timeoutId);
          resolve();
        }
      });
    });
    await consumer.run({
      autoCommit: false,
      eachMessage: async (event) => {
        consumed.push(event);
      },
    });
    await join;

    await producer!.send({ acks: 1, topic: topicName, messages: generateMessages({ number: 4 }) });
    await waitForMessages(consumed, { number: 4 });

    await Promise.all([
      consumer.commitOffsets([{ topic: topicName, partition: 0, offset: 2n }]),
      consumer.commitOffsets([{ topic: topicName, partition: 0, offset: 4n, metadata: 'kip-848' }]),
    ]);

    expect(commitEvents).toHaveLength(1);
    const offsets = await admin!.fetchOffsets({ groupId, topics: [topicName] });
    expect(offsets[0]?.partitions[0]).toEqual(expect.objectContaining({ offset: 4n, metadata: 'kip-848' }));
  });
});
