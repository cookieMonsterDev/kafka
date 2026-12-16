import { afterEach, beforeEach, describe, expect, it } from 'vitest';
import { createConsumer } from '../../../src/consumer/index';
import type { TopicPartition } from '../../../src/consumer/types';
import { createProducer } from '../../../src/producer/index';
import {
  createCluster,
  createTopic,
  newLogger,
  secureRandom,
  testIfKafkaAtLeast_4_0,
  waitFor,
  waitForConsumerToJoinGroup,
} from '../../helpers/index';

interface Deferred {
  promise: Promise<void>;
  resolve: () => void;
}

function deferred(): Deferred {
  let resolve!: () => void;
  const promise = new Promise<void>((res) => {
    resolve = res;
  });
  return { promise, resolve };
}

describe('consumer.keyConcurrency', () => {
  let topicName: string;
  let groupId: string;
  let producer: ReturnType<typeof createProducer> | undefined;
  let consumer: ReturnType<typeof createConsumer> | undefined;
  let secondConsumer: ReturnType<typeof createConsumer> | undefined;

  beforeEach(async () => {
    topicName = `test-topic-${secureRandom()}`;
    groupId = `group-${secureRandom()}`;
    await createTopic({ topic: topicName, partitions: 1 });
    producer = createProducer({ cluster: createCluster(), logger: newLogger() });
  });

  afterEach(async () => {
    await secondConsumer?.disconnect();
    await consumer?.disconnect();
    await producer?.disconnect();
    secondConsumer = undefined;
    consumer = undefined;
  });

  it('runs distinct keys concurrently within one partition while preserving per-key and null-key offset order', async () => {
    await producer!.connect();

    const keys: Array<string | null> = ['k1', 'k1', 'k2', 'k3', null, 'k2', null, 'k1', 'k3', 'k4', null, 'k4'];
    await producer!.send({
      acks: 1,
      topic: topicName,
      messages: keys.map((key, index) => ({
        key,
        value: `msg-${index}`,
        partition: 0,
      })),
    });

    consumer = createConsumer({
      cluster: createCluster(),
      groupId,
      maxWaitTimeInMs: 50,
      logger: newLogger(),
    });

    let currentInFlight = 0;
    let peakInFlight = 0;
    const perKeyActive = new Map<string, number>();
    let perKeyOverlap = false;
    const perKeyOffsets: Record<string, bigint[]> = {};
    let processedCount = 0;

    await consumer.connect();
    await consumer.subscribe({ topic: topicName, fromBeginning: true });
    const join = waitForConsumerToJoinGroup(consumer);

    await consumer.run({
      keyConcurrency: 4,
      eachMessage: async ({ message }) => {
        const bucket = message.key == null ? '__null__' : message.key.toString('utf8');
        currentInFlight += 1;
        peakInFlight = Math.max(peakInFlight, currentInFlight);

        const activeForKey = (perKeyActive.get(bucket) ?? 0) + 1;
        if (activeForKey > 1) perKeyOverlap = true;
        perKeyActive.set(bucket, activeForKey);

        // Give other keys time to enter concurrently while this key is in flight.
        await new Promise((resolve) => setTimeout(resolve, 40));

        (perKeyOffsets[bucket] ??= []).push(message.offset);
        perKeyActive.set(bucket, activeForKey - 1);
        currentInFlight -= 1;
        processedCount += 1;
      },
    });

    await join;
    await waitFor(() => processedCount === keys.length);

    expect(peakInFlight).toBeGreaterThan(1);
    expect(peakInFlight).toBeLessThanOrEqual(4);
    expect(perKeyOverlap).toBe(false);

    // Every key bucket and null-key bucket must be strictly ascending in offset order.
    for (const offsets of Object.values(perKeyOffsets)) {
      const sorted = [...offsets].sort((a, b) => (a < b ? -1 : a > b ? 1 : 0));
      expect(offsets).toEqual(sorted);
    }

    await waitFor(async () => {
      const [committed] = await consumer!.committed([{ topic: topicName, partition: 0 }]);
      return committed?.offset === BigInt(keys.length);
    });
  });

  it('commits only the contiguous offset below a failing message so a restart redelivers from the failure', async () => {
    await producer!.connect();
    await producer!.send({
      acks: 1,
      topic: topicName,
      messages: [
        { key: 'a', value: '0', partition: 0 },
        { key: 'b', value: '1', partition: 0 },
        { key: 'c', value: '2', partition: 0 },
        { key: 'd', value: '3', partition: 0 },
      ],
    });

    consumer = createConsumer({
      cluster: createCluster(),
      groupId,
      maxWaitTimeInMs: 50,
      retry: { retries: 0 },
      logger: newLogger(),
    });

    let crashed = false;
    consumer.on(consumer.events.CRASH, () => {
      crashed = true;
    });

    await consumer.connect();
    await consumer.subscribe({ topic: topicName, fromBeginning: true });
    const join = waitForConsumerToJoinGroup(consumer);

    await consumer.run({
      keyConcurrency: 4,
      eachMessage: async ({ message }) => {
        if (message.offset === 0n) {
          await new Promise((resolve) => setTimeout(resolve, 40));
          return;
        }
        if (message.offset === 1n) {
          await new Promise((resolve) => setTimeout(resolve, 10));
          throw new Error('fail-offset-1');
        }
        // Offsets 2 and 3 succeed faster than offset 0, but must not advance the committed offset past 1n.
      },
    });

    await join;
    await waitFor(() => crashed);
    await consumer.disconnect();

    const [committed] = await consumer.committed([{ topic: topicName, partition: 0 }]);
    expect(committed?.offset).toBe(1n);

    // A fresh consumer in the same group must resume at offset 1n (at-least-once).
    secondConsumer = createConsumer({
      cluster: createCluster(),
      groupId,
      maxWaitTimeInMs: 50,
      logger: newLogger(),
    });
    const resumedOffsets: bigint[] = [];
    await secondConsumer.connect();
    await secondConsumer.subscribe({ topic: topicName, fromBeginning: true });
    const secondJoin = waitForConsumerToJoinGroup(secondConsumer);
    await secondConsumer.run({
      keyConcurrency: 2,
      eachMessage: async ({ message }) => {
        resumedOffsets.push(message.offset);
      },
    });
    await secondJoin;
    await waitFor(() => resumedOffsets.length === 3);

    expect([...resumedOffsets].sort((a, b) => (a < b ? -1 : a > b ? 1 : 0))).toEqual([1n, 2n, 3n]);
  });

  it('waits for in-flight messages on pause without starting new ones, then resumes and seeks cleanly', async () => {
    await producer!.connect();
    await producer!.send({
      acks: 1,
      topic: topicName,
      messages: [
        { key: 'a', value: '0', partition: 0 },
        { key: 'b', value: '1', partition: 0 },
        { key: 'c', value: '2', partition: 0 },
        { key: 'd', value: '3', partition: 0 },
      ],
    });

    consumer = createConsumer({
      cluster: createCluster(),
      groupId,
      maxWaitTimeInMs: 50,
      logger: newLogger(),
    });

    const gate0 = deferred();
    const gate1 = deferred();
    const startedOffsets: bigint[] = [];
    const completedOffsets: bigint[] = [];
    let resumePartition: (() => void) | undefined;

    await consumer.connect();
    await consumer.subscribe({ topic: topicName, fromBeginning: true });
    const join = waitForConsumerToJoinGroup(consumer);

    await consumer.run({
      keyConcurrency: 2,
      eachMessage: async ({ message, pause }) => {
        startedOffsets.push(message.offset);
        if (message.offset === 0n && !resumePartition) {
          // Wait until offset 1 is also in flight, then pause the partition.
          await gate0.promise;
          resumePartition = pause();
        } else if (message.offset === 1n && !completedOffsets.includes(1n)) {
          await gate1.promise;
        }
        completedOffsets.push(message.offset);
      },
    });

    await join;
    await waitFor(() => startedOffsets.includes(0n) && startedOffsets.includes(1n));

    // Release offset 0 so it pauses the partition while offset 1 is still in flight.
    gate0.resolve();
    await waitFor(() => completedOffsets.includes(0n) && resumePartition !== undefined);

    // Release offset 1 so it drains while paused; offsets 2 and 3 must NOT start while paused.
    gate1.resolve();
    await waitFor(() => completedOffsets.includes(1n));
    await new Promise((resolve) => setTimeout(resolve, 200));
    expect(startedOffsets).toEqual([0n, 1n]);

    // Resuming must deliver offsets 2 and 3 without skipping any offset.
    resumePartition!();
    await waitFor(() => new Set(completedOffsets).size === 4);
    expect([...new Set(completedOffsets)].sort((a, b) => (a < b ? -1 : a > b ? 1 : 0))).toEqual([0n, 1n, 2n, 3n]);

    // Seeking back to 2n must redeliver offsets 2n and 3n.
    const countBeforeSeek = completedOffsets.length;
    consumer.seek({ topic: topicName, partition: 0, offset: 2n });
    await waitFor(() => completedOffsets.length >= countBeforeSeek + 2);
    const afterSeek = completedOffsets.slice(countBeforeSeek).sort((a, b) => (a < b ? -1 : a > b ? 1 : 0));
    expect(afterSeek).toEqual([2n, 3n]);
  });

  it('waits for in-flight messages before classic onPartitionsRevoked during a live rebalance', async () => {
    const twoPartitionTopic = `test-topic-${secureRandom()}`;
    const classicGroup = `group-${secureRandom()}`;
    await createTopic({ topic: twoPartitionTopic, partitions: 2 });

    await producer!.connect();
    await producer!.send({
      acks: 1,
      topic: twoPartitionTopic,
      messages: [
        { key: 'a', value: 'p0-0', partition: 0 },
        { key: 'b', value: 'p0-1', partition: 0 },
        { key: 'a', value: 'p1-0', partition: 1 },
        { key: 'b', value: 'p1-1', partition: 1 },
      ],
    });

    consumer = createConsumer({
      cluster: createCluster(),
      groupId: classicGroup,
      maxWaitTimeInMs: 50,
      heartbeatInterval: 200,
      sessionTimeout: 10_000,
      rebalanceTimeout: 15_000,
      logger: newLogger(),
    });
    secondConsumer = createConsumer({
      cluster: createCluster(),
      groupId: classicGroup,
      maxWaitTimeInMs: 50,
      heartbeatInterval: 200,
      sessionTimeout: 10_000,
      rebalanceTimeout: 15_000,
      logger: newLogger(),
    });

    const hold = deferred();
    let inFlight = 0;
    let started = 0;
    let sawInFlightDuringRevoke = false;
    const revokedPartitions: TopicPartition[] = [];

    await consumer.connect();
    await consumer.subscribe({ topic: twoPartitionTopic, fromBeginning: true });
    const firstJoin = waitForConsumerToJoinGroup(consumer, { label: 'first' });

    await consumer.run({
      partitionsConsumedConcurrently: 2,
      keyConcurrency: 2,
      onPartitionsRevoked: (revoked) => {
        revokedPartitions.push(...revoked);
        if (inFlight > 0) {
          sawInFlightDuringRevoke = true;
        }
      },
      eachMessage: async () => {
        started += 1;
        inFlight += 1;
        await hold.promise;
        inFlight -= 1;
      },
    });

    await firstJoin;
    await waitFor(() => started >= 4);

    // Join a second member while all 4 handlers on consumer 1 are held in flight.
    // Under the classic protocol, secondConsumer.run() blocks in JoinGroup until consumer 1
    // finishes its in-flight handlers and rejoins, so start it without awaiting first.
    await secondConsumer.connect();
    await secondConsumer.subscribe({ topic: twoPartitionTopic, fromBeginning: true });
    const secondJoin = waitForConsumerToJoinGroup(secondConsumer, { label: 'second', maxWait: 20_000 });
    const secondRun = secondConsumer.run({
      keyConcurrency: 2,
      eachMessage: async () => undefined,
    });

    // While handlers are held, consumer 1 cannot revoke yet.
    await new Promise((resolve) => setTimeout(resolve, 400));
    expect(revokedPartitions).toEqual([]);

    // Releasing the handlers lets consumer 1 drain, commit, revoke cleanly, and complete the rebalance.
    hold.resolve();
    await secondRun;
    await secondJoin;
    await waitFor(() => revokedPartitions.length > 0, { maxWait: 20_000 });

    expect(sawInFlightDuringRevoke).toBe(false);
  });

  testIfKafkaAtLeast_4_0(
    'waits for in-flight messages and commits drained offsets before KIP-848 onPartitionsRevoked during a live rebalance',
    async () => {
      const twoPartitionTopic = `test-topic-${secureRandom()}`;
      const kip848Group = `group-${secureRandom()}`;
      await createTopic({ topic: twoPartitionTopic, partitions: 2 });

      await producer!.connect();
      await producer!.send({
        acks: 1,
        topic: twoPartitionTopic,
        messages: [
          { key: 'a', value: 'p0-0', partition: 0 },
          { key: 'b', value: 'p0-1', partition: 0 },
          { key: 'a', value: 'p1-0', partition: 1 },
          { key: 'b', value: 'p1-1', partition: 1 },
        ],
      });

      consumer = createConsumer({
        cluster: createCluster(),
        groupId: kip848Group,
        groupProtocol: 'consumer',
        maxWaitTimeInMs: 50,
        heartbeatInterval: 200,
        logger: newLogger(),
      });
      secondConsumer = createConsumer({
        cluster: createCluster(),
        groupId: kip848Group,
        groupProtocol: 'consumer',
        maxWaitTimeInMs: 50,
        heartbeatInterval: 200,
        logger: newLogger(),
      });

      const hold = deferred();
      const inFlightByPartition = new Map<number, number>();
      let sawInFlightDuringRevoke = false;
      const revokedPartitions: TopicPartition[] = [];
      let startedMessages = 0;

      await consumer.connect();
      await consumer.subscribe({ topic: twoPartitionTopic, fromBeginning: true });
      const firstJoin = waitForConsumerToJoinGroup(consumer, { label: 'first' });

      await consumer.run({
        partitionsConsumedConcurrently: 2,
        keyConcurrency: 2,
        onPartitionsRevoked: (revoked) => {
          for (const tp of revoked) {
            revokedPartitions.push(tp);
            if ((inFlightByPartition.get(tp.partition) ?? 0) > 0) {
              sawInFlightDuringRevoke = true;
            }
          }
        },
        eachMessage: async ({ partition }) => {
          startedMessages += 1;
          inFlightByPartition.set(partition, (inFlightByPartition.get(partition) ?? 0) + 1);
          await hold.promise;
          inFlightByPartition.set(partition, (inFlightByPartition.get(partition) ?? 1) - 1);
        },
      });

      await firstJoin;
      await waitFor(() => startedMessages >= 4);

      // Join a second consumer while all 4 handlers on consumer 1 are held in flight.
      await secondConsumer.connect();
      await secondConsumer.subscribe({ topic: twoPartitionTopic, fromBeginning: true });
      const secondJoin = waitForConsumerToJoinGroup(secondConsumer, { label: 'second', maxWait: 20_000 });
      await secondConsumer.run({
        keyConcurrency: 2,
        eachMessage: async () => undefined,
      });

      // Give the broker time to send the KIP-848 revocation assignment; consumer 1 must NOT invoke
      // onPartitionsRevoked while handlers are still held in flight.
      await new Promise((resolve) => setTimeout(resolve, 600));
      expect(revokedPartitions).toEqual([]);

      // Release the handlers: consumer 1 must drain, commit the revoked partition's offset (2n),
      // invoke onPartitionsRevoked with zero in-flight handlers, and hand off to consumer 2.
      hold.resolve();
      await secondJoin;
      await waitFor(() => revokedPartitions.length > 0, { maxWait: 20_000 });

      expect(sawInFlightDuringRevoke).toBe(false);
      const committed = await consumer.committed(revokedPartitions);
      for (const entry of committed) {
        expect(entry.offset).toBe(2n);
      }
    },
  );
});
