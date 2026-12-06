import { afterEach, beforeEach, describe, expect } from 'vitest';
import { createConsumer } from '../../../src/consumer/index';
import { createProducer } from '../../../src/producer/index';
import {
  createCluster,
  createTopic,
  newLogger,
  secureRandom,
  waitForConsumerToJoinGroup,
  waitForMessages,
  testIfKafkaAtLeast_0_11,
} from '../../helpers/index';

describe('producer.idempotent', () => {
  let topicName: string;
  let producer: ReturnType<typeof createProducer> | undefined;
  let consumer: ReturnType<typeof createConsumer> | undefined;

  beforeEach(async () => {
    topicName = `test-topic-${secureRandom()}`;
    await createTopic({ topic: topicName, partitions: 1 });
    producer = createProducer({ cluster: createCluster(), logger: newLogger(), idempotent: true });
    consumer = createConsumer({
      cluster: createCluster(),
      groupId: `group-${secureRandom()}`,
      maxWaitTimeInMs: 100,
      logger: newLogger(),
    });
    await producer.connect();
    await consumer.connect();
    await consumer.subscribe({ topic: topicName, fromBeginning: true });
  });

  afterEach(async () => {
    await consumer?.disconnect();
    await producer?.disconnect();
  });

  testIfKafkaAtLeast_0_11('writes sequential messages once and in order', async () => {
    expect(producer!.isIdempotent()).toBe(true);
    const messages = Array.from({ length: 4 }, (_, i) => ({ key: `k-${i}`, value: `${i}` }));
    for (const message of messages) {
      await producer!.send({ acks: -1, topic: topicName, messages: [message] });
    }

    const consumed: { message: { value: Buffer | null } }[] = [];
    const join = waitForConsumerToJoinGroup(consumer!);
    await consumer!.run({
      eachMessage: async (event) => {
        consumed.push(event);
      },
    });
    await join;
    await waitForMessages(consumed, { number: messages.length });
    expect(consumed.map((c) => c.message.value?.toString())).toEqual(['0', '1', '2', '3']);
  });

  testIfKafkaAtLeast_0_11('writes same-turn sends at lingerMs 0 once and in order', async () => {
    await producer!.disconnect();
    producer = createProducer({ cluster: createCluster(), logger: newLogger(), idempotent: true, lingerMs: 0 });
    await producer.connect();

    const values = ['0', '1', '2', '3'];
    const results = await Promise.all(
      values.map((value) => producer!.send({ acks: -1, topic: topicName, messages: [{ key: `k-${value}`, value }] })),
    );
    expect(results.map(([metadata]) => metadata?.baseOffset)).toEqual([0n, 0n, 0n, 0n]);

    const consumed: { message: { value: Buffer | null } }[] = [];
    const join = waitForConsumerToJoinGroup(consumer!);
    await consumer!.run({
      eachMessage: async (event) => {
        consumed.push(event);
      },
    });
    await join;
    await waitForMessages(consumed, { number: values.length });
    expect(consumed.map((c) => c.message.value?.toString())).toEqual(values);
  });

  testIfKafkaAtLeast_0_11('writes lingerMs 0 sends from separate callbacks once and in call order', async () => {
    await producer!.disconnect();
    producer = createProducer({ cluster: createCluster(), logger: newLogger(), idempotent: true, lingerMs: 0 });
    await producer.connect();

    // Several rounds of separate timer callbacks, so later calls arrive while a request is in flight.
    const sendCount = 40;
    const callOrder: string[] = [];
    const sends: Promise<unknown>[] = [];
    await new Promise<void>((resolve) => {
      for (let index = 0; index < sendCount; index++) {
        setTimeout(() => {
          const value = `${index}`;
          callOrder.push(value);
          sends.push(producer!.send({ acks: -1, topic: topicName, messages: [{ key: 'k', value }] }));
          if (sends.length === sendCount) resolve();
        }, index % 4);
      }
    });
    await Promise.all(sends);

    const consumed: { message: { value: Buffer | null } }[] = [];
    const join = waitForConsumerToJoinGroup(consumer!);
    await consumer!.run({
      eachMessage: async (event) => {
        consumed.push(event);
      },
    });
    await join;
    await waitForMessages(consumed, { number: callOrder.length });
    expect(consumed.map((c) => c.message.value?.toString())).toEqual(callOrder);
  });
});
