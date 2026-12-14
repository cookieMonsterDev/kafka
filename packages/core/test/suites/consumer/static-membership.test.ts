import { afterEach, beforeEach, describe, expect } from 'vitest';
import { createAdmin } from '../../../src/admin/index';
import { createConsumer } from '../../../src/consumer/index';
import { InstrumentationEventEmitter } from '../../../src/instrumentation/emitter';
import { createProducer } from '../../../src/producer/index';
import type { EachMessagePayload, MemberAssignment, TopicPartition } from '../../../src/consumer/types';
import {
  createCluster,
  createTopic,
  generateMessages,
  newLogger,
  secureRandom,
  testIfKafkaAtLeast_2_4,
  testIfKafkaAtLeast_4_0,
  waitForConsumerToJoinGroup,
  waitForMessages,
} from '../../helpers/index';

interface AssignmentWaiter {
  promise: Promise<MemberAssignment>;
  cancel: () => void;
}

function createAssignmentWaiter(
  consumer: ReturnType<typeof createConsumer>,
  predicate: (assignment: MemberAssignment) => boolean,
  { maxWait = 30_000, label = '' }: { maxWait?: number; label?: string } = {},
): AssignmentWaiter {
  let cleanup = (): void => {};
  const promise = new Promise<MemberAssignment>((resolve, reject) => {
    const timeoutId = setTimeout(() => {
      cleanup();
      reject(new Error(`Timeout ${label}`.trim()));
    }, maxWait);
    const removeJoin = consumer.on(consumer.events.GROUP_JOIN, (event) => {
      const assignment = (event.payload as { memberAssignment?: MemberAssignment }).memberAssignment ?? {};
      if (predicate(assignment)) {
        cleanup();
        resolve(assignment);
      }
    });
    const removeCrash = consumer.on(consumer.events.CRASH, (event) => {
      cleanup();
      reject((event.payload as { error: Error }).error);
    });
    cleanup = () => {
      clearTimeout(timeoutId);
      removeJoin();
      removeCrash();
    };
  });
  return { promise, cancel: cleanup };
}

describe('consumer.staticMembership', () => {
  let groupId: string;
  let groupInstanceId: string;
  let producer: ReturnType<typeof createProducer> | undefined;
  let admin: ReturnType<typeof createAdmin> | undefined;
  let consumer: ReturnType<typeof createConsumer> | undefined;
  let secondConsumer: ReturnType<typeof createConsumer> | undefined;

  function createStaticConsumer(
    instanceId: string,
    overrides: Partial<Parameters<typeof createConsumer>[0]> = {},
  ): ReturnType<typeof createConsumer> {
    const instrumentationEmitter = overrides.instrumentationEmitter ?? undefined;
    return createConsumer({
      cluster: createCluster(instrumentationEmitter ? { instrumentationEmitter } : undefined),
      groupId,
      groupInstanceId: instanceId,
      maxWaitTimeInMs: 100,
      heartbeatInterval: 1_000,
      sessionTimeout: 20_000,
      rebalanceTimeout: 20_000,
      logger: newLogger(),
      ...overrides,
    });
  }

  beforeEach(() => {
    groupId = `group-${secureRandom()}`;
    groupInstanceId = `instance-${secureRandom()}`;
    producer = createProducer({ cluster: createCluster(), logger: newLogger() });
  });

  afterEach(async () => {
    await Promise.allSettled([
      secondConsumer?.disconnect(),
      consumer?.disconnect(),
      producer?.disconnect(),
      admin?.disconnect(),
    ]);
    secondConsumer = undefined;
    consumer = undefined;
    producer = undefined;
    admin = undefined;
  });

  testIfKafkaAtLeast_2_4('rejoins with the same groupInstanceId and resumes consuming', async () => {
    const topicName = `test-topic-${secureRandom()}`;
    await createTopic({ topic: topicName });

    consumer = createStaticConsumer(groupInstanceId, { sessionTimeout: 15_000 });
    await consumer.connect();
    await producer!.connect();
    await consumer.subscribe({ topic: topicName, fromBeginning: true });

    const consumed: EachMessagePayload[] = [];
    const join = waitForConsumerToJoinGroup(consumer);
    await consumer.run({
      eachMessage: async (event) => {
        consumed.push(event);
      },
    });
    await join;

    const described = await consumer.describeGroup();
    expect(described.members).toHaveLength(1);
    expect(described.groupId).toBe(groupId);

    await producer!.send({ acks: 1, topic: topicName, messages: generateMessages({ number: 2 }) });
    await waitForMessages(consumed, { number: 2 });
    await consumer.disconnect();
    consumer = undefined;

    consumer = createStaticConsumer(groupInstanceId, { sessionTimeout: 15_000 });
    await consumer.connect();
    await consumer.subscribe({ topic: topicName });
    const rejoin = waitForConsumerToJoinGroup(consumer, { maxWait: 30_000 });
    await consumer.run({
      eachMessage: async (event) => {
        consumed.push(event);
      },
    });
    await rejoin;
    await producer!.send({ acks: 1, topic: topicName, messages: generateMessages({ number: 2 }) });
    await waitForMessages(consumed, { number: 4 });
    expect(consumed.map((event) => event.message.offset)).toEqual([0n, 1n, 2n, 3n]);
  });

  testIfKafkaAtLeast_2_4(
    'does not send LeaveGroup on disconnect and restarts within sessionTimeout without rebalancing the group',
    async () => {
      const topicName = `test-topic-${secureRandom()}`;
      await createTopic({ topic: topicName, partitions: 2 });
      const leaderInstanceId = `${groupInstanceId}-leader`;
      const followerInstanceId = `${groupInstanceId}-follower`;

      // Start the leader first so the disconnecting static member is a follower: under KIP-345,
      // skipping LeaveGroup keeps the follower's assignment reserved on disconnect AND lets its
      // rejoin reuse that assignment with zero rebalances on the leader.
      secondConsumer = createStaticConsumer(leaderInstanceId);
      await secondConsumer.connect();
      await secondConsumer.subscribe({ topic: topicName, fromBeginning: true });

      const leaderConsumed: EachMessagePayload[] = [];
      let leaderRebalanceAfterSteadyState = 0;
      let steadyState = false;
      const leaderRevokedAfterSteadyState: TopicPartition[] = [];
      const leaderAssignedAfterSteadyState: TopicPartition[] = [];

      const leaderInitialJoin = createAssignmentWaiter(
        secondConsumer,
        (assignment) => (assignment[topicName]?.length ?? 0) === 2,
        { label: 'leader-initial' },
      );
      try {
        await secondConsumer.run({
          onPartitionsRevoked: (partitions) => {
            if (steadyState) leaderRevokedAfterSteadyState.push(...partitions);
          },
          onPartitionsAssigned: (partitions) => {
            if (steadyState) leaderAssignedAfterSteadyState.push(...partitions);
          },
          eachMessage: async (event) => {
            leaderConsumed.push(event);
          },
        });
        await leaderInitialJoin.promise;
      } finally {
        leaderInitialJoin.cancel();
      }

      const followerEmitter = new InstrumentationEventEmitter();
      const followerRequests: string[] = [];
      consumer = createStaticConsumer(followerInstanceId, { instrumentationEmitter: followerEmitter });
      consumer.on(consumer.events.REQUEST, (event) => {
        followerRequests.push((event.payload as { apiName: string }).apiName);
      });

      await consumer.connect();
      await consumer.subscribe({ topic: topicName, fromBeginning: true });

      const leaderSplit = createAssignmentWaiter(
        secondConsumer,
        (assignment) => (assignment[topicName]?.length ?? 0) === 1,
        { label: 'leader-split' },
      );
      const followerJoin = createAssignmentWaiter(
        consumer,
        (assignment) => (assignment[topicName]?.length ?? 0) === 1,
        { label: 'follower-join' },
      );
      const followerConsumed: EachMessagePayload[] = [];
      let leaderAssignment: MemberAssignment;
      let followerAssignment: MemberAssignment;
      try {
        await consumer.run({
          eachMessage: async (event) => {
            followerConsumed.push(event);
          },
        });
        [leaderAssignment, followerAssignment] = await Promise.all([leaderSplit.promise, followerJoin.promise]);
      } finally {
        leaderSplit.cancel();
        followerJoin.cancel();
      }
      const followerPartition = followerAssignment[topicName]![0]!;
      const leaderPartition = leaderAssignment[topicName]![0]!;
      expect(followerPartition).not.toBe(leaderPartition);

      steadyState = true;
      secondConsumer.on(secondConsumer.events.REBALANCING, () => {
        leaderRebalanceAfterSteadyState += 1;
      });
      secondConsumer.on(secondConsumer.events.GROUP_JOIN, () => {
        leaderRebalanceAfterSteadyState += 1;
      });

      await consumer.disconnect();
      consumer = undefined;
      expect(followerRequests).not.toContain('LeaveGroup');

      // While the static follower is disconnected, the coordinator keeps both members in the group.
      const duringDowntime = await secondConsumer.describeGroup();
      expect(duringDowntime.members).toHaveLength(2);

      // Restart the static follower within sessionTimeout.
      consumer = createStaticConsumer(followerInstanceId);
      await consumer.connect();
      await consumer.subscribe({ topic: topicName, fromBeginning: true });
      const followerRejoin = createAssignmentWaiter(
        consumer,
        (assignment) => (assignment[topicName]?.length ?? 0) === 1,
        { label: 'follower-rejoin' },
      );
      let rejoinedAssignment: MemberAssignment;
      try {
        await consumer.run({
          eachMessage: async (event) => {
            followerConsumed.push(event);
          },
        });
        rejoinedAssignment = await followerRejoin.promise;
      } finally {
        followerRejoin.cancel();
      }
      expect(rejoinedAssignment[topicName]).toEqual([followerPartition]);

      // Produce to both partitions so both members consume after the restart.
      await producer!.connect();
      await producer!.send({
        acks: 1,
        topic: topicName,
        messages: [
          { partition: leaderPartition, value: 'for-leader' },
          { partition: followerPartition, value: 'for-follower' },
        ],
      });
      await Promise.all([
        waitForMessages(leaderConsumed, { number: 1 }),
        waitForMessages(followerConsumed, { number: 1 }),
      ]);

      expect(leaderRebalanceAfterSteadyState).toBe(0);
      expect(leaderRevokedAfterSteadyState).toEqual([]);
      expect(leaderAssignedAfterSteadyState).toEqual([]);
    },
  );

  testIfKafkaAtLeast_4_0(
    'retains static membership on disconnect under groupProtocol consumer and restarts without rebalancing other members',
    async () => {
      const topicName = `test-topic-${secureRandom()}`;
      await createTopic({ topic: topicName, partitions: 2 });
      const firstInstanceId = `${groupInstanceId}-1`;
      const secondInstanceId = `${groupInstanceId}-2`;

      admin = createAdmin({ cluster: createCluster(), logger: newLogger() });
      await admin.connect();

      // Under KIP-848, membership expiration is governed by the broker's
      // `group.consumer.session.timeout.ms` (default 45s), not the client's `sessionTimeout`.
      secondConsumer = createStaticConsumer(secondInstanceId, {
        groupProtocol: 'consumer',
        rebalanceTimeout: 15_000,
      });
      await secondConsumer.connect();
      await secondConsumer.subscribe({ topic: topicName, fromBeginning: true });

      const secondConsumed: EachMessagePayload[] = [];
      let steadyState = false;
      const secondRevokedAfterSteadyState: TopicPartition[] = [];
      const secondAssignedAfterSteadyState: TopicPartition[] = [];
      const secondInitialJoin = createAssignmentWaiter(
        secondConsumer,
        (assignment) => (assignment[topicName]?.length ?? 0) === 2,
        { label: 'kip848-second-initial' },
      );
      try {
        await secondConsumer.run({
          onPartitionsRevoked: (partitions) => {
            if (steadyState) secondRevokedAfterSteadyState.push(...partitions);
          },
          onPartitionsAssigned: (partitions) => {
            if (steadyState) secondAssignedAfterSteadyState.push(...partitions);
          },
          eachMessage: async (event) => {
            secondConsumed.push(event);
          },
        });
        await secondInitialJoin.promise;
      } finally {
        secondInitialJoin.cancel();
      }

      consumer = createStaticConsumer(firstInstanceId, {
        groupProtocol: 'consumer',
        rebalanceTimeout: 15_000,
      });
      await consumer.connect();
      await consumer.subscribe({ topic: topicName, fromBeginning: true });

      const secondSplit = createAssignmentWaiter(
        secondConsumer,
        (assignment) => (assignment[topicName]?.length ?? 0) === 1,
        { label: 'kip848-second-split' },
      );
      const firstJoin = createAssignmentWaiter(consumer, (assignment) => (assignment[topicName]?.length ?? 0) === 1, {
        label: 'kip848-first-join',
      });
      const firstConsumed: EachMessagePayload[] = [];
      let secondAssignment: MemberAssignment;
      let firstAssignment: MemberAssignment;
      try {
        await consumer.run({
          eachMessage: async (event) => {
            firstConsumed.push(event);
          },
        });
        [secondAssignment, firstAssignment] = await Promise.all([secondSplit.promise, firstJoin.promise]);
      } finally {
        secondSplit.cancel();
        firstJoin.cancel();
      }
      const firstPartition = firstAssignment[topicName]![0]!;
      const secondPartition = secondAssignment[topicName]![0]!;
      expect(firstPartition).not.toBe(secondPartition);

      steadyState = true;
      let secondJoinsAfterSteadyState = 0;
      secondConsumer.on(secondConsumer.events.GROUP_JOIN, () => {
        secondJoinsAfterSteadyState += 1;
      });

      await consumer.disconnect();
      consumer = undefined;

      // Temporary leave (member epoch -2) keeps the static member registered in the group during
      // downtime; a permanent leave (-1) would remove it from the group immediately.
      const duringDowntime = await admin.describeConsumerGroups([groupId]);
      const instanceIds = duringDowntime.groups[0]?.members.map((member) => member.instanceId).sort();
      expect(instanceIds).toEqual([firstInstanceId, secondInstanceId].sort());

      // Restart the first static member: it regains its partition without the second member ever
      // being reassigned.
      consumer = createStaticConsumer(firstInstanceId, {
        groupProtocol: 'consumer',
        rebalanceTimeout: 15_000,
      });
      await consumer.connect();
      await consumer.subscribe({ topic: topicName, fromBeginning: true });
      const firstRejoin = createAssignmentWaiter(consumer, (assignment) => (assignment[topicName]?.length ?? 0) === 1, {
        label: 'kip848-first-rejoin',
      });
      let rejoinedAssignment: MemberAssignment;
      try {
        await consumer.run({
          eachMessage: async (event) => {
            firstConsumed.push(event);
          },
        });
        rejoinedAssignment = await firstRejoin.promise;
      } finally {
        firstRejoin.cancel();
      }
      expect(rejoinedAssignment[topicName]).toEqual([firstPartition]);

      await producer!.connect();
      await producer!.send({
        acks: 1,
        topic: topicName,
        messages: [
          { partition: secondPartition, value: 'for-second' },
          { partition: firstPartition, value: 'for-first' },
        ],
      });
      await Promise.all([
        waitForMessages(secondConsumed, { number: 1 }),
        waitForMessages(firstConsumed, { number: 1 }),
      ]);

      expect(secondJoinsAfterSteadyState).toBe(0);
      expect(secondRevokedAfterSteadyState).toEqual([]);
      expect(secondAssignedAfterSteadyState).toEqual([]);
    },
  );
});
