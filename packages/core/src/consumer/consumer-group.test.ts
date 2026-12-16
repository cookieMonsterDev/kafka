import net from 'node:net';
import { afterEach, describe, expect, it, vi } from 'vitest';
import { Broker } from '../broker/index';
import type { Cluster } from '../cluster/index';
import { KafkaError, KafkaOffsetOutOfRange, KafkaRequestTimeoutError } from '../errors';
import { InstrumentationEventEmitter } from '../instrumentation/emitter';
import { createLogger, LOG_LEVELS } from '../loggers/index';
import { ConnectionPool } from '../network/connection-pool';
import { createDefaultSocketFactory } from '../network/socket-factory';
import { createErrorFromCode, ERROR_CODES } from '../protocol/error-codes';
import { ISOLATION_LEVEL } from '../protocol/enums/isolation-level';
import { API_KEYS } from '../protocol/requests/api-keys';
import { ConsumerGroupHeartbeat } from '../protocol/requests/consumer-group-heartbeat/index';
import { Fetch } from '../protocol/requests/fetch/index';
import { LeaveGroup } from '../protocol/requests/leave-group/index';
import { MemberAssignment } from './assigner-protocol';
import type { Batch } from './batch';
import { ConsumerGroup, nextAdaptiveMaxBytes, type ConsumerGroupOptions } from './consumer-group';
import { GROUP_JOIN } from './instrumentation-events';
import type { OffsetTracker } from './offset-manager/offset-tracker';
import type { TopicOffsetConfiguration } from './offset-reset';
import type { Assigner } from './types';
import { withSend } from '../broker/test-send';

const silentLogger = createLogger({ level: LOG_LEVELS.NOTHING, logCreator: () => () => {} });

type CommittedOffsetKey = { groupId: string; topic: string; partition: number };

/** The cluster's topic-partition metadata calls, backed by one list (or per-topic lookup). */
function topicPartitionMetadataCalls<T extends { partitionId: number }>(
  partitions: readonly T[] | ((topic: string) => readonly T[]),
): {
  findTopicPartitionMetadata: ReturnType<typeof vi.fn>;
  findTopicPartitionMetadataMap: ReturnType<typeof vi.fn>;
} {
  const read = typeof partitions === 'function' ? partitions : () => partitions;
  return {
    findTopicPartitionMetadata: vi.fn((topic: string) => [...read(topic)]),
    findTopicPartitionMetadataMap: vi.fn((topic: string) => new Map(read(topic).map((p) => [p.partitionId, p]))),
  };
}

/** The cluster's committed-offset calls, backed by one in-memory record. */
function committedOffsetCalls(): Pick<Cluster, 'committedOffset' | 'markOffsetAsCommitted' | 'forgetCommittedOffset'> {
  const offsets = new Map<string, bigint>();
  const key = ({ groupId, topic, partition }: CommittedOffsetKey): string => `${groupId}/${topic}/${partition}`;
  return {
    committedOffset: (partition) => offsets.get(key(partition)),
    markOffsetAsCommitted: ({ offset, ...partition }) => {
      offsets.set(key(partition), offset);
    },
    forgetCommittedOffset: (partition) => {
      offsets.delete(key(partition));
    },
  };
}

/** Sends the group's next heartbeat as if its interval had elapsed. */
async function heartbeatWhenDue(consumerGroup: ConsumerGroup): Promise<void> {
  const now = vi.spyOn(Date, 'now').mockReturnValue(consumerGroup.nextHeartbeatAt);
  try {
    await consumerGroup.heartbeat();
  } finally {
    now.mockRestore();
  }
}

function createGroup(overrides: Partial<ConsumerGroupOptions> = {}): ConsumerGroup {
  return new ConsumerGroup({
    logger: silentLogger,
    topics: ['topic1'],
    topicConfigurations: {},
    cluster: {} as Cluster,
    groupId: 'group',
    assigners: [],
    sessionTimeout: 30_000,
    rebalanceTimeout: 60_000,
    heartbeatInterval: 3_000,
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
    ...overrides,
  });
}

describe('consumer/consumer-group', () => {
  it('delegates uncommittedOffsets to the offset tracker', () => {
    const consumerGroup = createGroup();
    const mockOffsets = { topics: [] };
    const uncommittedOffsets = vi.fn(() => mockOffsets);
    consumerGroup.offsetTracker = { uncommittedOffsets } as unknown as OffsetTracker;

    expect(consumerGroup.uncommittedOffsets()).toStrictEqual(mockOffsets);
    expect(uncommittedOffsets).toHaveBeenCalled();
  });

  it('delegates commitOffsets to the offset tracker', async () => {
    const consumerGroup = createGroup();
    const commitOffsets = vi.fn(async () => undefined);
    consumerGroup.offsetTracker = { commitOffsets } as unknown as OffsetTracker;

    const offsets = { topics: [{ topic: 'topic1', partitions: [{ offset: 0n, partition: 0 }] }] };
    await consumerGroup.commitOffsets(offsets);
    expect(commitOffsets).toHaveBeenCalledTimes(1);
    expect(commitOffsets).toHaveBeenCalledWith(offsets);
  });

  it('settles a cooperative revoke with a second join and sync generation', async () => {
    const firstAssignment = MemberAssignment.encode({
      version: 1,
      assignment: { topic1: [0] },
    });
    const settledAssignment = MemberAssignment.encode({
      version: 1,
      assignment: { topic1: [0, 2] },
    });
    const joinGroup = vi.fn(async () => ({
      generationId: joinGroup.mock.calls.length,
      leaderId: 'other-member',
      memberId: 'member-1',
      members: [],
      groupProtocol: 'cooperative',
    }));
    const syncGroup = vi
      .fn()
      .mockResolvedValueOnce({ memberAssignment: firstAssignment })
      .mockResolvedValueOnce({ memberAssignment: settledAssignment });
    const cluster = withSend({
      findGroupCoordinator: vi.fn(async () => withSend({ joinGroup, syncGroup })),
      findTopicPartitionMetadata: vi.fn(() => [{ partitionId: 0 }, { partitionId: 1 }, { partitionId: 2 }]),
      ...committedOffsetCalls(),
    }) as unknown as Cluster;
    const onAssignment = vi.fn();
    const assigner: Assigner = {
      name: 'cooperative',
      version: 1,
      protocolType: 'cooperative',
      assign: vi.fn(async () => []),
      protocol: vi.fn(() => ({ name: 'cooperative', metadata: Buffer.alloc(0) })),
      onAssignment,
    };
    const consumerGroup = createGroup({ cluster });
    consumerGroup.assigners = [assigner];
    consumerGroup.partitionPipeline.assign([{ topic: 'topic1', partitions: [0, 1] }]);
    const groupJoins: unknown[] = [];
    consumerGroup.instrumentationEmitter.addListener(GROUP_JOIN, (event) => groupJoins.push(event));
    const onPartitionsRevoked = vi.fn();
    const onPartitionsAssigned = vi.fn();
    consumerGroup.onPartitionsRevoked = onPartitionsRevoked;
    consumerGroup.onPartitionsAssigned = onPartitionsAssigned;

    await consumerGroup.joinAndSync();

    expect(joinGroup).toHaveBeenCalledTimes(2);
    expect(syncGroup).toHaveBeenCalledTimes(2);
    expect(onAssignment).toHaveBeenNthCalledWith(1, { topic1: [0] });
    expect(onAssignment).toHaveBeenNthCalledWith(2, { topic1: [0, 2] });
    expect(consumerGroup.assigned()).toEqual([{ topic: 'topic1', partitions: [0, 2] }]);
    expect(groupJoins).toHaveLength(1);

    // Cooperative-sticky incremental rebalance: only the partition actually given up (1) is
    // reported revoked - partition 0, kept across both rounds, is never reported. Only the
    // partition actually gained (2) is reported assigned - it never fires for round 1, where
    // nothing was gained.
    expect(onPartitionsRevoked).toHaveBeenCalledTimes(1);
    expect(onPartitionsRevoked).toHaveBeenCalledWith([{ topic: 'topic1', partition: 1 }]);
    expect(onPartitionsAssigned).toHaveBeenCalledTimes(1);
    expect(onPartitionsAssigned).toHaveBeenCalledWith([{ topic: 'topic1', partition: 2 }]);
  });

  it('keeps eager assignment changes to one join and sync generation', async () => {
    const joinGroup = vi.fn(async () => ({
      generationId: 1,
      leaderId: 'other-member',
      memberId: 'member-1',
      members: [],
      groupProtocol: 'eager',
    }));
    const syncGroup = vi.fn(async () => ({
      memberAssignment: MemberAssignment.encode({
        version: 0,
        assignment: { topic1: [2] },
      }),
    }));
    const cluster = withSend({
      findGroupCoordinator: vi.fn(async () => withSend({ joinGroup, syncGroup })),
      findTopicPartitionMetadata: vi.fn(() => [{ partitionId: 0 }, { partitionId: 1 }, { partitionId: 2 }]),
      ...committedOffsetCalls(),
    }) as unknown as Cluster;
    const assigner: Assigner = {
      name: 'eager',
      version: 0,
      protocolType: 'eager',
      assign: vi.fn(async () => []),
      protocol: vi.fn(() => ({ name: 'eager', metadata: Buffer.alloc(0) })),
    };
    const consumerGroup = createGroup({ cluster });
    consumerGroup.assigners = [assigner];
    consumerGroup.partitionPipeline.assign([{ topic: 'topic1', partitions: [0, 1] }]);
    const callOrder: string[] = [];
    const onPartitionsRevoked = vi.fn(() => {
      callOrder.push('revoked');
    });
    const onPartitionsAssigned = vi.fn(() => {
      callOrder.push('assigned');
    });
    consumerGroup.onPartitionsRevoked = onPartitionsRevoked;
    consumerGroup.onPartitionsAssigned = onPartitionsAssigned;

    await consumerGroup.joinAndSync();

    expect(joinGroup).toHaveBeenCalledTimes(1);
    expect(syncGroup).toHaveBeenCalledTimes(1);
    expect(consumerGroup.assigned()).toEqual([{ topic: 'topic1', partitions: [2] }]);

    // Classic (eager) full rebalance: the entire prior assignment is reported revoked, then the
    // entire new assignment is reported assigned, revoke strictly before assign.
    expect(onPartitionsRevoked).toHaveBeenCalledWith([
      { topic: 'topic1', partition: 0 },
      { topic: 'topic1', partition: 1 },
    ]);
    expect(onPartitionsAssigned).toHaveBeenCalledWith([{ topic: 'topic1', partition: 2 }]);
    expect(callOrder).toEqual(['revoked', 'assigned']);
  });

  it('does not call onPartitionsRevoked on the very first join, but reports the assignment as gained', async () => {
    const joinGroup = vi.fn(async () => ({
      generationId: 1,
      leaderId: 'other-member',
      memberId: 'member-1',
      members: [],
      groupProtocol: 'eager',
    }));
    const syncGroup = vi.fn(async () => ({
      memberAssignment: MemberAssignment.encode({ version: 0, assignment: { topic1: [0] } }),
    }));
    const cluster = withSend({
      findGroupCoordinator: vi.fn(async () => withSend({ joinGroup, syncGroup })),
      findTopicPartitionMetadata: vi.fn(() => [{ partitionId: 0 }]),
      ...committedOffsetCalls(),
    }) as unknown as Cluster;
    const consumerGroup = createGroup({ cluster });
    consumerGroup.assigners = [
      {
        name: 'eager',
        version: 0,
        protocolType: 'eager',
        assign: vi.fn(async () => []),
        protocol: vi.fn(() => ({ name: 'eager', metadata: Buffer.alloc(0) })),
      },
    ];
    const onPartitionsRevoked = vi.fn();
    const onPartitionsAssigned = vi.fn();
    consumerGroup.onPartitionsRevoked = onPartitionsRevoked;
    consumerGroup.onPartitionsAssigned = onPartitionsAssigned;

    await consumerGroup.joinAndSync();

    expect(onPartitionsRevoked).not.toHaveBeenCalled();
    expect(onPartitionsAssigned).toHaveBeenCalledWith([{ topic: 'topic1', partition: 0 }]);
  });

  it('logs and continues past a throwing onPartitionsRevoked/onPartitionsAssigned callback', async () => {
    const joinGroup = vi.fn(async () => ({
      generationId: 1,
      leaderId: 'other-member',
      memberId: 'member-1',
      members: [],
      groupProtocol: 'eager',
    }));
    const syncGroup = vi.fn(async () => ({
      memberAssignment: MemberAssignment.encode({ version: 0, assignment: { topic1: [2] } }),
    }));
    const cluster = withSend({
      findGroupCoordinator: vi.fn(async () => withSend({ joinGroup, syncGroup })),
      findTopicPartitionMetadata: vi.fn(() => [{ partitionId: 0 }, { partitionId: 1 }, { partitionId: 2 }]),
      ...committedOffsetCalls(),
    }) as unknown as Cluster;
    const consumerGroup = createGroup({ cluster });
    consumerGroup.assigners = [
      {
        name: 'eager',
        version: 0,
        protocolType: 'eager',
        assign: vi.fn(async () => []),
        protocol: vi.fn(() => ({ name: 'eager', metadata: Buffer.alloc(0) })),
      },
    ];
    consumerGroup.partitionPipeline.assign([{ topic: 'topic1', partitions: [0, 1] }]);
    consumerGroup.onPartitionsRevoked = vi.fn(() => {
      throw new Error('boom from onPartitionsRevoked');
    });
    const onPartitionsAssigned = vi.fn();
    consumerGroup.onPartitionsAssigned = onPartitionsAssigned;

    // A throwing rebalance listener is logged and swallowed, not propagated: it must not abort a
    // rebalance that would otherwise succeed (same "ordered async, errors isolated" policy this
    // codebase already applies to other user-supplied hooks).
    await expect(consumerGroup.joinAndSync()).resolves.toBeUndefined();
    expect(consumerGroup.assigned()).toEqual([{ topic: 'topic1', partitions: [2] }]);
    expect(onPartitionsAssigned).toHaveBeenCalledWith([{ topic: 'topic1', partition: 2 }]);
  });

  it('fires onPartitionsLost (not onPartitionsRevoked) when the coordinator has already forgotten this member', async () => {
    const joinGroup = vi.fn(async () => {
      throw createErrorFromCode(ERROR_CODES.find((entry) => entry.type === 'UNKNOWN_MEMBER_ID')!.code);
    });
    const cluster = withSend({
      findGroupCoordinator: vi.fn(async () => withSend({ joinGroup })),
      findTopicPartitionMetadata: vi.fn(() => [{ partitionId: 0 }, { partitionId: 1 }]),
      ...committedOffsetCalls(),
    }) as unknown as Cluster;
    const consumerGroup = new ConsumerGroup({
      logger: silentLogger,
      topics: ['topic1'],
      topicConfigurations: {},
      cluster,
      groupId: 'group',
      assigners: [],
      sessionTimeout: 30_000,
      rebalanceTimeout: 60_000,
      heartbeatInterval: 3_000,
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
      retry: { retries: 0 },
    });
    consumerGroup.partitionPipeline.assign([{ topic: 'topic1', partitions: [0, 1] }]);
    const onPartitionsRevoked = vi.fn();
    const onPartitionsLost = vi.fn();
    consumerGroup.onPartitionsRevoked = onPartitionsRevoked;
    consumerGroup.onPartitionsLost = onPartitionsLost;

    await expect(consumerGroup.joinAndSync()).rejects.toThrow();

    expect(onPartitionsRevoked).not.toHaveBeenCalled();
    expect(onPartitionsLost).toHaveBeenCalledTimes(1);
    expect(onPartitionsLost).toHaveBeenCalledWith([
      { topic: 'topic1', partition: 0 },
      { topic: 'topic1', partition: 1 },
    ]);
    // The lost assignment is cleared so a later successful rejoin doesn't also report it revoked.
    expect(consumerGroup.assigned()).toEqual([]);
  });

  it('notifyPartitionsLost is a no-op with nothing assigned', async () => {
    const consumerGroup = createGroup();
    const onPartitionsLost = vi.fn();
    consumerGroup.onPartitionsLost = onPartitionsLost;

    await consumerGroup.notifyPartitionsLost();

    expect(onPartitionsLost).not.toHaveBeenCalled();
  });

  it('uses JoinGroup when groupProtocol is omitted', async () => {
    const joinGroup = vi.fn(async () => ({
      generationId: 1,
      leaderId: 'other-member',
      memberId: 'member-1',
      members: [],
      groupProtocol: 'eager',
    }));
    const syncGroup = vi.fn(async () => ({
      memberAssignment: MemberAssignment.encode({
        version: 0,
        assignment: { topic1: [0] },
      }),
    }));
    const consumerGroupHeartbeat = vi.fn();
    const cluster = withSend({
      findGroupCoordinator: vi.fn(async () => withSend({ joinGroup, syncGroup, consumerGroupHeartbeat })),
      findTopicPartitionMetadata: vi.fn(() => [{ partitionId: 0 }]),
      ...committedOffsetCalls(),
    }) as unknown as Cluster;
    const consumerGroup = createGroup({ cluster });
    consumerGroup.assigners = [
      {
        name: 'eager',
        version: 0,
        protocolType: 'eager',
        assign: vi.fn(async () => []),
        protocol: vi.fn(() => ({ name: 'eager', metadata: Buffer.alloc(0) })),
      },
    ];

    await consumerGroup.joinAndSync();

    expect(joinGroup).toHaveBeenCalled();
    expect(consumerGroupHeartbeat).not.toHaveBeenCalled();
  });

  it('has a classic heartbeat due only between joining and leaving the group', async () => {
    const heartbeat = vi.fn(async () => undefined);
    const leaveGroup = vi.fn(async () => undefined);
    const coordinator = withSend({
      joinGroup: vi.fn(async () => ({
        generationId: 1,
        leaderId: 'other-member',
        memberId: 'member-1',
        members: [],
        groupProtocol: 'eager',
      })),
      syncGroup: vi.fn(async () => ({
        memberAssignment: MemberAssignment.encode({ version: 0, assignment: { topic1: [0] } }),
      })),
      heartbeat,
      leaveGroup,
    });
    const consumerGroup = createGroup({
      cluster: withSend({
        findGroupCoordinator: vi.fn(async () => coordinator),
        findTopicPartitionMetadata: vi.fn(() => [{ partitionId: 0 }]),
        ...committedOffsetCalls(),
        findBroker: vi.fn(),
      }) as unknown as Cluster,
      assigners: [
        {
          name: 'eager',
          version: 0,
          protocolType: 'eager',
          assign: vi.fn(async () => []),
          protocol: vi.fn(() => ({ name: 'eager', metadata: Buffer.alloc(0) })),
        },
      ],
    });
    expect(consumerGroup.nextHeartbeatAt).toBe(Infinity);

    await consumerGroup.joinAndSync();
    expect(consumerGroup.nextHeartbeatAt).toBeLessThanOrEqual(Date.now() + 3_000);

    await heartbeatWhenDue(consumerGroup);
    expect(heartbeat).toHaveBeenCalledExactlyOnceWith(
      expect.objectContaining({ groupId: 'group', memberId: 'member-1', groupGenerationId: 1 }),
    );

    await consumerGroup.leave();
    expect(leaveGroup).toHaveBeenCalledExactlyOnceWith({
      groupId: 'group',
      memberId: 'member-1',
      groupInstanceId: null,
    });
    expect(consumerGroup.memberId).toBeNull();
    expect(consumerGroup.nextHeartbeatAt).toBe(Infinity);
  });

  it('skips LeaveGroup on leave() for a classic static member while still clearing local state and closing fetch sessions', async () => {
    const leaveGroup = vi.fn(async () => undefined);
    const brokerFetch = vi
      .fn()
      .mockResolvedValueOnce({ responses: [], sessionId: 42 })
      .mockResolvedValueOnce({ responses: [], sessionId: 42 });
    const coordinator = withSend({
      joinGroup: vi.fn(async () => ({
        generationId: 1,
        leaderId: 'other-member',
        memberId: 'static-member-1',
        members: [],
        groupProtocol: 'eager',
      })),
      syncGroup: vi.fn(async () => ({
        memberAssignment: MemberAssignment.encode({ version: 0, assignment: { topic1: [0] } }),
      })),
      offsetFetch: vi.fn(async () => ({
        groups: [{ groupId: 'group', topics: [{ topic: 'topic1', partitions: [{ partition: 0, offset: 0n }] }] }],
      })),
      isConnected: () => true,
      leaveGroup,
    });
    const consumerGroup = createGroup({
      groupInstanceId: 'worker-1',
      cluster: withSend({
        findGroupCoordinator: vi.fn(async () => coordinator),
        ...topicPartitionMetadataCalls([{ partitionId: 0, leader: 1 }]),
        findTopicId: vi.fn(() => undefined),
        findBroker: vi.fn(async () => withSend({ fetch: brokerFetch })),
        refreshMetadataIfNecessary: vi.fn(async () => undefined),
        fetchTopicsOffset: vi.fn(async () => [{ topic: 'topic1', partitions: [{ partition: 0, offset: 0n }] }]),
        defaultOffset: vi.fn(() => 0n),
        ...committedOffsetCalls(),
      }) as unknown as Cluster,
      assigners: [
        {
          name: 'eager',
          version: 0,
          protocolType: 'eager',
          assign: vi.fn(async () => []),
          protocol: vi.fn(() => ({ name: 'eager', metadata: Buffer.alloc(0) })),
        },
      ],
    });

    await consumerGroup.joinAndSync();
    await consumerGroup.fetch('1');
    expect(consumerGroup.memberId).toBe('static-member-1');
    expect(consumerGroup.nextHeartbeatAt).not.toBe(Infinity);

    await consumerGroup.leave();

    expect(leaveGroup).not.toHaveBeenCalled();
    expect(consumerGroup.memberId).toBeNull();
    expect(consumerGroup.nextHeartbeatAt).toBe(Infinity);
    expect(brokerFetch).toHaveBeenNthCalledWith(
      2,
      expect.objectContaining({ sessionId: 42, sessionEpoch: -1, topics: [], forgottenTopics: [] }),
    );
  });

  it('sends ConsumerGroupHeartbeat with memberEpoch -1 on leave() for a dynamic consumer-protocol member', async () => {
    const consumerGroupHeartbeat = vi
      .fn()
      .mockResolvedValueOnce({
        memberId: 'dynamic-member',
        memberEpoch: 1,
        heartbeatIntervalMs: 5_000,
        assignment: null,
      })
      .mockResolvedValueOnce({
        memberId: 'dynamic-member',
        memberEpoch: -1,
        heartbeatIntervalMs: 0,
        assignment: null,
      });
    const cluster = withSend({
      findGroupCoordinator: vi.fn(async () => withSend({ consumerGroupHeartbeat })),
      findTopicPartitionMetadata: vi.fn(() => [{ partitionId: 0 }]),
      ...committedOffsetCalls(),
      refreshMetadata: vi.fn(async () => undefined),
      refreshStaleMetadata: vi.fn(async () => undefined),
    }) as unknown as Cluster;
    const consumerGroup = createGroup({ cluster, groupProtocol: 'consumer' });

    await consumerGroup.joinAndSync();
    await consumerGroup.leave();

    expect(consumerGroupHeartbeat).toHaveBeenLastCalledWith({
      groupId: 'group',
      memberId: 'dynamic-member',
      memberEpoch: -1,
      instanceId: null,
    });
    expect(consumerGroup.nextHeartbeatAt).toBe(Infinity);
  });

  it('sends ConsumerGroupHeartbeat with memberEpoch -2 (temporary leave) on leave() for a static consumer-protocol member', async () => {
    const consumerGroupHeartbeat = vi
      .fn()
      .mockResolvedValueOnce({
        memberId: 'static-member',
        memberEpoch: 1,
        heartbeatIntervalMs: 5_000,
        assignment: null,
      })
      .mockResolvedValueOnce({
        memberId: 'static-member',
        memberEpoch: -2,
        heartbeatIntervalMs: 0,
        assignment: null,
      });
    const cluster = withSend({
      findGroupCoordinator: vi.fn(async () => withSend({ consumerGroupHeartbeat })),
      findTopicPartitionMetadata: vi.fn(() => [{ partitionId: 0 }]),
      ...committedOffsetCalls(),
      refreshMetadata: vi.fn(async () => undefined),
      refreshStaleMetadata: vi.fn(async () => undefined),
    }) as unknown as Cluster;
    const consumerGroup = createGroup({ cluster, groupProtocol: 'consumer', groupInstanceId: 'worker-1' });

    await consumerGroup.joinAndSync();
    await consumerGroup.leave();

    expect(consumerGroupHeartbeat).toHaveBeenLastCalledWith({
      groupId: 'group',
      memberId: 'static-member',
      memberEpoch: -2,
      instanceId: 'worker-1',
    });
    expect(consumerGroup.nextHeartbeatAt).toBe(Infinity);
  });

  it('treats an empty groupInstanceId as dynamic consistently across JoinGroup and LeaveGroup', async () => {
    const joinGroup = vi.fn(async () => ({
      generationId: 1,
      leaderId: 'other-member',
      memberId: 'member-1',
      members: [],
      groupProtocol: 'eager',
    }));
    const syncGroup = vi.fn(async () => ({
      memberAssignment: MemberAssignment.encode({ version: 0, assignment: { topic1: [0] } }),
    }));
    const leaveGroup = vi.fn(async () => undefined);
    const coordinator = withSend({ joinGroup, syncGroup, leaveGroup });
    const consumerGroup = createGroup({
      groupInstanceId: '',
      cluster: withSend({
        findGroupCoordinator: vi.fn(async () => coordinator),
        findTopicPartitionMetadata: vi.fn(() => [{ partitionId: 0 }]),
        ...committedOffsetCalls(),
      }) as unknown as Cluster,
      assigners: [
        {
          name: 'eager',
          version: 0,
          protocolType: 'eager',
          assign: vi.fn(async () => []),
          protocol: vi.fn(() => ({ name: 'eager', metadata: Buffer.alloc(0) })),
        },
      ],
    });

    await consumerGroup.joinAndSync();
    await consumerGroup.leave();

    expect(joinGroup).toHaveBeenCalledExactlyOnceWith(expect.objectContaining({ groupInstanceId: null }));
    expect(leaveGroup).toHaveBeenCalledExactlyOnceWith({
      groupId: 'group',
      memberId: 'member-1',
      groupInstanceId: null,
    });
  });

  it('does not send ConsumerGroupHeartbeat on leave() for a static consumer-protocol member that never joined', async () => {
    const consumerGroupHeartbeat = vi.fn().mockRejectedValueOnce(new Error('UNRELEASED_INSTANCE_ID'));
    const cluster = withSend({
      findGroupCoordinator: vi.fn(async () => withSend({ consumerGroupHeartbeat })),
      findTopicPartitionMetadata: vi.fn(() => [{ partitionId: 0 }]),
      ...committedOffsetCalls(),
      refreshMetadata: vi.fn(async () => undefined),
      refreshStaleMetadata: vi.fn(async () => undefined),
    }) as unknown as Cluster;
    const consumerGroup = createGroup({
      cluster,
      groupProtocol: 'consumer',
      groupInstanceId: 'worker-1',
      retry: { retries: 0 },
    });

    await expect(consumerGroup.joinAndSync()).rejects.toThrow('UNRELEASED_INSTANCE_ID');
    await consumerGroup.leave();

    expect(consumerGroupHeartbeat).toHaveBeenCalledTimes(1);
    expect(consumerGroup.nextHeartbeatAt).toBe(Infinity);
  });

  it('joins with ConsumerGroupHeartbeat when groupProtocol is consumer', async () => {
    const topicId = Buffer.from('0123456789abcdef');
    const consumerGroupHeartbeat = vi
      .fn()
      .mockResolvedValueOnce({
        memberId: 'generated-member',
        memberEpoch: 1,
        heartbeatIntervalMs: 5_000,
        assignment: { topicPartitions: [{ topicId, partitions: [0, 1] }] },
      })
      .mockResolvedValueOnce({
        memberId: 'generated-member',
        memberEpoch: 1,
        heartbeatIntervalMs: 5_000,
        assignment: null,
      });
    const joinGroup = vi.fn();
    const cluster = withSend({
      findGroupCoordinator: vi.fn(async () => withSend({ joinGroup, consumerGroupHeartbeat })),
      findTopicPartitionMetadata: vi.fn(() => [{ partitionId: 0 }, { partitionId: 1 }]),
      ...committedOffsetCalls(),
      refreshMetadata: vi.fn(async () => undefined),
      refreshStaleMetadata: vi.fn(async () => undefined),
    }) as unknown as Cluster;
    const consumerGroup = new ConsumerGroup({
      logger: silentLogger,
      topics: ['topic1'],
      topicConfigurations: {},
      cluster,
      groupId: 'group',
      assigners: [],
      sessionTimeout: 30_000,
      rebalanceTimeout: 60_000,
      heartbeatInterval: 3_000,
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
    });

    await consumerGroup.joinAndSync();

    expect(joinGroup).not.toHaveBeenCalled();
    expect(consumerGroupHeartbeat).toHaveBeenCalled();
    expect(consumerGroupHeartbeat.mock.calls[0]?.[0]).toMatchObject({
      groupId: 'group',
      memberEpoch: 0,
      rebalanceTimeoutMs: 60_000,
      subscribedTopicNames: ['topic1'],
      topicPartitions: [],
    });
    expect(consumerGroup.assigned()).toEqual([{ topic: 'topic1', partitions: [0, 1] }]);
    expect(consumerGroup.groupProtocol).toBe('consumer');
    expect(consumerGroupHeartbeat.mock.calls[1]?.[0]).toMatchObject({
      memberEpoch: 1,
      subscribedTopicNames: null,
    });
    expect(consumerGroupHeartbeat.mock.calls[1]?.[0].topicPartitions).toEqual([{ topicId, partitions: [0, 1] }]);
  });

  it('sends serverAssignor on ConsumerGroupHeartbeat when groupRemoteAssignor is set (KIP-848)', async () => {
    const consumerGroupHeartbeat = vi.fn().mockResolvedValueOnce({
      memberId: 'generated-member',
      memberEpoch: 1,
      heartbeatIntervalMs: 5_000,
      assignment: null,
    });
    const cluster = withSend({
      findGroupCoordinator: vi.fn(async () => withSend({ joinGroup: vi.fn(), consumerGroupHeartbeat })),
      findTopicPartitionMetadata: vi.fn(() => [{ partitionId: 0 }]),
      ...committedOffsetCalls(),
      refreshMetadata: vi.fn(async () => undefined),
      refreshStaleMetadata: vi.fn(async () => undefined),
    }) as unknown as Cluster;
    const consumerGroup = new ConsumerGroup({
      logger: silentLogger,
      topics: ['topic1'],
      topicConfigurations: {},
      cluster,
      groupId: 'group',
      assigners: [],
      sessionTimeout: 30_000,
      rebalanceTimeout: 60_000,
      heartbeatInterval: 3_000,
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
      groupRemoteAssignor: 'uniform',
    });

    await consumerGroup.joinAndSync();

    expect(consumerGroup.groupRemoteAssignor).toBe('uniform');
    expect(consumerGroupHeartbeat.mock.calls[0]?.[0]).toMatchObject({ serverAssignor: 'uniform' });
  });

  it('ignores groupRemoteAssignor and subscribedTopicRegex when groupProtocol is classic', () => {
    const entries: { log: { message: string } }[] = [];
    const logger = createLogger({ level: LOG_LEVELS.DEBUG, logCreator: () => (entry) => entries.push(entry) });

    const consumerGroup = new ConsumerGroup({
      logger,
      topics: ['topic1'],
      topicConfigurations: {},
      cluster: {} as Cluster,
      groupId: 'group',
      assigners: [],
      sessionTimeout: 30_000,
      rebalanceTimeout: 60_000,
      heartbeatInterval: 3_000,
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
      groupProtocol: 'classic',
      groupRemoteAssignor: 'uniform',
      subscribedTopicRegex: 'foo.*',
    });

    expect(consumerGroup.groupRemoteAssignor).toBeNull();
    expect(consumerGroup.subscribedTopicRegex).toBeNull();
    expect(entries.some((entry) => entry.log.message.includes('groupRemoteAssignor'))).toBe(true);
    expect(entries.some((entry) => entry.log.message.includes('subscribedTopicRegex'))).toBe(true);
  });

  it('sends subscribedTopicRegex instead of topic names and applies its offset config to regex-matched topics', async () => {
    const topicId = Buffer.from('0123456789abcdef');
    const consumerGroupHeartbeat = vi
      .fn()
      .mockResolvedValueOnce({
        memberId: 'generated-member',
        memberEpoch: 1,
        heartbeatIntervalMs: 5_000,
        assignment: { topicPartitions: [{ topicId, partitions: [0, 1] }] },
      })
      .mockResolvedValueOnce({
        memberId: 'generated-member',
        memberEpoch: 1,
        heartbeatIntervalMs: 5_000,
        assignment: null,
      });
    const consumerGroupDescribe = vi.fn(async () => ({
      groups: [
        {
          groupId: 'group',
          members: [
            {
              memberId: 'generated-member',
              assignment: { topicPartitions: [{ topicId, topicName: 'matched-topic' }] },
              targetAssignment: { topicPartitions: [] },
            },
          ],
        },
      ],
    }));
    const cluster = withSend({
      findGroupCoordinator: vi.fn(async () =>
        withSend({ joinGroup: vi.fn(), consumerGroupHeartbeat, consumerGroupDescribe }),
      ),
      findTopicPartitionMetadata: vi.fn(() => [{ partitionId: 0 }, { partitionId: 1 }]),
      ...committedOffsetCalls(),
      refreshMetadata: vi.fn(async () => undefined),
      refreshStaleMetadata: vi.fn(async () => undefined),
    }) as unknown as Cluster;
    const topicConfigurations: Record<string, TopicOffsetConfiguration> = {};
    const consumerGroup = new ConsumerGroup({
      logger: silentLogger,
      topics: [],
      topicConfigurations,
      cluster,
      groupId: 'group',
      assigners: [],
      sessionTimeout: 30_000,
      rebalanceTimeout: 60_000,
      heartbeatInterval: 3_000,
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
      subscribedTopicRegex: 'matched-.*',
      defaultTopicConfiguration: { autoOffsetReset: 'earliest' },
    });

    await consumerGroup.joinAndSync();

    expect(consumerGroupHeartbeat.mock.calls[0]?.[0]).toMatchObject({
      subscribedTopicNames: [],
      subscribedTopicRegex: 'matched-.*',
    });
    expect(consumerGroup.assigned()).toEqual([{ topic: 'matched-topic', partitions: [0, 1] }]);
    expect(topicConfigurations['matched-topic']).toEqual({ autoOffsetReset: 'earliest' });
  });

  it('resolves a topic id assigned through the pattern when one topic name is subscribed beside it', async () => {
    const namedTopicId = Buffer.alloc(16, 1);
    const matchedTopicId = Buffer.alloc(16, 2);
    const consumerGroupHeartbeat = vi
      .fn()
      .mockResolvedValueOnce({
        memberId: 'member',
        memberEpoch: 1,
        heartbeatIntervalMs: 5_000,
        assignment: {
          topicPartitions: [
            { topicId: matchedTopicId, partitions: [0] },
            { topicId: namedTopicId, partitions: [0] },
          ],
        },
      })
      .mockResolvedValueOnce({ memberId: 'member', memberEpoch: 1, heartbeatIntervalMs: 5_000, assignment: null });
    const consumerGroupDescribe = vi.fn(async () => ({
      groups: [
        {
          groupId: 'group',
          members: [
            {
              memberId: 'member',
              assignment: { topicPartitions: [] },
              targetAssignment: {
                topicPartitions: [
                  { topicId: namedTopicId, topicName: 'a' },
                  { topicId: matchedTopicId, topicName: 'b-1' },
                ],
              },
            },
          ],
        },
      ],
    }));
    const consumerGroup = createGroup({
      topics: ['a'],
      groupProtocol: 'consumer',
      subscribedTopicRegex: 'b-.*',
      cluster: withSend({
        findGroupCoordinator: vi.fn(async () => withSend({ consumerGroupHeartbeat, consumerGroupDescribe })),
        findTopicPartitionMetadata: vi.fn(() => [{ partitionId: 0 }]),
        ...committedOffsetCalls(),
        refreshMetadata: vi.fn(async () => undefined),
        refreshStaleMetadata: vi.fn(async () => undefined),
      }) as unknown as Cluster,
    });

    await consumerGroup.joinAndSync();

    expect(consumerGroup.assigned()).toEqual([
      { topic: 'b-1', partitions: [0] },
      { topic: 'a', partitions: [0] },
    ]);
  });

  it('waits for the broker to accept the rejoin after a fence found outside the join (KIP-848)', async () => {
    const topicId = Buffer.from('0123456789abcdef');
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
      // The rejoin is not accepted on the first heartbeat, so the join has to keep heartbeating.
      .mockResolvedValueOnce(heartbeatResponse(0))
      .mockResolvedValueOnce(heartbeatResponse(3, [1]))
      .mockResolvedValueOnce(heartbeatResponse(3));
    const consumerGroup = createGroup({
      groupProtocol: 'consumer',
      cluster: withSend({
        findGroupCoordinator: vi.fn(async () => withSend({ consumerGroupHeartbeat })),
        findTopicPartitionMetadata: vi.fn(() => [{ partitionId: 0 }, { partitionId: 1 }]),
        ...committedOffsetCalls(),
        refreshMetadata: vi.fn(async () => undefined),
        refreshStaleMetadata: vi.fn(async () => undefined),
      }) as unknown as Cluster,
    });
    const onPartitionsLost = vi.fn();
    consumerGroup.onPartitionsLost = onPartitionsLost;
    await consumerGroup.joinAndSync();

    const fenced = createErrorFromCode(ERROR_CODES.find((entry) => entry.type === 'FENCED_MEMBER_EPOCH')!.code);
    await consumerGroup.recoverRejectedMember(fenced);
    await consumerGroup.joinAndSync();

    expect(onPartitionsLost).toHaveBeenCalledWith([
      { topic: 'topic1', partition: 0 },
      { topic: 'topic1', partition: 1 },
    ]);
    expect(consumerGroupHeartbeat.mock.calls[2]?.[0]).toMatchObject({ memberId: 'member', memberEpoch: 0 });
    expect(consumerGroup.assigned()).toEqual([{ topic: 'topic1', partitions: [1] }]);
    expect(consumerGroup.generationId).toBe(3);
  });

  it('emits GROUP_JOIN when a later heartbeat installs a new assignment', async () => {
    const topicId = Buffer.from('0123456789abcdef');
    const consumerGroupHeartbeat = vi
      .fn()
      .mockResolvedValueOnce({
        memberId: 'generated-member',
        memberEpoch: 1,
        heartbeatIntervalMs: 5_000,
        assignment: { topicPartitions: [{ topicId, partitions: [0, 1] }] },
      })
      .mockResolvedValueOnce({
        memberId: 'generated-member',
        memberEpoch: 1,
        heartbeatIntervalMs: 5_000,
        assignment: null,
      })
      .mockResolvedValueOnce({
        memberId: 'generated-member',
        memberEpoch: 2,
        heartbeatIntervalMs: 5_000,
        assignment: { topicPartitions: [{ topicId, partitions: [0] }] },
      })
      .mockResolvedValueOnce({
        memberId: 'generated-member',
        memberEpoch: 2,
        heartbeatIntervalMs: 5_000,
        assignment: null,
      });
    const cluster = withSend({
      findGroupCoordinator: vi.fn(async () => withSend({ joinGroup: vi.fn(), consumerGroupHeartbeat })),
      findTopicPartitionMetadata: vi.fn(() => [{ partitionId: 0 }, { partitionId: 1 }]),
      ...committedOffsetCalls(),
      refreshMetadata: vi.fn(async () => undefined),
      refreshStaleMetadata: vi.fn(async () => undefined),
    }) as unknown as Cluster;
    const instrumentationEmitter = new InstrumentationEventEmitter();
    const groupJoins: { payload: { memberAssignment: Record<string, number[]> } }[] = [];
    instrumentationEmitter.addListener(GROUP_JOIN, (event) =>
      groupJoins.push(event as { payload: { memberAssignment: Record<string, number[]> } }),
    );
    const consumerGroup = new ConsumerGroup({
      logger: silentLogger,
      topics: ['topic1'],
      topicConfigurations: {},
      cluster,
      groupId: 'group',
      assigners: [],
      sessionTimeout: 30_000,
      rebalanceTimeout: 60_000,
      heartbeatInterval: 3_000,
      maxBytesPerPartition: 1024,
      minBytes: 1,
      maxBytes: 1024,
      maxWaitTimeInMs: 100,
      instrumentationEmitter,
      isolationLevel: ISOLATION_LEVEL.READ_COMMITTED,
      rackId: '',
      metadataMaxAge: 300_000,
      autoCommit: true,
      autoCommitInterval: null,
      autoCommitThreshold: null,
      groupProtocol: 'consumer',
    });
    const onPartitionsRevoked = vi.fn();
    const onPartitionsAssigned = vi.fn();
    consumerGroup.onPartitionsRevoked = onPartitionsRevoked;
    consumerGroup.onPartitionsAssigned = onPartitionsAssigned;

    await consumerGroup.joinAndSync();
    expect(groupJoins).toHaveLength(1);
    // First join: nothing was previously held, so onPartitionsRevoked doesn't fire; the whole
    // initial assignment is reported gained.
    expect(onPartitionsRevoked).not.toHaveBeenCalled();
    expect(onPartitionsAssigned).toHaveBeenCalledWith([
      { topic: 'topic1', partition: 0 },
      { topic: 'topic1', partition: 1 },
    ]);
    onPartitionsAssigned.mockClear();

    await heartbeatWhenDue(consumerGroup);

    expect(groupJoins).toHaveLength(2);
    expect(groupJoins[1]?.payload.memberAssignment).toEqual({ topic1: [0] });
    expect(consumerGroup.assigned()).toEqual([{ topic: 'topic1', partitions: [0] }]);

    // KIP-848 reconciliation is incremental at the wire level: the target assignment shrank from
    // {0,1} to {0}, so only partition 1 is reported revoked and nothing is reported gained.
    expect(onPartitionsRevoked).toHaveBeenCalledWith([{ topic: 'topic1', partition: 1 }]);
    expect(onPartitionsAssigned).not.toHaveBeenCalled();
  });

  it('refreshes the member epoch via an immediate heartbeat on STALE_MEMBER_EPOCH and resends only owned partitions', async () => {
    const topicId = Buffer.from('0123456789abcdef');
    const staleError = createErrorFromCode(ERROR_CODES.find((entry) => entry.type === 'STALE_MEMBER_EPOCH')!.code);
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
      // Triggered immediately by STALE_MEMBER_EPOCH even though heartbeatIntervalMs is 60s away:
      // real KIP-848 two-step revocation keeps epoch 1 while revoking partition 1, then advances
      // to epoch 2 on the ack heartbeat.
      .mockResolvedValueOnce(heartbeatResponse(1, [0]))
      .mockResolvedValueOnce(heartbeatResponse(2));
    const offsetCommit = vi.fn().mockRejectedValueOnce(staleError).mockResolvedValueOnce(undefined);
    const coordinator = withSend({ isConnected: () => true, consumerGroupHeartbeat, offsetCommit });
    const consumerGroup = createGroup({
      groupProtocol: 'consumer',
      cluster: withSend({
        findGroupCoordinator: vi.fn(async () => coordinator),
        findTopicPartitionMetadata: vi.fn(() => [{ partitionId: 0 }, { partitionId: 1 }]),
        findTopicId: vi.fn(() => topicId),
        ...committedOffsetCalls(),
        refreshMetadata: vi.fn(async () => undefined),
        refreshStaleMetadata: vi.fn(async () => undefined),
      }) as unknown as Cluster,
    });

    await consumerGroup.joinAndSync();
    expect(consumerGroupHeartbeat).toHaveBeenCalledTimes(2);

    await consumerGroup.commitOffsets({
      topics: [
        {
          topic: 'topic1',
          partitions: [
            { partition: 0, offset: 5n },
            { partition: 1, offset: 8n },
          ],
        },
      ],
    });

    expect(consumerGroupHeartbeat).toHaveBeenCalledTimes(4);
    expect(offsetCommit).toHaveBeenCalledTimes(2);
    expect(offsetCommit).toHaveBeenNthCalledWith(1, expect.objectContaining({ groupGenerationId: 1 }));
    expect(offsetCommit).toHaveBeenNthCalledWith(
      2,
      expect.objectContaining({
        groupGenerationId: 2,
        topics: [{ topic: 'topic1', topicId, partitions: [{ partition: 0, offset: 5n }] }],
      }),
    );
  });

  it('reuses an already-known newer epoch on STALE_MEMBER_EPOCH without sending another heartbeat', async () => {
    const topicId = Buffer.from('0123456789abcdef');
    const staleError = createErrorFromCode(ERROR_CODES.find((entry) => entry.type === 'STALE_MEMBER_EPOCH')!.code);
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
      .mockResolvedValueOnce(heartbeatResponse(2, [0]))
      .mockResolvedValueOnce(heartbeatResponse(2));
    let rejectFirstCommit!: (error: Error) => void;
    const offsetCommit = vi
      .fn()
      .mockImplementationOnce(
        () =>
          new Promise<void>((_resolve, reject) => {
            rejectFirstCommit = reject;
          }),
      )
      .mockResolvedValueOnce(undefined);
    const coordinator = withSend({ isConnected: () => true, consumerGroupHeartbeat, offsetCommit });
    const consumerGroup = createGroup({
      groupProtocol: 'consumer',
      cluster: withSend({
        findGroupCoordinator: vi.fn(async () => coordinator),
        findTopicPartitionMetadata: vi.fn(() => [{ partitionId: 0 }, { partitionId: 1 }]),
        findTopicId: vi.fn(() => topicId),
        ...committedOffsetCalls(),
        refreshMetadata: vi.fn(async () => undefined),
        refreshStaleMetadata: vi.fn(async () => undefined),
      }) as unknown as Cluster,
    });

    await consumerGroup.joinAndSync();

    // Start commit at epoch 1, let a concurrent heartbeat move epoch to 2 and revoke partition 1,
    // then fail the in-flight commit with STALE_MEMBER_EPOCH.
    const pendingCommit = consumerGroup.commitOffsets({
      topics: [
        {
          topic: 'topic1',
          partitions: [
            { partition: 0, offset: 3n },
            { partition: 1, offset: 4n },
          ],
        },
      ],
    });
    await heartbeatWhenDue(consumerGroup);
    expect(consumerGroup.generationId).toBe(2);
    const heartbeatsBeforeReject = consumerGroupHeartbeat.mock.calls.length;

    rejectFirstCommit(staleError);
    await pendingCommit;

    // No extra heartbeat was sent because epoch 2 was already known.
    expect(consumerGroupHeartbeat).toHaveBeenCalledTimes(heartbeatsBeforeReject);
    expect(offsetCommit).toHaveBeenCalledTimes(2);
    expect(offsetCommit).toHaveBeenNthCalledWith(
      2,
      expect.objectContaining({
        groupGenerationId: 2,
        topics: [{ topic: 'topic1', topicId, partitions: [{ partition: 0, offset: 3n }] }],
      }),
    );
  });

  it('joins an in-flight heartbeat on STALE_MEMBER_EPOCH instead of sending a duplicate heartbeat', async () => {
    const topicId = Buffer.from('0123456789abcdef');
    const staleError = createErrorFromCode(ERROR_CODES.find((entry) => entry.type === 'STALE_MEMBER_EPOCH')!.code);
    const heartbeatResponse = (memberEpoch: number, partitions?: number[]) => ({
      memberId: 'member',
      memberEpoch,
      heartbeatIntervalMs: 5_000,
      assignment: partitions ? { topicPartitions: [{ topicId, partitions }] } : null,
    });
    let resolveInFlightHeartbeat!: (value: ReturnType<typeof heartbeatResponse>) => void;
    const consumerGroupHeartbeat = vi
      .fn()
      .mockResolvedValueOnce(heartbeatResponse(1, [0, 1]))
      .mockResolvedValueOnce(heartbeatResponse(1))
      .mockImplementationOnce(
        () =>
          new Promise((resolve) => {
            resolveInFlightHeartbeat = resolve;
          }),
      );
    const offsetCommit = vi.fn().mockRejectedValueOnce(staleError).mockResolvedValueOnce(undefined);
    const coordinator = withSend({ isConnected: () => true, consumerGroupHeartbeat, offsetCommit });
    const consumerGroup = createGroup({
      groupProtocol: 'consumer',
      cluster: withSend({
        findGroupCoordinator: vi.fn(async () => coordinator),
        findTopicPartitionMetadata: vi.fn(() => [{ partitionId: 0 }, { partitionId: 1 }]),
        findTopicId: vi.fn(() => topicId),
        ...committedOffsetCalls(),
        refreshMetadata: vi.fn(async () => undefined),
        refreshStaleMetadata: vi.fn(async () => undefined),
      }) as unknown as Cluster,
    });

    await consumerGroup.joinAndSync();

    // Start a heartbeat that stays in flight on the wire, then hit STALE_MEMBER_EPOCH on a commit.
    const inFlightHeartbeat = heartbeatWhenDue(consumerGroup);
    expect(consumerGroupHeartbeat).toHaveBeenCalledTimes(3);

    const commit = consumerGroup.commitOffsets({
      topics: [{ topic: 'topic1', partitions: [{ partition: 0, offset: 7n }] }],
    });
    await Promise.resolve();
    // Still only 3 heartbeats — commit joined the in-flight one instead of starting another.
    expect(consumerGroupHeartbeat).toHaveBeenCalledTimes(3);

    resolveInFlightHeartbeat(heartbeatResponse(2));
    await Promise.all([inFlightHeartbeat, commit]);

    expect(consumerGroupHeartbeat).toHaveBeenCalledTimes(3);
    expect(offsetCommit).toHaveBeenCalledTimes(2);
    expect(offsetCommit).toHaveBeenNthCalledWith(2, expect.objectContaining({ groupGenerationId: 2 }));
  });

  it('propagates FENCED_MEMBER_EPOCH if the heartbeat triggered by STALE_MEMBER_EPOCH is fenced', async () => {
    const topicId = Buffer.from('0123456789abcdef');
    const staleError = createErrorFromCode(ERROR_CODES.find((entry) => entry.type === 'STALE_MEMBER_EPOCH')!.code);
    const fencedError = createErrorFromCode(ERROR_CODES.find((entry) => entry.type === 'FENCED_MEMBER_EPOCH')!.code);
    const heartbeatResponse = (memberEpoch: number, partitions?: number[]) => ({
      memberId: 'member',
      memberEpoch,
      heartbeatIntervalMs: 60_000,
      assignment: partitions ? { topicPartitions: [{ topicId, partitions }] } : null,
    });
    const consumerGroupHeartbeat = vi
      .fn()
      .mockResolvedValueOnce(heartbeatResponse(1, [0]))
      .mockResolvedValueOnce(heartbeatResponse(1))
      .mockRejectedValueOnce(fencedError);
    const offsetCommit = vi.fn().mockRejectedValueOnce(staleError);
    const coordinator = withSend({ isConnected: () => true, consumerGroupHeartbeat, offsetCommit });
    const consumerGroup = createGroup({
      groupProtocol: 'consumer',
      cluster: withSend({
        findGroupCoordinator: vi.fn(async () => coordinator),
        findTopicPartitionMetadata: vi.fn(() => [{ partitionId: 0 }]),
        findTopicId: vi.fn(() => topicId),
        ...committedOffsetCalls(),
        refreshMetadata: vi.fn(async () => undefined),
        refreshStaleMetadata: vi.fn(async () => undefined),
      }) as unknown as Cluster,
    });

    await consumerGroup.joinAndSync();

    await expect(
      consumerGroup.commitOffsets({ topics: [{ topic: 'topic1', partitions: [{ partition: 0, offset: 1n }] }] }),
    ).rejects.toBe(fencedError);
    expect(offsetCommit).toHaveBeenCalledTimes(1);
  });

  it('wakes a waiting commit as soon as a heartbeat response raises the epoch, without blocking on rebalance callbacks', async () => {
    const topicId = Buffer.from('0123456789abcdef');
    const staleError = createErrorFromCode(ERROR_CODES.find((entry) => entry.type === 'STALE_MEMBER_EPOCH')!.code);
    const heartbeatResponse = (memberEpoch: number, partitions?: number[]) => ({
      memberId: 'member',
      memberEpoch,
      heartbeatIntervalMs: 5_000,
      assignment: partitions ? { topicPartitions: [{ topicId, partitions }] } : null,
    });
    let resolveInFlightHeartbeat!: (value: ReturnType<typeof heartbeatResponse>) => void;
    const consumerGroupHeartbeat = vi
      .fn()
      .mockResolvedValueOnce(heartbeatResponse(1, [0]))
      .mockResolvedValueOnce(heartbeatResponse(1))
      .mockImplementationOnce(
        () =>
          new Promise((resolve) => {
            resolveInFlightHeartbeat = resolve;
          }),
      )
      .mockResolvedValueOnce(heartbeatResponse(2));
    const offsetCommit = vi.fn().mockRejectedValueOnce(staleError).mockResolvedValueOnce(undefined);
    const coordinator = withSend({ isConnected: () => true, consumerGroupHeartbeat, offsetCommit });
    const consumerGroup = createGroup({
      groupProtocol: 'consumer',
      cluster: withSend({
        findGroupCoordinator: vi.fn(async () => coordinator),
        findTopicPartitionMetadata: vi.fn(() => [{ partitionId: 0 }, { partitionId: 1 }]),
        findTopicId: vi.fn(() => topicId),
        ...committedOffsetCalls(),
        refreshMetadata: vi.fn(async () => undefined),
        refreshStaleMetadata: vi.fn(async () => undefined),
      }) as unknown as Cluster,
    });

    await consumerGroup.joinAndSync();

    // Start a heartbeat that stays in flight on the wire, then hit STALE_MEMBER_EPOCH on a commit.
    // The rebalance callback waits for the commit to finish — waking right after `applyResponse`
    // avoids a deadlock between the callback and the waiting commit.
    const inFlightHeartbeat = heartbeatWhenDue(consumerGroup);
    const commit = consumerGroup.commitOffsets({
      topics: [{ topic: 'topic1', partitions: [{ partition: 0, offset: 7n }] }],
    });
    consumerGroup.onPartitionsAssigned = async () => {
      await commit;
    };

    await Promise.resolve();
    resolveInFlightHeartbeat(heartbeatResponse(2, [0, 1]));
    await Promise.all([inFlightHeartbeat, commit]);

    expect(offsetCommit).toHaveBeenCalledTimes(2);
    expect(offsetCommit).toHaveBeenNthCalledWith(2, expect.objectContaining({ groupGenerationId: 2 }));
  });

  it('ignores a late in-flight heartbeat response that lands after leave()', async () => {
    const topicId = Buffer.from('0123456789abcdef');
    const heartbeatResponse = (memberEpoch: number, partitions?: number[]) => ({
      memberId: 'member',
      memberEpoch,
      heartbeatIntervalMs: 5_000,
      assignment: partitions ? { topicPartitions: [{ topicId, partitions }] } : null,
    });
    let resolveInFlightHeartbeat!: (value: ReturnType<typeof heartbeatResponse>) => void;
    const consumerGroupHeartbeat = vi
      .fn()
      .mockResolvedValueOnce(heartbeatResponse(1, [0]))
      .mockResolvedValueOnce(heartbeatResponse(1))
      .mockImplementationOnce(
        () =>
          new Promise((resolve) => {
            resolveInFlightHeartbeat = resolve;
          }),
      )
      .mockResolvedValueOnce(heartbeatResponse(-1));
    const coordinator = withSend({ isConnected: () => true, consumerGroupHeartbeat });
    const consumerGroup = createGroup({
      groupProtocol: 'consumer',
      cluster: withSend({
        findGroupCoordinator: vi.fn(async () => coordinator),
        findTopicPartitionMetadata: vi.fn(() => [{ partitionId: 0 }, { partitionId: 1 }]),
        findTopicId: vi.fn(() => topicId),
        ...committedOffsetCalls(),
        refreshMetadata: vi.fn(async () => undefined),
        refreshStaleMetadata: vi.fn(async () => undefined),
      }) as unknown as Cluster,
    });

    await consumerGroup.joinAndSync();

    const inFlightHeartbeat = heartbeatWhenDue(consumerGroup);
    await consumerGroup.leave();
    expect(consumerGroup.generationId).toBe(0);

    resolveInFlightHeartbeat(heartbeatResponse(2, [0, 1]));
    await inFlightHeartbeat;

    expect(consumerGroup.generationId).toBe(0);
    expect(consumerGroup.nextHeartbeatAt).toBe(Infinity);
  });

  it('does not resend pre-fence offsets when a commit fails with STALE_MEMBER_EPOCH after fence and rejoin', async () => {
    const topicId = Buffer.from('0123456789abcdef');
    const staleError = createErrorFromCode(ERROR_CODES.find((entry) => entry.type === 'STALE_MEMBER_EPOCH')!.code);
    const fencedError = createErrorFromCode(ERROR_CODES.find((entry) => entry.type === 'FENCED_MEMBER_EPOCH')!.code);
    const heartbeatResponse = (memberEpoch: number, partitions?: number[]) => ({
      memberId: 'member',
      memberEpoch,
      heartbeatIntervalMs: 5_000,
      assignment: partitions ? { topicPartitions: [{ topicId, partitions }] } : null,
    });
    const consumerGroupHeartbeat = vi
      .fn()
      .mockResolvedValueOnce(heartbeatResponse(1, [0]))
      .mockResolvedValueOnce(heartbeatResponse(1))
      .mockResolvedValueOnce(heartbeatResponse(3, [0]))
      .mockResolvedValueOnce(heartbeatResponse(3));
    let rejectFirstCommit!: (error: Error) => void;
    const offsetCommit = vi.fn().mockImplementationOnce(
      () =>
        new Promise<void>((_resolve, reject) => {
          rejectFirstCommit = reject;
        }),
    );
    const coordinator = withSend({ isConnected: () => true, consumerGroupHeartbeat, offsetCommit });
    const consumerGroup = createGroup({
      groupProtocol: 'consumer',
      cluster: withSend({
        findGroupCoordinator: vi.fn(async () => coordinator),
        findTopicPartitionMetadata: vi.fn(() => [{ partitionId: 0 }]),
        findTopicId: vi.fn(() => topicId),
        ...committedOffsetCalls(),
        refreshMetadata: vi.fn(async () => undefined),
        refreshStaleMetadata: vi.fn(async () => undefined),
      }) as unknown as Cluster,
    });

    await consumerGroup.joinAndSync();

    const pendingCommit = consumerGroup.commitOffsets({
      topics: [{ topic: 'topic1', partitions: [{ partition: 0, offset: 5n }] }],
    });

    // Member is fenced, loses partition 0, and rejoins with the same memberId at a higher epoch
    // getting partition 0 again — the pre-fence commit must not be resent and rewind offsets.
    await consumerGroup.recoverRejectedMember(fencedError);
    await consumerGroup.joinAndSync();
    expect(consumerGroup.generationId).toBe(3);

    rejectFirstCommit(staleError);
    await expect(pendingCommit).resolves.toBeUndefined();
    expect(offsetCommit).toHaveBeenCalledTimes(1);
  });

  it('rescues a final shutdown commit if a heartbeat is already in flight, without starting a new one', async () => {
    const topicId = Buffer.from('0123456789abcdef');
    const staleError = createErrorFromCode(ERROR_CODES.find((entry) => entry.type === 'STALE_MEMBER_EPOCH')!.code);
    const heartbeatResponse = (memberEpoch: number, partitions?: number[]) => ({
      memberId: 'member',
      memberEpoch,
      heartbeatIntervalMs: 60_000,
      assignment: partitions ? { topicPartitions: [{ topicId, partitions }] } : null,
    });
    let resolveInFlightHeartbeat!: (value: ReturnType<typeof heartbeatResponse>) => void;
    const consumerGroupHeartbeat = vi
      .fn()
      .mockResolvedValueOnce(heartbeatResponse(1, [0]))
      .mockResolvedValueOnce(heartbeatResponse(1))
      .mockImplementationOnce(
        () =>
          new Promise((resolve) => {
            resolveInFlightHeartbeat = resolve;
          }),
      );
    const offsetCommit = vi.fn().mockRejectedValueOnce(staleError).mockResolvedValueOnce(undefined);
    const coordinator = withSend({ isConnected: () => true, consumerGroupHeartbeat, offsetCommit });
    const consumerGroup = createGroup({
      groupProtocol: 'consumer',
      cluster: withSend({
        findGroupCoordinator: vi.fn(async () => coordinator),
        findTopicPartitionMetadata: vi.fn(() => [{ partitionId: 0 }]),
        findTopicId: vi.fn(() => topicId),
        ...committedOffsetCalls(),
        refreshMetadata: vi.fn(async () => undefined),
        refreshStaleMetadata: vi.fn(async () => undefined),
      }) as unknown as Cluster,
    });

    await consumerGroup.joinAndSync();

    const inFlightHeartbeat = heartbeatWhenDue(consumerGroup);
    consumerGroup.shuttingDown = true;

    const shutdownCommit = consumerGroup.commitOffsets({
      topics: [{ topic: 'topic1', partitions: [{ partition: 0, offset: 9n }] }],
    });
    await Promise.resolve();
    resolveInFlightHeartbeat(heartbeatResponse(2));
    await Promise.all([inFlightHeartbeat, shutdownCommit]);

    expect(consumerGroupHeartbeat).toHaveBeenCalledTimes(3);
    expect(offsetCommit).toHaveBeenCalledTimes(2);
    expect(offsetCommit).toHaveBeenNthCalledWith(2, expect.objectContaining({ groupGenerationId: 2 }));
  });

  it('guards against re-entrant deadlock if commitOffsets gets STALE_MEMBER_EPOCH inside onPartitionsRevoked', async () => {
    const topicId = Buffer.from('0123456789abcdef');
    const staleError = createErrorFromCode(ERROR_CODES.find((entry) => entry.type === 'STALE_MEMBER_EPOCH')!.code);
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
      .mockResolvedValueOnce(heartbeatResponse(2, [0]))
      .mockResolvedValueOnce(heartbeatResponse(2));
    const offsetCommit = vi.fn().mockRejectedValueOnce(staleError);
    const coordinator = withSend({ isConnected: () => true, consumerGroupHeartbeat, offsetCommit });
    const consumerGroup = createGroup({
      groupProtocol: 'consumer',
      cluster: withSend({
        findGroupCoordinator: vi.fn(async () => coordinator),
        findTopicPartitionMetadata: vi.fn(() => [{ partitionId: 0 }, { partitionId: 1 }]),
        findTopicId: vi.fn(() => topicId),
        ...committedOffsetCalls(),
        refreshMetadata: vi.fn(async () => undefined),
        refreshStaleMetadata: vi.fn(async () => undefined),
      }) as unknown as Cluster,
    });

    let commitError: unknown;
    consumerGroup.onPartitionsRevoked = async () => {
      try {
        await consumerGroup.commitOffsets({
          topics: [{ topic: 'topic1', partitions: [{ partition: 1, offset: 5n }] }],
        });
      } catch (e) {
        commitError = e;
      }
    };

    await consumerGroup.joinAndSync();
    await heartbeatWhenDue(consumerGroup);

    expect(commitError).toBe(staleError);
    expect(offsetCommit).toHaveBeenCalledTimes(1);
    expect(consumerGroup.assigned()).toEqual([{ topic: 'topic1', partitions: [0] }]);
  });

  it('recovers the leader from a CurrentLeader hint instead of a metadata refresh and rejoin (KIP-951)', async () => {
    const consumerGroup = createGroup();
    const applyLeaderUpdate = vi.fn().mockResolvedValue(true);
    const refreshStaleMetadata = vi.fn().mockResolvedValue(undefined);
    consumerGroup.cluster = { applyLeaderUpdate, refreshStaleMetadata } as unknown as Cluster;
    const joinAndSync = vi.fn().mockResolvedValue(undefined);
    consumerGroup.joinAndSync = joinAndSync;

    const code = ERROR_CODES.find((entry) => entry.type === 'NOT_LEADER_OR_FOLLOWER')!.code;
    const error = createErrorFromCode(code, {
      topic: 'topic1',
      partition: 0,
      currentLeader: { leaderId: 2, leaderEpoch: 5 },
      nodeEndpoints: [{ nodeId: 2, host: 'broker-2', port: 9093, rack: null }],
    });

    await consumerGroup.recoverFromFetch(error);

    expect(applyLeaderUpdate).toHaveBeenCalledWith({
      topic: 'topic1',
      partition: 0,
      currentLeader: { leaderId: 2, leaderEpoch: 5 },
      nodeEndpoints: [{ nodeId: 2, host: 'broker-2', port: 9093, rack: null }],
    });
    expect(refreshStaleMetadata).not.toHaveBeenCalled();
    expect(joinAndSync).not.toHaveBeenCalled();
  });

  it('falls back to a full metadata refresh and rejoin when the leader patch misses (KIP-951)', async () => {
    const consumerGroup = createGroup();
    const applyLeaderUpdate = vi.fn().mockResolvedValue(false);
    const refreshStaleMetadata = vi.fn().mockResolvedValue(undefined);
    consumerGroup.cluster = { applyLeaderUpdate, refreshStaleMetadata } as unknown as Cluster;
    const joinAndSync = vi.fn().mockResolvedValue(undefined);
    consumerGroup.joinAndSync = joinAndSync;

    const code = ERROR_CODES.find((entry) => entry.type === 'NOT_LEADER_OR_FOLLOWER')!.code;
    const error = createErrorFromCode(code, {
      topic: 'topic1',
      partition: 0,
      currentLeader: { leaderId: 2, leaderEpoch: 5 },
    });

    await consumerGroup.recoverFromFetch(error);

    expect(applyLeaderUpdate).toHaveBeenCalled();
    expect(refreshStaleMetadata).toHaveBeenCalled();
    expect(joinAndSync).toHaveBeenCalled();
  });

  it('sends the assigned currentLeaderEpoch on fetch and seeks past a truncated log via OffsetForLeaderEpoch (KIP-320)', async () => {
    const brokerFetch = vi.fn().mockResolvedValue({ responses: [] });
    const offsetForLeaderEpoch = vi.fn().mockResolvedValue({
      throttleTime: 0,
      topics: [{ topic: 'topic1', partitions: [{ errorCode: 0, partition: 0, leaderEpoch: 4, endOffset: 50n }] }],
    });
    const broker = withSend({ fetch: brokerFetch, offsetForLeaderEpoch });
    const cluster = {
      refreshMetadataIfNecessary: vi.fn(async () => undefined),
      ...topicPartitionMetadataCalls([{ partitionId: 0, leader: 1, leaderEpoch: 4 }]),
      findTopicId: vi.fn(() => undefined),
      findBroker: vi.fn(async () => broker),
      applyLeaderUpdate: vi.fn().mockResolvedValue(true),
    } as unknown as Cluster;

    const consumerGroup = new ConsumerGroup({
      logger: silentLogger,
      topics: ['topic1'],
      topicConfigurations: {},
      cluster,
      groupId: 'group',
      assigners: [],
      sessionTimeout: 30_000,
      rebalanceTimeout: 60_000,
      heartbeatInterval: 3_000,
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
    });
    consumerGroup.partitionPipeline.assign([{ topic: 'topic1', partitions: [0] }]);
    const seek = vi.fn(async () => undefined);
    consumerGroup.offsetTracker = {
      hasCommittedOffset: () => true,
      nextOffset: () => 100n,
      seek,
      resolveOffsets: vi.fn(async () => undefined),
    } as unknown as OffsetTracker;

    await consumerGroup.fetch('1');

    expect(brokerFetch).toHaveBeenCalledWith(
      expect.objectContaining({
        topics: [
          expect.objectContaining({
            topic: 'topic1',
            partitions: [expect.objectContaining({ partition: 0, currentLeaderEpoch: 4 })],
          }),
        ],
      }),
    );

    const code = ERROR_CODES.find((entry) => entry.type === 'FENCED_LEADER_EPOCH')!.code;
    const error = createErrorFromCode(code, {
      topic: 'topic1',
      partition: 0,
      currentLeader: { leaderId: 1, leaderEpoch: 6 },
    });

    await consumerGroup.recoverFromFetch(error);

    expect(offsetForLeaderEpoch).toHaveBeenCalledWith({
      topics: [{ topic: 'topic1', partitions: [{ partition: 0, currentLeaderEpoch: 4, leaderEpoch: 4 }] }],
    });
    expect(seek).toHaveBeenCalledWith({ topic: 'topic1', partition: 0, offset: 50n });
  });

  it('passes checkCrcs to broker.fetch, defaulting to true when omitted', async () => {
    const brokerFetch = vi.fn().mockResolvedValue({ responses: [] });
    const cluster = {
      refreshMetadataIfNecessary: vi.fn(async () => undefined),
      ...topicPartitionMetadataCalls([{ partitionId: 0, leader: 1, leaderEpoch: 4 }]),
      findTopicId: vi.fn(() => undefined),
      findBroker: vi.fn(async () => withSend({ fetch: brokerFetch })),
    } as unknown as Cluster;

    const consumerGroup = createGroup({ cluster });
    consumerGroup.partitionPipeline.assign([{ topic: 'topic1', partitions: [0] }]);
    consumerGroup.offsetTracker = {
      hasCommittedOffset: () => true,
      nextOffset: () => 100n,
      resolveOffsets: vi.fn(async () => undefined),
    } as unknown as OffsetTracker;

    await consumerGroup.fetch('1');

    expect(brokerFetch).toHaveBeenCalledWith(expect.objectContaining({ checkCrcs: true }));
  });

  it('passes checkCrcs: false to broker.fetch when the consumer group was configured with it', async () => {
    const brokerFetch = vi.fn().mockResolvedValue({ responses: [] });
    const cluster = {
      refreshMetadataIfNecessary: vi.fn(async () => undefined),
      ...topicPartitionMetadataCalls([{ partitionId: 0, leader: 1, leaderEpoch: 4 }]),
      findTopicId: vi.fn(() => undefined),
      findBroker: vi.fn(async () => withSend({ fetch: brokerFetch })),
    } as unknown as Cluster;

    const consumerGroup = new ConsumerGroup({
      logger: silentLogger,
      topics: ['topic1'],
      topicConfigurations: {},
      cluster,
      groupId: 'group',
      assigners: [],
      sessionTimeout: 30_000,
      rebalanceTimeout: 60_000,
      heartbeatInterval: 3_000,
      maxBytesPerPartition: 1024,
      minBytes: 1,
      maxBytes: 1024,
      maxWaitTimeInMs: 100,
      instrumentationEmitter: new InstrumentationEventEmitter(),
      isolationLevel: ISOLATION_LEVEL.READ_COMMITTED,
      checkCrcs: false,
      rackId: '',
      metadataMaxAge: 300_000,
      autoCommit: true,
      autoCommitInterval: null,
      autoCommitThreshold: null,
    });
    consumerGroup.partitionPipeline.assign([{ topic: 'topic1', partitions: [0] }]);
    consumerGroup.offsetTracker = {
      hasCommittedOffset: () => true,
      nextOffset: () => 100n,
      resolveOffsets: vi.fn(async () => undefined),
    } as unknown as OffsetTracker;

    await consumerGroup.fetch('1');

    expect(brokerFetch).toHaveBeenCalledWith(expect.objectContaining({ checkCrcs: false }));
  });

  it('does not seek when the epoch end offset is at or beyond the current fetch position (no truncation)', async () => {
    const cluster = {
      refreshMetadataIfNecessary: vi.fn(async () => undefined),
      ...topicPartitionMetadataCalls([{ partitionId: 0, leader: 1, leaderEpoch: 4 }]),
      findTopicId: vi.fn(() => undefined),
      findBroker: vi.fn(async () =>
        withSend({
          fetch: vi.fn().mockResolvedValue({ responses: [] }),
          offsetForLeaderEpoch: vi.fn().mockResolvedValue({
            throttleTime: 0,
            topics: [
              { topic: 'topic1', partitions: [{ errorCode: 0, partition: 0, leaderEpoch: 3, endOffset: 100n }] },
            ],
          }),
        }),
      ),
    } as unknown as Cluster;

    const consumerGroup = new ConsumerGroup({
      logger: silentLogger,
      topics: ['topic1'],
      topicConfigurations: {},
      cluster,
      groupId: 'group',
      assigners: [],
      sessionTimeout: 30_000,
      rebalanceTimeout: 60_000,
      heartbeatInterval: 3_000,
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
    });
    consumerGroup.partitionPipeline.assign([{ topic: 'topic1', partitions: [0] }]);
    const seek = vi.fn(async () => undefined);
    consumerGroup.offsetTracker = {
      hasCommittedOffset: () => true,
      nextOffset: () => 100n,
      seek,
      resolveOffsets: vi.fn(async () => undefined),
    } as unknown as OffsetTracker;

    // Populates the tracked "last fetched epoch" for topic1/partition 0 (leaderEpoch: 4).
    await consumerGroup.fetch('1');

    const recovered = await consumerGroup.recoverFromTruncation({ topic: 'topic1', partition: 0 });

    expect(recovered).toBe(false);
    expect(seek).not.toHaveBeenCalled();
  });

  it('falls back to a full metadata refresh (no OffsetForLeaderEpoch attempt) without a previously fetched epoch', async () => {
    const consumerGroup = createGroup();
    const findBroker = vi.fn();
    consumerGroup.cluster = { findBroker } as unknown as Cluster;

    const recovered = await consumerGroup.recoverFromTruncation({ topic: 'topic1', partition: 0 });

    expect(recovered).toBe(false);
    expect(findBroker).not.toHaveBeenCalled();
  });

  it('resets to the default offset on OFFSET_OUT_OF_RANGE when there is no tracked epoch to validate', async () => {
    const consumerGroup = createGroup();
    const findBroker = vi.fn();
    consumerGroup.cluster = { findBroker } as unknown as Cluster;
    const setDefaultOffset = vi.fn(async () => undefined);
    consumerGroup.offsetTracker = { setDefaultOffset } as unknown as OffsetTracker;

    const code = ERROR_CODES.find((entry) => entry.type === 'OFFSET_OUT_OF_RANGE')!.code;
    const error = new KafkaOffsetOutOfRange(createErrorFromCode(code), { topic: 'topic1', partition: 0 });

    await consumerGroup.recoverFromFetch(error);

    expect(findBroker).not.toHaveBeenCalled();
    expect(setDefaultOffset).toHaveBeenCalledWith({ topic: 'topic1', partition: 0 });
  });

  describe('recoverFromOffsetOutOfRange', () => {
    it('retries from the leader without resetting offsets when the partition has a tracked preferred replica', async () => {
      const consumerGroup = createGroup();
      consumerGroup.preferredReadReplicasPerTopicPartition = {
        topic1: { 0: { nodeId: 5, expireAt: Date.now() + 60_000 } },
      };
      const setDefaultOffset = vi.fn(async () => undefined);
      consumerGroup.offsetTracker = { setDefaultOffset } as unknown as OffsetTracker;

      const error = Object.assign(new Error('offset out of range'), { topic: 'topic1', partition: 0 });
      await consumerGroup.recoverFromOffsetOutOfRange(error);

      expect(setDefaultOffset).not.toHaveBeenCalled();
      expect(consumerGroup.preferredReadReplicasPerTopicPartition.topic1?.[0]).toBeUndefined();
    });

    it('resets to the default offset when the partition has no tracked preferred replica', async () => {
      const consumerGroup = createGroup();
      const setDefaultOffset = vi.fn(async () => undefined);
      consumerGroup.offsetTracker = { setDefaultOffset } as unknown as OffsetTracker;

      const error = Object.assign(new Error('offset out of range'), { topic: 'topic1', partition: 0 });
      await consumerGroup.recoverFromOffsetOutOfRange(error);

      expect(setDefaultOffset).toHaveBeenCalledWith({ topic: 'topic1', partition: 0 });
    });
  });

  describe('findReadReplicaForPartitions', () => {
    it('falls back to the leader when the tracked preferred replica is in offlineReplicas', () => {
      const consumerGroup = createGroup();
      consumerGroup.cluster = {
        ...topicPartitionMetadataCalls([{ partitionId: 0, leader: 1, offlineReplicas: [5] }]),
      } as unknown as Cluster;
      consumerGroup.preferredReadReplicasPerTopicPartition = {
        topic1: { 0: { nodeId: 5, expireAt: Date.now() + 60_000 } },
      };

      const result = consumerGroup.findReadReplicaForPartitions('topic1', [0]);

      expect(result).toEqual({ '1': [0] });
    });

    it('keeps using the preferred replica when only the leader is in offlineReplicas', () => {
      const consumerGroup = createGroup();
      consumerGroup.cluster = {
        ...topicPartitionMetadataCalls([{ partitionId: 0, leader: 1, offlineReplicas: [1] }]),
      } as unknown as Cluster;
      consumerGroup.preferredReadReplicasPerTopicPartition = {
        topic1: { 0: { nodeId: 5, expireAt: Date.now() + 60_000 } },
      };

      const result = consumerGroup.findReadReplicaForPartitions('topic1', [0]);

      expect(result).toEqual({ '5': [0] });
    });

    it('groups many partitions across leaders and preferred replicas without losing order or missing entries', () => {
      const consumerGroup = createGroup();
      const partitionCount = 30;
      const metadata = Array.from({ length: partitionCount }, (_, partitionId) => ({
        partitionId,
        leader: (partitionId % 3) + 1,
        offlineReplicas: partitionId === 6 ? [9] : [],
      }));
      consumerGroup.cluster = {
        ...topicPartitionMetadataCalls(metadata),
      } as unknown as Cluster;

      const now = Date.now();
      consumerGroup.preferredReadReplicasPerTopicPartition = {
        topic1: {
          0: { nodeId: 8, expireAt: now + 60_000 }, // fresh preferred replica
          3: { nodeId: 8, expireAt: now - 1 }, // expired -> falls back to leader 1 and gets deleted
          6: { nodeId: 9, expireAt: now + 60_000 }, // offline -> falls back to leader 1
        },
      };

      const requested = [...Array.from({ length: partitionCount }, (_, i) => i), 999];
      const result = consumerGroup.findReadReplicaForPartitions('topic1', requested);

      expect(result['8']).toEqual([0]);
      expect(result['1']).toEqual([3, 6, 9, 12, 15, 18, 21, 24, 27]);
      expect(result['2']).toEqual([1, 4, 7, 10, 13, 16, 19, 22, 25, 28]);
      expect(result['3']).toEqual([2, 5, 8, 11, 14, 17, 20, 23, 26, 29]);
      expect(consumerGroup.preferredReadReplicasPerTopicPartition.topic1?.[3]).toBeUndefined();
      expect(consumerGroup.preferredReadReplicasPerTopicPartition.topic1?.[0]?.nodeId).toBe(8);
    });

    it('throws KafkaError when a partition has no leader and returns empty object for empty partitions', () => {
      const consumerGroup = createGroup();
      consumerGroup.cluster = {
        ...topicPartitionMetadataCalls([{ partitionId: 0, leader: null, offlineReplicas: [] }]),
      } as unknown as Cluster;

      expect(consumerGroup.findReadReplicaForPartitions('topic1', [])).toEqual({});
      expect(() => consumerGroup.findReadReplicaForPartitions('topic1', [0])).toThrow(KafkaError);
    });
  });

  describe('indexed fetch requests and responses', () => {
    it('indexes requests and partitions and matches fetched offsets accurately across out-of-order responses', async () => {
      const topicCount = 12;
      const partitionsPerTopic = 12;
      const topicNames = Array.from({ length: topicCount }, (_, i) => `topic-${i}`);
      const partitionIds = Array.from({ length: partitionsPerTopic }, (_, i) => i);
      const otherNodePartition = 0;

      const brokerFetch = vi.fn().mockImplementation(async () => ({
        responses: [
          // Unrequested topic and an assigned partition led by node 2 (topic-0/partition 0) plus reverse ordering.
          {
            topicName: 'unrequested-topic',
            partitions: [{ partition: 0, highWatermark: 1n, messages: [] }],
          },
          ...[...topicNames].reverse().map((topicName, topicReverseIdx) => ({
            topicName,
            partitions: [
              { partition: 999, highWatermark: 1n, messages: [] },
              ...[...partitionIds].reverse().map((partition) => ({
                partition,
                highWatermark: BigInt((topicReverseIdx + 1) * 100 + partition),
                preferredReadReplica: topicName === 'topic-0' && partition === 1 ? 7 : -1,
                messages: [],
              })),
            ],
          })),
        ],
        sessionId: 0,
      }));

      const metadataByTopic = new Map(
        topicNames.map((topic, topicIdx) => [
          topic,
          partitionIds.map((partitionId) => ({
            partitionId,
            // Route topic-0/partition 0 to node 2 so it stays assigned and active while omitted from node 1's request.
            leader: topic === 'topic-0' && partitionId === otherNodePartition ? 2 : 1,
            leaderEpoch: topicIdx * 10 + partitionId,
            offlineReplicas: [],
          })),
        ]),
      );

      const cluster = {
        refreshMetadataIfNecessary: vi.fn(async () => undefined),
        ...topicPartitionMetadataCalls((topic) => metadataByTopic.get(topic) ?? []),
        findTopicId: vi.fn(() => undefined),
        findBroker: vi.fn(async () => withSend({ fetch: brokerFetch })),
      } as unknown as Cluster;

      const consumerGroup = createGroup({ cluster, topics: topicNames });
      consumerGroup.partitionPipeline.assign(topicNames.map((topic) => ({ topic, partitions: partitionIds })));
      consumerGroup.offsetTracker = {
        hasCommittedOffset: () => true,
        nextOffset: (topic: string, partition: number) => BigInt(topicNames.indexOf(topic) * 1000 + partition),
        seek: vi.fn(async () => undefined),
        resolveOffsets: vi.fn(async () => undefined),
      } as unknown as OffsetTracker;

      const batches = await consumerGroup.fetch('1');

      expect(batches).toHaveLength(topicCount * partitionsPerTopic - 1);
      expect(batches.find((b) => b.topic === 'topic-0' && b.partition === otherNodePartition)).toBeUndefined();

      const sentRequest = brokerFetch.mock.calls[0]?.[0] as {
        topics: {
          topic: string;
          partitions: { partition: number; currentLeaderEpoch?: number; fetchOffset: bigint }[];
        }[];
      };
      expect(sentRequest.topics[5]?.partitions[7]).toMatchObject({
        partition: 7,
        currentLeaderEpoch: 57,
        fetchOffset: 5007n,
      });

      const batchForTopic5Part7 = batches.find((b) => b.topic === 'topic-5' && b.partition === 7);
      expect(batchForTopic5Part7?.fetchedOffset).toBe(5007n);
      const batchForTopic11Part0 = batches.find((b) => b.topic === 'topic-11' && b.partition === 0);
      expect(batchForTopic11Part0?.fetchedOffset).toBe(11000n);
      expect(consumerGroup.highWatermark('topic-11', 11)).toBe(111n);
      expect(consumerGroup.highWatermark('topic-0', otherNodePartition)).toBeNull();
      // Preferred read replica map is only populated for topics that actually received a preferred replica.
      expect(consumerGroup.preferredReadReplicasPerTopicPartition['topic-0']?.[1]?.nodeId).toBe(7);
      expect(consumerGroup.preferredReadReplicasPerTopicPartition['topic-1']).toBeUndefined();
    });
  });

  it('sleeps the short empty-node interval instead of maxWaitTime', async () => {
    vi.useFakeTimers();
    const consumerGroup = new ConsumerGroup({
      logger: silentLogger,
      topics: ['topic1'],
      topicConfigurations: {},
      cluster: {
        refreshMetadataIfNecessary: vi.fn(async () => undefined),
        ...topicPartitionMetadataCalls([{ partitionId: 0, leader: 1 }]),
        findTopicId: vi.fn(() => undefined),
      } as unknown as Cluster,
      groupId: 'group',
      assigners: [],
      sessionTimeout: 30_000,
      rebalanceTimeout: 60_000,
      heartbeatInterval: 3_000,
      maxBytesPerPartition: 1024,
      minBytes: 1,
      maxBytes: 1024,
      maxWaitTimeInMs: 5_000,
      instrumentationEmitter: new InstrumentationEventEmitter(),
      isolationLevel: ISOLATION_LEVEL.READ_COMMITTED,
      rackId: '',
      metadataMaxAge: 300_000,
      autoCommit: true,
      autoCommitInterval: null,
      autoCommitThreshold: null,
    });
    consumerGroup.partitionPipeline.assign([{ topic: 'topic1', partitions: [0] }]);
    consumerGroup.pause([{ topic: 'topic1' }]);
    consumerGroup.offsetTracker = {
      hasCommittedOffset: () => true,
      nextOffset: () => 0n,
      seek: vi.fn(async () => undefined),
      resolveOffsets: vi.fn(async () => undefined),
    } as unknown as OffsetTracker;

    const fetchPromise = consumerGroup.fetch('1');
    try {
      await vi.advanceTimersByTimeAsync(100);
      await expect(fetchPromise).resolves.toEqual([]);
    } finally {
      vi.useRealTimers();
    }
  });

  it('adapts fetch maxBytes from fill ratio', () => {
    expect(nextAdaptiveMaxBytes({ current: 1000, used: 1000, min: 100, max: 10_000 })).toBe(1500);
    expect(nextAdaptiveMaxBytes({ current: 1000, used: 200, min: 100, max: 10_000 })).toBe(500);
    expect(nextAdaptiveMaxBytes({ current: 1000, used: 500, min: 100, max: 10_000 })).toBe(1000);
    expect(nextAdaptiveMaxBytes({ current: 100, used: 0, min: 100, max: 10_000 })).toBe(100);
    expect(nextAdaptiveMaxBytes({ current: 8000, used: 8000, min: 100, max: 9000 })).toBe(9000);
  });

  it('grows the adaptive maxBytes out of tiny values', () => {
    expect(nextAdaptiveMaxBytes({ current: 1, used: 1, min: 1, max: 10_000 })).toBe(2);
    expect(nextAdaptiveMaxBytes({ current: 2, used: 2, min: 1, max: 10_000 })).toBe(3);
  });

  it('keeps the adaptive maxBytes within [min, max], letting max win over a larger min', () => {
    expect(nextAdaptiveMaxBytes({ current: 1500, used: 0, min: 1024, max: 10_000 })).toBe(1024);
    expect(nextAdaptiveMaxBytes({ current: 1, used: 0, min: 1024, max: 10_000 })).toBe(1024);
    expect(nextAdaptiveMaxBytes({ current: 500, used: 0, min: 2048, max: 1024 })).toBe(1024);
  });

  describe('prefetch positions', () => {
    interface FetchRequest {
      maxBytes: number;
      topicsForResponse: { partitions: { fetchOffset: bigint }[] }[];
    }

    function record(offset: bigint): Record<string, unknown> {
      return { offset, isControlRecord: false, byteSize: 10, batchContext: {} };
    }

    function createPrefetchGroup({
      messagesPerFetch = 2,
      duringFetch,
    }: { messagesPerFetch?: number; duringFetch?: () => void } = {}): {
      consumerGroup: ConsumerGroup;
      fetchOffsets: () => bigint[];
      requestedMaxBytes: () => number[];
      setPosition: (offset: bigint) => void;
    } {
      let position = 0n;
      const brokerFetch = vi.fn(async (request: FetchRequest) => {
        const fetchOffset = request.topicsForResponse[0]?.partitions[0]?.fetchOffset ?? 0n;
        const messages = Array.from({ length: messagesPerFetch }, (_, index) => record(fetchOffset + BigInt(index)));
        duringFetch?.();
        return {
          responses: [{ topicName: 'topic1', partitions: [{ partition: 0, highWatermark: 1_000n, messages }] }],
          sessionId: 0,
        };
      });
      const cluster = {
        refreshMetadataIfNecessary: vi.fn(async () => undefined),
        ...topicPartitionMetadataCalls([{ partitionId: 0, leader: 1 }]),
        findTopicId: vi.fn(() => undefined),
        findBroker: vi.fn(async () => withSend({ fetch: brokerFetch })),
      } as unknown as Cluster;

      const consumerGroup = new ConsumerGroup({
        logger: silentLogger,
        topics: ['topic1'],
        topicConfigurations: {},
        cluster,
        groupId: 'group',
        assigners: [],
        sessionTimeout: 30_000,
        rebalanceTimeout: 60_000,
        heartbeatInterval: 3_000,
        maxBytesPerPartition: 1024,
        minBytes: 1,
        maxBytes: 8192,
        maxWaitTimeInMs: 100,
        instrumentationEmitter: new InstrumentationEventEmitter(),
        isolationLevel: ISOLATION_LEVEL.READ_COMMITTED,
        rackId: '',
        metadataMaxAge: 300_000,
        autoCommit: true,
        autoCommitInterval: null,
        autoCommitThreshold: null,
      });
      consumerGroup.partitionPipeline.assign([{ topic: 'topic1', partitions: [0] }]);
      consumerGroup.offsetTracker = {
        hasCommittedOffset: () => true,
        nextOffset: () => position,
        seek: vi.fn(async ({ offset }: { offset: bigint }) => {
          position = offset;
        }),
        resolveOffsets: vi.fn(async () => undefined),
        resetOffset: vi.fn(),
      } as unknown as OffsetTracker;

      return {
        consumerGroup,
        fetchOffsets: () =>
          brokerFetch.mock.calls.map(([request]) => request.topicsForResponse[0]?.partitions[0]?.fetchOffset ?? -1n),
        requestedMaxBytes: () => brokerFetch.mock.calls.map(([request]) => request.maxBytes),
        setPosition: (offset) => {
          position = offset;
        },
      };
    }

    async function fetchOne(consumerGroup: ConsumerGroup): Promise<Batch> {
      const [batch] = await consumerGroup.fetch('1');
      if (!batch) throw new Error('expected a batch');
      return batch;
    }

    it('does not refetch the records of a batch that is still queued or in flight', async () => {
      const { consumerGroup, fetchOffsets } = createPrefetchGroup();

      const first = await fetchOne(consumerGroup);
      const second = await fetchOne(consumerGroup);

      expect(first.fetchedOffset).toBe(0n);
      expect(second.fetchedOffset).toBe(2n);
      expect(fetchOffsets()).toEqual([0n, 2n]);
    });

    it('leaves out a partition with two unsettled batches and wakes once one settles', async () => {
      vi.useFakeTimers();
      try {
        const { consumerGroup, fetchOffsets, setPosition } = createPrefetchGroup();
        const first = await fetchOne(consumerGroup);
        await fetchOne(consumerGroup);

        let isDone = false;
        const waiting = consumerGroup.fetch('1').then((batches) => {
          isDone = true;
          return batches;
        });
        await vi.advanceTimersByTimeAsync(50);
        expect(isDone).toBe(false);

        setPosition(2n);
        consumerGroup.partitionPipeline.settle(first);
        await expect(waiting).resolves.toEqual([]);
        await fetchOne(consumerGroup);

        expect(fetchOffsets()).toEqual([0n, 2n, 4n]);
      } finally {
        vi.useRealTimers();
      }
    });

    it('keeps fetching ahead while earlier batches are consumed in order', async () => {
      const { consumerGroup, fetchOffsets, setPosition } = createPrefetchGroup();

      const first = await fetchOne(consumerGroup);
      const second = await fetchOne(consumerGroup);
      setPosition(2n);
      consumerGroup.partitionPipeline.settle(first);
      await fetchOne(consumerGroup);
      setPosition(4n);
      consumerGroup.partitionPipeline.settle(second);

      // The newest batch is still buffered, so the next fetch continues after it.
      await fetchOne(consumerGroup);
      expect(fetchOffsets()).toEqual([0n, 2n, 4n, 6n]);
    });

    it('fetches from the consumed position once the newest batch settles', async () => {
      const { consumerGroup, fetchOffsets, setPosition } = createPrefetchGroup();

      const first = await fetchOne(consumerGroup);
      setPosition(2n);
      consumerGroup.partitionPipeline.settle(first);
      setPosition(7n);
      await fetchOne(consumerGroup);

      expect(fetchOffsets()).toEqual([0n, 7n]);
    });

    it('falls back to the consumed position when a batch settles without being fully consumed', async () => {
      const { consumerGroup, fetchOffsets, setPosition } = createPrefetchGroup();

      const first = await fetchOne(consumerGroup);
      await fetchOne(consumerGroup);
      setPosition(1n);
      consumerGroup.partitionPipeline.settle(first);
      await fetchOne(consumerGroup);

      expect(fetchOffsets()).toEqual([0n, 2n, 1n]);
    });

    it('does not continue after a batch whose position moved while it was fetched', async () => {
      let movePosition = (): void => {};
      const { consumerGroup, fetchOffsets, setPosition } = createPrefetchGroup({ duringFetch: () => movePosition() });
      movePosition = () => setPosition(5n);

      await fetchOne(consumerGroup);
      movePosition = () => {};
      await fetchOne(consumerGroup);

      expect(fetchOffsets()).toEqual([0n, 5n]);
    });

    it('fetches from the sought offset once a seek is applied', async () => {
      const { consumerGroup, fetchOffsets } = createPrefetchGroup();

      await fetchOne(consumerGroup);
      consumerGroup.seek({ topic: 'topic1', partition: 0, offset: 50n });
      await fetchOne(consumerGroup);

      expect(fetchOffsets()).toEqual([0n, 50n]);
    });

    it('fetches from the reset offset after resetOffset', async () => {
      const { consumerGroup, fetchOffsets, setPosition } = createPrefetchGroup();

      await fetchOne(consumerGroup);
      setPosition(0n);
      consumerGroup.resetOffset({ topic: 'topic1', partition: 0 });
      await fetchOne(consumerGroup);

      expect(fetchOffsets()).toEqual([0n, 0n]);
    });

    it('marks a buffered batch as no longer current once its partition is paused', async () => {
      const { consumerGroup } = createPrefetchGroup();

      const batch = await fetchOne(consumerGroup);
      expect(consumerGroup.partitionPipeline.isBatchCurrent(batch)).toBe(true);
      consumerGroup.pause([{ topic: 'topic1', partitions: [0] }]);
      expect(consumerGroup.partitionPipeline.isBatchCurrent(batch)).toBe(false);
    });

    it('does not continue after an empty batch', async () => {
      const { consumerGroup, fetchOffsets } = createPrefetchGroup({ messagesPerFetch: 0 });

      await fetchOne(consumerGroup);
      await fetchOne(consumerGroup);

      expect(fetchOffsets()).toEqual([0n, 0n]);
    });

    it('never shrinks the request maxBytes below maxBytesPerPartition', async () => {
      const { consumerGroup, requestedMaxBytes } = createPrefetchGroup({ messagesPerFetch: 0 });

      for (let index = 0; index < 12; index++) {
        consumerGroup.partitionPipeline.settle(await fetchOne(consumerGroup));
      }

      expect(requestedMaxBytes()[0]).toBe(8192);
      expect(Math.min(...requestedMaxBytes())).toBe(1024);
    });
  });

  describe('fetch wait while a partition is held back', () => {
    type Partition1Response = 'records' | 'empty' | 'control';

    interface WaitFetchRequest {
      maxWaitTime: number;
      topicsForResponse: { partitions: { partition: number; fetchOffset: bigint }[] }[];
    }

    function record(offset: bigint, isControlRecord = false): Record<string, unknown> {
      return { offset, isControlRecord, byteSize: 10, batchContext: { producerId: -1n, inTransaction: false } };
    }

    /** Partition 0 always has two records to return; partition 1 answers with `partition1`. */
    function createTwoPartitionGroup({ duringFetch }: { duringFetch?: () => void } = {}): {
      consumerGroup: ConsumerGroup;
      requests: () => { maxWaitTime: number; partitions: number[] }[];
      setPartition1: (response: Partition1Response) => void;
      setPosition: (partition: number, offset: bigint) => void;
    } {
      const positions = new Map<number, bigint>([
        [0, 0n],
        [1, 0n],
      ]);
      let partition1: Partition1Response = 'empty';
      const brokerFetch = vi.fn(async (request: WaitFetchRequest) => {
        const requested = request.topicsForResponse[0]?.partitions ?? [];
        const partitions = requested.map(({ partition, fetchOffset }) => {
          let messages: Record<string, unknown>[] = [];
          if (partition === 0 || partition1 === 'records') {
            messages = [record(fetchOffset), record(fetchOffset + 1n)];
          } else if (partition1 === 'control') {
            messages = [record(fetchOffset, true)];
          }
          return { partition, highWatermark: 1_000n, messages };
        });
        duringFetch?.();
        return { responses: [{ topicName: 'topic1', partitions }], sessionId: 0 };
      });
      const cluster = {
        refreshMetadataIfNecessary: vi.fn(async () => undefined),
        ...topicPartitionMetadataCalls([
          { partitionId: 0, leader: 1 },
          { partitionId: 1, leader: 1 },
        ]),
        findTopicId: vi.fn(() => undefined),
        findBroker: vi.fn(async () => withSend({ fetch: brokerFetch })),
      } as unknown as Cluster;

      const consumerGroup = new ConsumerGroup({
        logger: silentLogger,
        topics: ['topic1'],
        topicConfigurations: {},
        cluster,
        groupId: 'group',
        assigners: [],
        sessionTimeout: 30_000,
        rebalanceTimeout: 60_000,
        heartbeatInterval: 3_000,
        maxBytesPerPartition: 1024,
        minBytes: 1,
        maxBytes: 8192,
        maxWaitTimeInMs: 5_000,
        instrumentationEmitter: new InstrumentationEventEmitter(),
        isolationLevel: ISOLATION_LEVEL.READ_COMMITTED,
        rackId: '',
        metadataMaxAge: 300_000,
        autoCommit: true,
        autoCommitInterval: null,
        autoCommitThreshold: null,
      });
      consumerGroup.partitionPipeline.assign([{ topic: 'topic1', partitions: [0, 1] }]);
      consumerGroup.offsetTracker = {
        hasCommittedOffset: () => true,
        nextOffset: (_topic: string, partition: number) => positions.get(partition) ?? 0n,
        seek: vi.fn(async () => undefined),
        resolveOffsets: vi.fn(async () => undefined),
        resetOffset: vi.fn(),
      } as unknown as OffsetTracker;

      return {
        consumerGroup,
        requests: () =>
          brokerFetch.mock.calls.map(([request]) => ({
            maxWaitTime: request.maxWaitTime,
            partitions: (request.topicsForResponse[0]?.partitions ?? []).map(({ partition }) => partition),
          })),
        setPartition1: (response) => {
          partition1 = response;
        },
        setPosition: (partition, offset) => {
          positions.set(partition, offset);
        },
      };
    }

    /** Fetches twice and settles partition 1's empty batches, so only partition 0 is held back. */
    async function holdBackPartition0(consumerGroup: ConsumerGroup): Promise<{ first: Batch }> {
      const batches = [...(await consumerGroup.fetch('1')), ...(await consumerGroup.fetch('1'))];
      for (const batch of batches) {
        if (batch.partition === 1) consumerGroup.partitionPipeline.settle(batch);
      }
      const first = batches.find((batch) => batch.partition === 0);
      if (!first) throw new Error('expected a partition 0 batch');
      return { first };
    }

    async function markDone(fetching: Promise<Batch[]>, state: { isDone: boolean }): Promise<Batch[]> {
      const batches = await fetching;
      state.isDone = true;
      return batches;
    }

    it('long-polls with maxWaitTime while no partition is held back', async () => {
      const { consumerGroup, requests } = createTwoPartitionGroup();

      await consumerGroup.fetch('1');

      expect(requests()).toEqual([{ maxWaitTime: 5_000, partitions: [0, 1] }]);
    });

    it('fetches the other partitions without a long poll while one is held back', async () => {
      vi.useFakeTimers();
      try {
        const { consumerGroup, requests, setPartition1 } = createTwoPartitionGroup();
        await holdBackPartition0(consumerGroup);

        setPartition1('records');
        await consumerGroup.fetch('1');

        expect(requests()[2]).toEqual({ maxWaitTime: 0, partitions: [1] });
      } finally {
        vi.useRealTimers();
      }
    });

    it('waits at most the empty-node interval after a response without records, not maxWaitTime', async () => {
      vi.useFakeTimers();
      try {
        const { consumerGroup, requests } = createTwoPartitionGroup();
        await holdBackPartition0(consumerGroup);

        const state = { isDone: false };
        const waiting = markDone(consumerGroup.fetch('1'), state);
        await vi.advanceTimersByTimeAsync(99);
        expect(state.isDone).toBe(false);
        await vi.advanceTimersByTimeAsync(1);
        expect(state.isDone).toBe(true);

        // The empty batch is tracked like any other and frees its partition once settled.
        const [empty] = await waiting;
        expect(empty?.partition).toBe(1);
        expect(empty?.isEmpty()).toBe(true);
        if (empty) consumerGroup.partitionPipeline.settle(empty);
        expect(requests()[2]).toEqual({ maxWaitTime: 0, partitions: [1] });
      } finally {
        vi.useRealTimers();
      }
    });

    it('ends the wait once a held-back batch settles', async () => {
      vi.useFakeTimers();
      try {
        const { consumerGroup, requests, setPosition } = createTwoPartitionGroup();
        const { first } = await holdBackPartition0(consumerGroup);

        const state = { isDone: false };
        const waiting = markDone(consumerGroup.fetch('1'), state);
        await vi.advanceTimersByTimeAsync(10);
        expect(state.isDone).toBe(false);

        setPosition(0, 2n);
        consumerGroup.partitionPipeline.settle(first);
        await waiting;
        expect(state.isDone).toBe(true);

        await consumerGroup.fetch('1');
        expect(requests()[3]?.partitions).toContain(0);
      } finally {
        vi.useRealTimers();
      }
    });

    it('does not wait when a held-back batch settled while the fetch was in flight', async () => {
      vi.useFakeTimers();
      try {
        let onFetch = (): void => {};
        const { consumerGroup, setPosition } = createTwoPartitionGroup({ duringFetch: () => onFetch() });
        const { first } = await holdBackPartition0(consumerGroup);

        onFetch = () => {
          setPosition(0, 2n);
          consumerGroup.partitionPipeline.settle(first);
        };
        const state = { isDone: false };
        const waiting = markDone(consumerGroup.fetch('1'), state);
        await vi.advanceTimersByTimeAsync(0);

        expect(state.isDone).toBe(true);
        await waiting;
      } finally {
        vi.useRealTimers();
      }
    });

    it('returns filtered-out records without waiting, since they still move the position', async () => {
      vi.useFakeTimers();
      try {
        const { consumerGroup, setPartition1 } = createTwoPartitionGroup();
        await holdBackPartition0(consumerGroup);

        setPartition1('control');
        const state = { isDone: false };
        const waiting = markDone(consumerGroup.fetch('1'), state);
        await vi.advanceTimersByTimeAsync(0);

        expect(state.isDone).toBe(true);
        const [batch] = await waiting;
        expect(batch?.isEmptyControlRecord()).toBe(true);
      } finally {
        vi.useRealTimers();
      }
    });
  });

  describe('position', () => {
    it('returns the offset tracker next offset for an assigned partition', () => {
      const consumerGroup = createGroup();
      consumerGroup.partitionPipeline.assign([{ topic: 'topic1', partitions: [0] }]);
      consumerGroup.offsetTracker = {
        nextOffset: vi.fn(() => 42n),
      } as unknown as OffsetTracker;

      expect(consumerGroup.position('topic1', 0)).toBe(42n);
    });

    it('returns null for a partition that is not currently assigned', () => {
      const consumerGroup = createGroup();
      consumerGroup.partitionPipeline.assign([{ topic: 'topic1', partitions: [0] }]);
      consumerGroup.offsetTracker = {
        nextOffset: vi.fn(() => 42n),
      } as unknown as OffsetTracker;

      expect(consumerGroup.position('topic1', 1)).toBeNull();
      expect(consumerGroup.position('other-topic', 0)).toBeNull();
    });
  });

  describe('highWatermark', () => {
    it('returns null before any fetch has happened for the partition', () => {
      const consumerGroup = createGroup();
      expect(consumerGroup.highWatermark('topic1', 0)).toBeNull();
    });

    it('records the high watermark from a fetch response and exposes it per topic/partition', async () => {
      const brokerFetch = vi.fn().mockResolvedValue({
        responses: [
          {
            topicName: 'topic1',
            partitions: [{ partition: 0, highWatermark: 10n, messages: [] }],
          },
        ],
        sessionId: 0,
      });
      const cluster = {
        refreshMetadataIfNecessary: vi.fn(async () => undefined),
        ...topicPartitionMetadataCalls([{ partitionId: 0, leader: 1 }]),
        findTopicId: vi.fn(() => undefined),
        findBroker: vi.fn(async () => withSend({ fetch: brokerFetch })),
      } as unknown as Cluster;

      const consumerGroup = new ConsumerGroup({
        logger: silentLogger,
        topics: ['topic1'],
        topicConfigurations: {},
        cluster,
        groupId: 'group',
        assigners: [],
        sessionTimeout: 30_000,
        rebalanceTimeout: 60_000,
        heartbeatInterval: 3_000,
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
      });
      consumerGroup.partitionPipeline.assign([{ topic: 'topic1', partitions: [0] }]);
      consumerGroup.offsetTracker = {
        hasCommittedOffset: () => true,
        nextOffset: () => 0n,
        seek: vi.fn(async () => undefined),
        resolveOffsets: vi.fn(async () => undefined),
      } as unknown as OffsetTracker;

      expect(consumerGroup.highWatermark('topic1', 0)).toBeNull();

      await consumerGroup.fetch('1');

      expect(consumerGroup.highWatermark('topic1', 0)).toBe(10n);
    });
  });

  describe('KIP-227 fetch sessions', () => {
    function createGroupWithBroker(brokerFetch: ReturnType<typeof vi.fn>): { consumerGroup: ConsumerGroup } {
      const cluster = {
        refreshMetadataIfNecessary: vi.fn(async () => undefined),
        ...topicPartitionMetadataCalls([{ partitionId: 0, leader: 1, leaderEpoch: 4 }]),
        findTopicId: vi.fn(() => undefined),
        findBroker: vi.fn(async () => withSend({ fetch: brokerFetch })),
      } as unknown as Cluster;

      const consumerGroup = new ConsumerGroup({
        logger: silentLogger,
        topics: ['topic1'],
        topicConfigurations: {},
        cluster,
        groupId: 'group',
        assigners: [],
        sessionTimeout: 30_000,
        rebalanceTimeout: 60_000,
        heartbeatInterval: 3_000,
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
      });
      consumerGroup.partitionPipeline.assign([{ topic: 'topic1', partitions: [0] }]);
      consumerGroup.offsetTracker = {
        hasCommittedOffset: () => true,
        nextOffset: () => 100n,
        seek: vi.fn(async () => undefined),
        resolveOffsets: vi.fn(async () => undefined),
      } as unknown as OffsetTracker;

      return { consumerGroup };
    }

    it('opens a session with sessionId 0 and reuses the granted id on the next fetch', async () => {
      const brokerFetch = vi
        .fn()
        .mockResolvedValueOnce({ responses: [], sessionId: 77 })
        .mockResolvedValueOnce({ responses: [], sessionId: 77 });
      const { consumerGroup } = createGroupWithBroker(brokerFetch);

      await consumerGroup.fetch('1');
      expect(brokerFetch).toHaveBeenNthCalledWith(
        1,
        expect.objectContaining({ sessionId: 0, sessionEpoch: 0, forgottenTopics: [] }),
      );

      await consumerGroup.fetch('1');
      expect(brokerFetch).toHaveBeenNthCalledWith(
        2,
        expect.objectContaining({ sessionId: 77, sessionEpoch: 1, topics: [], forgottenTopics: [] }),
      );

      // The full desired set must still reach the wire request even when the incremental
      // `topics` omits an unchanged partition - it's what the v13+ response decoder uses to
      // resolve topicId back to a name for data the broker returns outside of `topics`.
      const secondCallArgs = brokerFetch.mock.calls[1]?.[0] as { topicsForResponse: { topic: string }[] };
      expect(secondCallArgs.topicsForResponse).toEqual([expect.objectContaining({ topic: 'topic1' })]);
    });

    it('resets the session and sends a full fetch again after the broker rejects it', async () => {
      const code = ERROR_CODES.find((entry) => entry.type === 'FETCH_SESSION_ID_NOT_FOUND')!.code;
      const brokerFetch = vi
        .fn()
        .mockResolvedValueOnce({ responses: [], sessionId: 77 })
        .mockRejectedValueOnce(createErrorFromCode(code))
        .mockResolvedValueOnce({ responses: [], sessionId: 91 });
      const { consumerGroup } = createGroupWithBroker(brokerFetch);

      await consumerGroup.fetch('1');
      await consumerGroup.fetch('1');
      await consumerGroup.fetch('1');

      expect(brokerFetch).toHaveBeenNthCalledWith(3, expect.objectContaining({ sessionId: 0, sessionEpoch: 0 }));
      expect(brokerFetch.mock.calls[2]?.[0]?.topics).toHaveLength(1);
    });

    it('closes the open fetch session on leave()', async () => {
      const brokerFetch = vi.fn().mockResolvedValueOnce({ responses: [], sessionId: 55 }).mockResolvedValueOnce({
        responses: [],
        sessionId: 55,
      });
      const { consumerGroup } = createGroupWithBroker(brokerFetch);

      await consumerGroup.fetch('1');
      await consumerGroup.leave();

      expect(brokerFetch).toHaveBeenNthCalledWith(
        2,
        expect.objectContaining({ sessionId: 55, sessionEpoch: -1, topics: [], forgottenTopics: [] }),
      );
    });
  });

  describe('assign() mode', () => {
    function createAssignGroup(
      overrides: {
        groupId?: string | null;
        cluster?: Record<string, unknown>;
        findGroupCoordinator?: ReturnType<typeof vi.fn>;
      } = {},
    ): {
      consumerGroup: ConsumerGroup;
      findGroupCoordinator: ReturnType<typeof vi.fn>;
    } {
      const findGroupCoordinator = overrides.findGroupCoordinator ?? vi.fn();
      const cluster = withSend({
        connect: vi.fn(async () => undefined),
        refreshMetadata: vi.fn(async () => undefined),
        refreshStaleMetadata: vi.fn(async () => undefined),
        refreshMetadataIfNecessary: vi.fn(async () => undefined),
        findGroupCoordinator,
        ...topicPartitionMetadataCalls([
          { partitionId: 0, leader: 1 },
          { partitionId: 1, leader: 1 },
        ]),
        findTopicId: vi.fn(() => undefined),
        findBroker: vi.fn(async () => withSend({ fetch: vi.fn(async () => ({ responses: [], sessionId: 0 })) })),
        fetchTopicsOffset: vi.fn(async () => [{ topic: 'topic1', partitions: [{ partition: 0, offset: 0n }] }]),
        defaultOffset: vi.fn(() => 0n),
        ...overrides.cluster,
      }) as unknown as Cluster;

      const consumerGroup = new ConsumerGroup({
        logger: silentLogger,
        topics: ['topic1'],
        topicConfigurations: {},
        cluster,
        groupId: overrides.groupId === undefined ? null : overrides.groupId,
        assignedPartitions: [{ topic: 'topic1', partitions: [0] }],
        assigners: [],
        sessionTimeout: 30_000,
        rebalanceTimeout: 60_000,
        heartbeatInterval: 3_000,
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

      return withSend({ consumerGroup, findGroupCoordinator });
    }

    it('installs the fixed assignment without any JoinGroup/SyncGroup RPC', async () => {
      const { consumerGroup, findGroupCoordinator } = createAssignGroup();

      await consumerGroup.joinAndSync();

      expect(consumerGroup.assigned()).toEqual([{ topic: 'topic1', partitions: [0] }]);
      expect(findGroupCoordinator).not.toHaveBeenCalled();
      expect(consumerGroup.memberId).toBeNull();
      expect(consumerGroup.generationId).toBeNull();
    });

    it('does not emit GROUP_JOIN', async () => {
      const { consumerGroup } = createAssignGroup();
      const groupJoins: unknown[] = [];
      consumerGroup.instrumentationEmitter.addListener(GROUP_JOIN, (event) => groupJoins.push(event));

      await consumerGroup.joinAndSync();

      expect(groupJoins).toHaveLength(0);
    });

    it('never has a heartbeat due, and heartbeat() is a no-op', async () => {
      const { consumerGroup } = createAssignGroup();
      await consumerGroup.joinAndSync();

      expect(consumerGroup.nextHeartbeatAt).toBe(Infinity);
      await expect(consumerGroup.heartbeat()).resolves.toBeUndefined();
    });

    it('leave() does not perform a group leave RPC', async () => {
      const { consumerGroup, findGroupCoordinator } = createAssignGroup();
      await consumerGroup.joinAndSync();

      await consumerGroup.leave();

      expect(findGroupCoordinator).not.toHaveBeenCalled();
    });

    it('fetches the assigned partitions from the broker without a group coordinator lookup', async () => {
      const brokerFetch = vi.fn(async () => ({
        responses: [
          {
            topicName: 'topic1',
            partitions: [{ partition: 0, preferredReadReplica: -1, highWatermark: 10n, messages: [] }],
          },
        ],
        sessionId: 0,
      }));
      const { consumerGroup, findGroupCoordinator } = createAssignGroup({
        cluster: { findBroker: vi.fn(async () => withSend({ fetch: brokerFetch })) },
      });

      await consumerGroup.joinAndSync();
      const batches = await consumerGroup.fetch('1');

      expect(findGroupCoordinator).not.toHaveBeenCalled();
      expect(brokerFetch).toHaveBeenCalledWith(
        expect.objectContaining({
          topics: [expect.objectContaining({ topic: 'topic1' })],
        }),
      );
      expect(batches).toHaveLength(1);
      expect(batches[0]?.topic).toBe('topic1');
    });

    it('without a configured groupId, resolves the initial position from autoOffsetReset (default latest)', async () => {
      const fetchTopicsOffset = vi.fn(async () => [{ topic: 'topic1', partitions: [{ partition: 0, offset: 123n }] }]);
      const { consumerGroup } = createAssignGroup({ cluster: { fetchTopicsOffset } });
      await consumerGroup.joinAndSync();

      await consumerGroup.fetch('1');

      expect(fetchTopicsOffset).toHaveBeenCalledWith([
        { topic: 'topic1', partitions: [{ partition: 0 }], fromBeginning: false },
      ]);
    });

    it('pause/resume/seek work exactly like subscribe-mode', async () => {
      const { consumerGroup } = createAssignGroup();
      await consumerGroup.joinAndSync();

      consumerGroup.pause([{ topic: 'topic1', partitions: [0] }]);
      expect(consumerGroup.partitionPipeline.state('topic1', 0)?.isPaused).toBe(true);
      expect(consumerGroup.paused()).toEqual([{ topic: 'topic1', partitions: [0] }]);

      consumerGroup.resume([{ topic: 'topic1', partitions: [0] }]);
      expect(consumerGroup.partitionPipeline.state('topic1', 0)?.isPaused).toBe(false);

      consumerGroup.seek({ topic: 'topic1', partition: 0, offset: 500n });
      expect(consumerGroup.partitionPipeline.state('topic1', 0)?.pendingSeek).toBe(500n);
    });

    it('seek overrides the fetch offset on the next fetch', async () => {
      const brokerFetch = vi.fn(async () => ({ responses: [], sessionId: 0 }));
      const { consumerGroup } = createAssignGroup({
        cluster: { findBroker: vi.fn(async () => withSend({ fetch: brokerFetch })) },
      });
      await consumerGroup.joinAndSync();

      consumerGroup.seek({ topic: 'topic1', partition: 0, offset: 777n });
      await consumerGroup.fetch('1');

      expect(brokerFetch).toHaveBeenCalledWith(
        expect.objectContaining({
          topics: [expect.objectContaining({ partitions: [expect.objectContaining({ fetchOffset: 777n })] })],
        }),
      );
    });

    it('commitOffsets throws a clear error without a configured groupId', async () => {
      const { consumerGroup } = createAssignGroup({ groupId: null });
      await consumerGroup.joinAndSync();
      consumerGroup.resolveOffset({ topic: 'topic1', partition: 0, offset: 5n });

      await expect(consumerGroup.commitOffsets()).rejects.toThrow(/without a configured groupId/);
    });

    it('commitOffsets works as a standalone consumer when a groupId is configured', async () => {
      const offsetCommit = vi.fn(async () => undefined);
      const findGroupCoordinator = vi.fn(async () => withSend({ offsetCommit }));
      const { consumerGroup } = createAssignGroup({
        groupId: 'my-group',
        cluster: withSend({ findGroupCoordinator }),
      });
      await consumerGroup.joinAndSync();
      consumerGroup.resolveOffset({ topic: 'topic1', partition: 0, offset: 5n });

      await consumerGroup.commitOffsets();

      expect(offsetCommit).toHaveBeenCalledWith(
        expect.objectContaining({ groupId: 'my-group', memberId: '', groupGenerationId: -1 }),
      );
    });
  });

  describe('consumer protocol (KIP-848) offset tracking', () => {
    const topicId = Buffer.from('0123456789abcdef');

    function heartbeatResponse(memberEpoch: number, partitions?: number[]) {
      return {
        memberId: 'member',
        memberEpoch,
        heartbeatIntervalMs: 5_000,
        assignment: partitions ? { topicPartitions: [{ topicId, partitions }] } : null,
      };
    }

    async function joinedGroup(...laterResponses: ReturnType<typeof heartbeatResponse>[]) {
      return joinedGroupOn(committedOffsetCalls(), ...laterResponses);
    }

    /** Joins a group whose cluster keeps committed offsets in `committedOffsets`, as one client's clusters share them. */
    async function joinedGroupOn(
      committedOffsets: ReturnType<typeof committedOffsetCalls>,
      ...laterResponses: ReturnType<typeof heartbeatResponse>[]
    ) {
      const consumerGroupHeartbeat = vi.fn();
      for (const response of [heartbeatResponse(1, [0, 1]), heartbeatResponse(1), ...laterResponses]) {
        consumerGroupHeartbeat.mockResolvedValueOnce(response);
      }
      const offsetCommit = vi.fn(async () => undefined);
      const offsetFetch = vi.fn(async () => ({
        groups: [{ groupId: 'group', topics: [{ topic: 'topic1', partitions: [{ partition: 0, offset: 70n }] }] }],
      }));
      const coordinator = withSend({ consumerGroupHeartbeat, offsetCommit, offsetFetch, isConnected: () => true });
      const cluster = withSend({
        findGroupCoordinator: vi.fn(async () => coordinator),
        findTopicId: vi.fn(() => topicId),
        findTopicPartitionMetadata: vi.fn(() => [{ partitionId: 0 }, { partitionId: 1 }]),
        ...committedOffsets,
        refreshMetadata: vi.fn(async () => undefined),
        refreshStaleMetadata: vi.fn(async () => undefined),
      }) as unknown as Cluster;
      const consumerGroup = createGroup({ groupProtocol: 'consumer', cluster });
      await consumerGroup.joinAndSync();
      return withSend({ consumerGroup, offsetCommit, offsetFetch });
    }

    it('commits with the member epoch bumped by a heartbeat that carried no assignment', async () => {
      const { consumerGroup, offsetCommit } = await joinedGroup(heartbeatResponse(2));
      await heartbeatWhenDue(consumerGroup);

      consumerGroup.resolveOffset({ topic: 'topic1', partition: 0, offset: 5n });
      await consumerGroup.commitOffsets();

      expect(offsetCommit).toHaveBeenCalledWith(expect.objectContaining({ groupGenerationId: 2 }));
    });

    it('keeps resolved but uncommitted offsets of partitions retained across an assignment change', async () => {
      const { consumerGroup, offsetCommit } = await joinedGroup(heartbeatResponse(2, [0]), heartbeatResponse(2));
      consumerGroup.resolveOffset({ topic: 'topic1', partition: 0, offset: 41n });
      consumerGroup.resolveOffset({ topic: 'topic1', partition: 1, offset: 9n });

      await heartbeatWhenDue(consumerGroup);
      expect(consumerGroup.assigned()).toEqual([{ topic: 'topic1', partitions: [0] }]);

      expect(consumerGroup.position('topic1', 0)).toBe(42n);
      await consumerGroup.commitOffsets();
      expect(offsetCommit).toHaveBeenCalledWith(
        expect.objectContaining({
          topics: [{ topic: 'topic1', topicId, partitions: [{ partition: 0, offset: 42n }] }],
        }),
      );
    });

    it('asks the coordinator for committed offsets again in a later run on the same client', async () => {
      const committedOffsets = committedOffsetCalls();
      const firstRun = await joinedGroupOn(committedOffsets);
      firstRun.consumerGroup.resolveOffset({ topic: 'topic1', partition: 0, offset: 41n });
      await firstRun.consumerGroup.commitOffsets();

      const secondRun = await joinedGroupOn(committedOffsets);
      await secondRun.consumerGroup.seekOffsets([{ topic: 'topic1', partitions: [0] }]);

      expect(secondRun.offsetFetch).toHaveBeenCalledWith({
        groups: [
          {
            groupId: 'group',
            memberId: 'member',
            memberEpoch: 1,
            topics: [{ topic: 'topic1', topicId, partitions: [{ partition: 0 }, { partition: 1 }] }],
          },
        ],
      });
      expect(secondRun.consumerGroup.position('topic1', 0)).toBe(70n);
    });

    it('abandons the uncommitted offsets of lost partitions', async () => {
      const { consumerGroup, offsetCommit } = await joinedGroup();
      consumerGroup.resolveOffset({ topic: 'topic1', partition: 0, offset: 41n });

      await consumerGroup.notifyPartitionsLost();
      await consumerGroup.commitOffsets();

      expect(offsetCommit).not.toHaveBeenCalled();
    });
  });

  describe('leaveGroupTimeout', () => {
    afterEach(() => {
      vi.useRealTimers();
    });

    function createSpyLogger(): {
      logger: ReturnType<typeof createLogger>;
      warnings: { message: string; extra?: Record<string, unknown> }[];
    } {
      const warnings: { message: string; extra?: Record<string, unknown> }[] = [];
      const logger = createLogger({
        level: LOG_LEVELS.WARN,
        logCreator: () => (entry) => {
          if (entry.level === LOG_LEVELS.WARN) {
            const { message, ...extra } = entry.log;
            warnings.push({ message, extra });
          }
        },
      });
      return { logger, warnings };
    }

    function createClassicJoinedGroup({
      leaveGroup,
      brokerFetch,
      leaveGroupTimeout,
      logger = silentLogger,
    }: {
      leaveGroup: ReturnType<typeof vi.fn>;
      brokerFetch?: ReturnType<typeof vi.fn>;
      leaveGroupTimeout?: number;
      logger?: ReturnType<typeof createLogger>;
    }) {
      const coordinator = withSend({
        joinGroup: vi.fn(async () => ({
          generationId: 1,
          leaderId: 'other-member',
          memberId: 'member-1',
          members: [],
          groupProtocol: 'eager',
        })),
        syncGroup: vi.fn(async () => ({
          memberAssignment: MemberAssignment.encode({ version: 0, assignment: { topic1: [0] } }),
        })),
        offsetFetch: vi.fn(async () => ({
          groups: [{ groupId: 'group', topics: [{ topic: 'topic1', partitions: [{ partition: 0, offset: 0n }] }] }],
        })),
        isConnected: () => true,
        leaveGroup,
      });
      const fetchStub =
        brokerFetch ??
        vi
          .fn()
          .mockResolvedValueOnce({ responses: [], sessionId: 42 })
          .mockResolvedValueOnce({ responses: [], sessionId: 42 });
      const consumerGroup = createGroup({
        logger,
        leaveGroupTimeout,
        cluster: withSend({
          findGroupCoordinator: vi.fn(async () => coordinator),
          ...topicPartitionMetadataCalls([{ partitionId: 0, leader: 1 }]),
          findTopicId: vi.fn(() => undefined),
          findBroker: vi.fn(async () => withSend({ fetch: fetchStub })),
          refreshMetadataIfNecessary: vi.fn(async () => undefined),
          fetchTopicsOffset: vi.fn(async () => [{ topic: 'topic1', partitions: [{ partition: 0, offset: 0n }] }]),
          defaultOffset: vi.fn(() => 0n),
          ...committedOffsetCalls(),
        }) as unknown as Cluster,
        assigners: [
          {
            name: 'eager',
            version: 0,
            protocolType: 'eager',
            assign: vi.fn(async () => []),
            protocol: vi.fn(() => ({ name: 'eager', metadata: Buffer.alloc(0) })),
          },
        ],
      });
      return { consumerGroup, coordinator, brokerFetch: fetchStub };
    }

    it('bounds a hanging classic LeaveGroup, logs a warning, resets state, closes fetch sessions, and ignores late rejection', async () => {
      vi.useFakeTimers();
      let rejectLeave!: (error: Error) => void;
      const leaveGroup = vi.fn(
        () =>
          new Promise<void>((_, reject) => {
            rejectLeave = reject;
          }),
      );
      const { logger, warnings } = createSpyLogger();
      const { consumerGroup, brokerFetch } = createClassicJoinedGroup({
        leaveGroup,
        leaveGroupTimeout: 250,
        logger,
      });

      await consumerGroup.joinAndSync();
      await consumerGroup.fetch('1');

      const leaving = consumerGroup.leave();
      let done = false;
      void leaving.then(() => {
        done = true;
      });

      await vi.advanceTimersByTimeAsync(249);
      expect(done).toBe(false);

      await vi.advanceTimersByTimeAsync(1);
      await leaving;
      expect(done).toBe(true);

      expect(consumerGroup.memberId).toBeNull();
      expect(consumerGroup.nextHeartbeatAt).toBe(Infinity);
      expect(warnings).toHaveLength(1);
      expect(warnings[0]).toMatchObject({
        message: expect.stringContaining('Timed out waiting to leave consumer group'),
        extra: expect.objectContaining({ groupId: 'group', memberId: 'member-1', leaveGroupTimeout: 250 }),
      });
      expect(brokerFetch).toHaveBeenNthCalledWith(
        2,
        expect.objectContaining({ sessionId: 42, sessionEpoch: -1, topics: [], forgottenTopics: [] }),
      );

      // A late rejection of the abandoned LeaveGroup request must not produce an unhandled rejection.
      vi.useRealTimers();
      rejectLeave(new Error('socket closed later'));
      await new Promise((resolve) => setImmediate(resolve));
    });

    it('treats KafkaRequestTimeoutError from LeaveGroup as a timeout, logs a warning, and closes fetch sessions', async () => {
      const leaveGroup = vi.fn(async () => {
        throw new KafkaRequestTimeoutError('Request LeaveGroup timed out', {
          broker: 'localhost:9092',
          correlationId: 1,
          createdAt: Date.now(),
        });
      });
      const { logger, warnings } = createSpyLogger();
      const { consumerGroup, brokerFetch } = createClassicJoinedGroup({
        leaveGroup,
        leaveGroupTimeout: 500,
        logger,
      });

      await consumerGroup.joinAndSync();
      await consumerGroup.fetch('1');
      await expect(consumerGroup.leave()).resolves.toBeUndefined();

      expect(consumerGroup.memberId).toBeNull();
      expect(consumerGroup.nextHeartbeatAt).toBe(Infinity);
      expect(warnings).toHaveLength(1);
      expect(warnings[0]?.extra).toMatchObject({ groupId: 'group', memberId: 'member-1', leaveGroupTimeout: 500 });
      expect(brokerFetch).toHaveBeenNthCalledWith(
        2,
        expect.objectContaining({ sessionId: 42, sessionEpoch: -1, topics: [], forgottenTopics: [] }),
      );
    });

    it('passes leaveGroupTimeout to coordinator.send and clears the timer when LeaveGroup succeeds promptly', async () => {
      vi.useFakeTimers();
      const leaveGroup = vi.fn(async () => undefined);
      const { logger, warnings } = createSpyLogger();
      const { consumerGroup, coordinator } = createClassicJoinedGroup({
        leaveGroup,
        leaveGroupTimeout: 500,
        logger,
      });

      await consumerGroup.joinAndSync();
      await consumerGroup.leave();

      expect(coordinator.send).toHaveBeenLastCalledWith(
        LeaveGroup,
        { groupId: 'group', memberId: 'member-1', groupInstanceId: null },
        { requestTimeout: 500 },
      );
      expect(warnings).toHaveLength(0);
      expect(vi.getTimerCount()).toBe(0);
    });

    it('still closes fetch sessions and propagates non-timeout LeaveGroup errors', async () => {
      const leaveGroup = vi.fn(async () => {
        throw new KafkaError('coordinator unavailable');
      });
      const { logger, warnings } = createSpyLogger();
      const { consumerGroup, brokerFetch } = createClassicJoinedGroup({
        leaveGroup,
        leaveGroupTimeout: 500,
        logger,
      });

      await consumerGroup.joinAndSync();
      await consumerGroup.fetch('1');
      await expect(consumerGroup.leave()).rejects.toThrow('coordinator unavailable');

      expect(consumerGroup.memberId).toBeNull();
      expect(consumerGroup.nextHeartbeatAt).toBe(Infinity);
      expect(warnings).toHaveLength(0);
      expect(brokerFetch).toHaveBeenNthCalledWith(
        2,
        expect.objectContaining({ sessionId: 42, sessionEpoch: -1, topics: [], forgottenTopics: [] }),
      );
    });

    it('bounds a hanging fetch-session close in parallel with LeaveGroup so leave() finishes within one leaveGroupTimeout', async () => {
      vi.useFakeTimers();
      const leaveGroup = vi.fn(() => new Promise<void>(() => undefined));
      const brokerFetch = vi
        .fn()
        .mockResolvedValueOnce({ responses: [], sessionId: 42 })
        .mockImplementationOnce(() => new Promise(() => undefined));
      const { logger, warnings } = createSpyLogger();
      const broker = withSend({ fetch: brokerFetch });
      const coordinator = withSend({
        joinGroup: vi.fn(async () => ({
          generationId: 1,
          leaderId: 'other-member',
          memberId: 'member-1',
          members: [],
          groupProtocol: 'eager',
        })),
        syncGroup: vi.fn(async () => ({
          memberAssignment: MemberAssignment.encode({ version: 0, assignment: { topic1: [0] } }),
        })),
        offsetFetch: vi.fn(async () => ({
          groups: [{ groupId: 'group', topics: [{ topic: 'topic1', partitions: [{ partition: 0, offset: 0n }] }] }],
        })),
        isConnected: () => true,
        leaveGroup,
      });
      const consumerGroup = createGroup({
        logger,
        leaveGroupTimeout: 250,
        cluster: withSend({
          findGroupCoordinator: vi.fn(async () => coordinator),
          ...topicPartitionMetadataCalls([{ partitionId: 0, leader: 1 }]),
          findTopicId: vi.fn(() => undefined),
          findBroker: vi.fn(async () => broker),
          refreshMetadataIfNecessary: vi.fn(async () => undefined),
          fetchTopicsOffset: vi.fn(async () => [{ topic: 'topic1', partitions: [{ partition: 0, offset: 0n }] }]),
          defaultOffset: vi.fn(() => 0n),
          ...committedOffsetCalls(),
        }) as unknown as Cluster,
        assigners: [
          {
            name: 'eager',
            version: 0,
            protocolType: 'eager',
            assign: vi.fn(async () => []),
            protocol: vi.fn(() => ({ name: 'eager', metadata: Buffer.alloc(0) })),
          },
        ],
      });

      await consumerGroup.joinAndSync();
      await consumerGroup.fetch('1');

      const leaving = consumerGroup.leave();
      let done = false;
      void leaving.then(() => {
        done = true;
      });

      await vi.advanceTimersByTimeAsync(249);
      expect(done).toBe(false);

      await vi.advanceTimersByTimeAsync(1);
      await leaving;
      expect(done).toBe(true);
      expect(warnings).toHaveLength(1);
      expect(broker.send).toHaveBeenLastCalledWith(
        Fetch,
        expect.objectContaining({ sessionId: 42, sessionEpoch: -1 }),
        { requestTimeout: 250 },
      );
      expect(vi.getTimerCount()).toBe(0);
    });

    it('leaves behavior unchanged when leaveGroupTimeout is undefined', async () => {
      vi.useFakeTimers();
      const leaveGroup = vi.fn(async () => undefined);
      const { logger, warnings } = createSpyLogger();
      const { consumerGroup, coordinator } = createClassicJoinedGroup({
        leaveGroup,
        leaveGroupTimeout: undefined,
        logger,
      });

      await consumerGroup.joinAndSync();
      await consumerGroup.leave();

      expect(coordinator.send).toHaveBeenLastCalledWith(
        LeaveGroup,
        { groupId: 'group', memberId: 'member-1', groupInstanceId: null },
        undefined,
      );
      expect(warnings).toHaveLength(0);
      expect(vi.getTimerCount()).toBe(0);
    });

    it('does not warn or leak timers for classic static members or assign mode when leaveGroupTimeout is set', async () => {
      vi.useFakeTimers();
      const leaveGroup = vi.fn(async () => undefined);
      const { logger, warnings } = createSpyLogger();
      const coordinator = withSend({
        joinGroup: vi.fn(async () => ({
          generationId: 1,
          leaderId: 'other-member',
          memberId: 'static-member-1',
          members: [],
          groupProtocol: 'eager',
        })),
        syncGroup: vi.fn(async () => ({
          memberAssignment: MemberAssignment.encode({ version: 0, assignment: { topic1: [0] } }),
        })),
        leaveGroup,
      });
      const staticGroup = createGroup({
        logger,
        groupInstanceId: 'worker-1',
        leaveGroupTimeout: 200,
        cluster: withSend({
          findGroupCoordinator: vi.fn(async () => coordinator),
          findTopicPartitionMetadata: vi.fn(() => [{ partitionId: 0 }]),
          ...committedOffsetCalls(),
        }) as unknown as Cluster,
        assigners: [
          {
            name: 'eager',
            version: 0,
            protocolType: 'eager',
            assign: vi.fn(async () => []),
            protocol: vi.fn(() => ({ name: 'eager', metadata: Buffer.alloc(0) })),
          },
        ],
      });

      await staticGroup.joinAndSync();
      await staticGroup.leave();
      expect(leaveGroup).not.toHaveBeenCalled();
      expect(staticGroup.memberId).toBeNull();
      expect(warnings).toHaveLength(0);
      expect(vi.getTimerCount()).toBe(0);

      const assignGroup = createGroup({
        logger,
        leaveGroupTimeout: 200,
        assignedPartitions: [{ topic: 'topic1', partitions: [0] }],
        cluster: withSend({
          refreshMetadata: vi.fn(async () => undefined),
          findTopicPartitionMetadata: vi.fn(() => [{ partitionId: 0 }]),
        }) as unknown as Cluster,
      });
      await assignGroup.joinAndSync();
      await assignGroup.leave();
      expect(warnings).toHaveLength(0);
      expect(vi.getTimerCount()).toBe(0);
    });

    it('clamps leaveGroupTimeout above INT_32_MAX_VALUE without firing immediately', async () => {
      vi.useFakeTimers();
      let resolveLeave!: () => void;
      const leaveGroup = vi.fn(
        () =>
          new Promise<void>((resolve) => {
            resolveLeave = resolve;
          }),
      );
      const { logger, warnings } = createSpyLogger();
      const { consumerGroup } = createClassicJoinedGroup({
        leaveGroup,
        leaveGroupTimeout: 3_000_000_000,
        logger,
      });

      await consumerGroup.joinAndSync();
      const leaving = consumerGroup.leave();
      await vi.advanceTimersByTimeAsync(1_000);
      expect(warnings).toHaveLength(0);

      resolveLeave();
      await leaving;
      expect(warnings).toHaveLength(0);
      expect(vi.getTimerCount()).toBe(0);
    });

    it('passes leaveGroupTimeout to ConsumerGroupHeartbeat on leave, handles KafkaRequestTimeoutError, and resets state on error', async () => {
      const coordinator = withSend({
        consumerGroupHeartbeat: vi
          .fn()
          .mockResolvedValueOnce({
            memberId: 'dynamic-member',
            memberEpoch: 1,
            heartbeatIntervalMs: 5_000,
            assignment: null,
          })
          .mockRejectedValueOnce(
            new KafkaRequestTimeoutError('Request ConsumerGroupHeartbeat timed out', {
              broker: 'localhost:9092',
              correlationId: 2,
              createdAt: Date.now(),
            }),
          ),
      });
      const { logger, warnings } = createSpyLogger();
      const cluster = withSend({
        findGroupCoordinator: vi.fn(async () => coordinator),
        findTopicPartitionMetadata: vi.fn(() => [{ partitionId: 0 }]),
        ...committedOffsetCalls(),
        refreshMetadata: vi.fn(async () => undefined),
        refreshStaleMetadata: vi.fn(async () => undefined),
      }) as unknown as Cluster;
      const consumerGroup = createGroup({
        cluster,
        groupProtocol: 'consumer',
        leaveGroupTimeout: 300,
        logger,
      });

      await consumerGroup.joinAndSync();
      await expect(consumerGroup.leave()).resolves.toBeUndefined();

      expect(coordinator.send).toHaveBeenLastCalledWith(
        ConsumerGroupHeartbeat,
        { groupId: 'group', memberId: 'dynamic-member', memberEpoch: -1, instanceId: null },
        { requestTimeout: 300 },
      );
      expect(consumerGroup.generationId).toBe(0);
      expect(consumerGroup.nextHeartbeatAt).toBe(Infinity);
      expect(warnings).toHaveLength(1);

      // Non-timeout leave error still resets local membership state.
      const failingCoordinator = withSend({
        consumerGroupHeartbeat: vi
          .fn()
          .mockResolvedValueOnce({
            memberId: 'dynamic-member-2',
            memberEpoch: 1,
            heartbeatIntervalMs: 5_000,
            assignment: null,
          })
          .mockRejectedValueOnce(new KafkaError('coordinator unavailable')),
      });
      const failingGroup = createGroup({
        cluster: withSend({
          findGroupCoordinator: vi.fn(async () => failingCoordinator),
          findTopicPartitionMetadata: vi.fn(() => [{ partitionId: 0 }]),
          ...committedOffsetCalls(),
          refreshMetadata: vi.fn(async () => undefined),
          refreshStaleMetadata: vi.fn(async () => undefined),
        }) as unknown as Cluster,
        groupProtocol: 'consumer',
        leaveGroupTimeout: 300,
        logger,
      });

      await failingGroup.joinAndSync();
      await expect(failingGroup.leave()).rejects.toThrow('coordinator unavailable');
      expect(failingGroup.generationId).toBe(0);
      expect(failingGroup.nextHeartbeatAt).toBe(Infinity);
    });

    it('bounds a hanging KIP-848 consumer-protocol leave heartbeat and closes fetch sessions', async () => {
      vi.useFakeTimers();
      const consumerGroupHeartbeat = vi
        .fn()
        .mockResolvedValueOnce({
          memberId: 'dynamic-member',
          memberEpoch: 1,
          heartbeatIntervalMs: 5_000,
          assignment: null,
        })
        .mockImplementationOnce(() => new Promise(() => undefined));
      const { logger, warnings } = createSpyLogger();
      const cluster = withSend({
        findGroupCoordinator: vi.fn(async () => withSend({ consumerGroupHeartbeat })),
        findTopicPartitionMetadata: vi.fn(() => [{ partitionId: 0 }]),
        ...committedOffsetCalls(),
        refreshMetadata: vi.fn(async () => undefined),
        refreshStaleMetadata: vi.fn(async () => undefined),
      }) as unknown as Cluster;
      const consumerGroup = createGroup({
        cluster,
        groupProtocol: 'consumer',
        leaveGroupTimeout: 200,
        logger,
      });

      await consumerGroup.joinAndSync();

      const leaving = consumerGroup.leave();
      await vi.advanceTimersByTimeAsync(200);
      await leaving;

      expect(consumerGroup.nextHeartbeatAt).toBe(Infinity);
      expect(warnings).toHaveLength(1);
      expect(warnings[0]?.extra).toMatchObject({
        groupId: 'group',
        memberId: 'dynamic-member',
        leaveGroupTimeout: 200,
      });
    });

    it('unblocks Broker.disconnect() promptly when a real coordinator socket hangs on LeaveGroup', async () => {
      let receivedBytes = 0;
      const sockets = new Set<net.Socket>();
      const server = net.createServer((socket) => {
        sockets.add(socket);
        socket.on('data', (chunk) => {
          receivedBytes += chunk.length;
        });
        socket.on('close', () => sockets.delete(socket));
      });
      await new Promise<void>((resolve) => server.listen(0, '127.0.0.1', resolve));
      const { port } = server.address() as net.AddressInfo;

      const { logger, warnings } = createSpyLogger();
      const connectionPool = new ConnectionPool({
        host: '127.0.0.1',
        port,
        logger: silentLogger,
        socketFactory: createDefaultSocketFactory(),
        connectionTimeout: 1_000,
        requestTimeout: 30_000,
        enforceRequestTimeout: true,
      });
      const broker = new Broker({
        connectionPool,
        logger: silentLogger,
        versions: { [API_KEYS.LeaveGroup]: { minVersion: 0, maxVersion: 0 } },
      });

      try {
        await broker.connect();
        const realSend = broker.send.bind(broker);
        vi.spyOn(broker, 'send').mockImplementation((family, options, sendOptions) => {
          if (family.apiKey === API_KEYS.JoinGroup) {
            return Promise.resolve({
              generationId: 1,
              leaderId: 'other-member',
              memberId: 'member-1',
              members: [],
              groupProtocol: 'eager',
            } as never);
          }
          if (family.apiKey === API_KEYS.SyncGroup) {
            return Promise.resolve({
              memberAssignment: MemberAssignment.encode({ version: 0, assignment: { topic1: [0] } }),
            } as never);
          }
          return realSend(family, options, sendOptions);
        });

        const consumerGroup = createGroup({
          logger,
          leaveGroupTimeout: 50,
          cluster: withSend({
            findGroupCoordinator: vi.fn(async () => broker),
            findTopicPartitionMetadata: vi.fn(() => [{ partitionId: 0 }]),
            ...committedOffsetCalls(),
          }) as unknown as Cluster,
          assigners: [
            {
              name: 'eager',
              version: 0,
              protocolType: 'eager',
              assign: vi.fn(async () => []),
              protocol: vi.fn(() => ({ name: 'eager', metadata: Buffer.alloc(0) })),
            },
          ],
        });

        await consumerGroup.joinAndSync();

        const startedAt = performance.now();
        await consumerGroup.leave();
        await broker.disconnect();
        const elapsedMs = performance.now() - startedAt;

        await vi.waitFor(() => {
          expect(receivedBytes).toBeGreaterThan(0);
        });
        expect(elapsedMs).toBeLessThan(2_000);
        expect(warnings).toHaveLength(1);
        expect(warnings[0]?.extra).toMatchObject({ groupId: 'group', memberId: 'member-1', leaveGroupTimeout: 50 });
      } finally {
        for (const socket of sockets) socket.destroy();
        await new Promise<void>((resolve) => server.close(() => resolve()));
      }
    });
  });

  describe('commitLingerMs', () => {
    afterEach(() => {
      vi.useRealTimers();
    });

    function createCoalescingClassicGroup({
      commitLingerMs,
      assignment = { topic1: [0, 1] },
      offsetCommit = vi.fn(async () => undefined),
      joinGroup,
      syncGroup,
      leaveGroup = vi.fn(async () => undefined),
      retry = { retries: 1, initialRetryTime: 10 },
      onPartitionsRevoked,
    }: {
      commitLingerMs?: number;
      assignment?: Record<string, number[]>;
      offsetCommit?: ReturnType<typeof vi.fn>;
      joinGroup?: ReturnType<typeof vi.fn>;
      syncGroup?: ReturnType<typeof vi.fn>;
      leaveGroup?: ReturnType<typeof vi.fn>;
      retry?: { retries: number; initialRetryTime?: number };
      onPartitionsRevoked?: (partitions: { topic: string; partition: number }[]) => void | Promise<void>;
    } = {}) {
      let currentGeneration = 0;
      const joinGroupMock =
        joinGroup ??
        vi.fn(async () => ({
          generationId: ++currentGeneration,
          leaderId: 'other-member',
          memberId: 'member-1',
          members: [],
          groupProtocol: 'eager',
        }));
      const syncGroupMock =
        syncGroup ??
        vi.fn(async () => ({
          memberAssignment: MemberAssignment.encode({ version: 0, assignment }),
        }));
      const coordinator = withSend({
        nodeId: 1,
        isConnected: () => true,
        joinGroup: joinGroupMock,
        syncGroup: syncGroupMock,
        leaveGroup,
        offsetCommit,
      });

      const partitionMetadata = Object.values(assignment)
        .flat()
        .map((partitionId) => ({ partitionId, leader: 1 }));
      const consumerGroup = createGroup({
        commitLingerMs,
        retry,
        onPartitionsRevoked,
        cluster: withSend({
          findGroupCoordinator: vi.fn(async () => coordinator),
          findBroker: vi.fn(async () => coordinator),
          ...topicPartitionMetadataCalls(partitionMetadata),
          findTopicId: vi.fn(() => undefined),
          recover: vi.fn(async () => undefined),
          ...committedOffsetCalls(),
        }) as unknown as Cluster,
        assigners: [
          {
            name: 'eager',
            version: 0,
            protocolType: 'eager',
            assign: vi.fn(async () => []),
            protocol: vi.fn(() => ({ name: 'eager', metadata: Buffer.alloc(0) })),
          },
        ],
      });

      return {
        consumerGroup,
        coordinator,
        offsetCommit,
        joinGroup: joinGroupMock,
        syncGroup: syncGroupMock,
        leaveGroup,
      };
    }

    it('coalesces manual commits within commitLingerMs into one OffsetCommit with the highest offset per partition', async () => {
      vi.useFakeTimers();
      const { consumerGroup, offsetCommit } = createCoalescingClassicGroup({ commitLingerMs: 30 });
      await consumerGroup.joinAndSync();

      const p1 = consumerGroup.enqueueCommitOffsets({
        topics: [{ topic: 'topic1', partitions: [{ partition: 0, offset: 5n, metadata: 'a' }] }],
      });
      const p2 = consumerGroup.enqueueCommitOffsets({
        topics: [{ topic: 'topic1', partitions: [{ partition: 0, offset: 9n, metadata: 'b' }] }],
      });
      const p3 = consumerGroup.enqueueCommitOffsets({
        topics: [{ topic: 'topic1', partitions: [{ partition: 1, offset: 4n, metadata: null }] }],
      });

      expect(offsetCommit).not.toHaveBeenCalled();
      await vi.advanceTimersByTimeAsync(30);
      await Promise.all([p1, p2, p3]);

      expect(offsetCommit).toHaveBeenCalledTimes(1);
      expect(offsetCommit).toHaveBeenCalledWith(
        expect.objectContaining({
          groupId: 'group',
          memberId: 'member-1',
          groupGenerationId: 1,
          topics: [
            {
              topic: 'topic1',
              topicId: undefined,
              partitions: [
                { partition: 0, offset: 9n, metadata: 'b' },
                { partition: 1, offset: 4n, metadata: null },
              ],
            },
          ],
        }),
      );
    });

    it('retries a coalesced batch once and drops partitions revoked during retry backoff', async () => {
      vi.useFakeTimers();
      const offsetCommit = vi
        .fn()
        .mockRejectedValueOnce(new KafkaError('transient commit failure'))
        .mockResolvedValueOnce(undefined);
      const { consumerGroup } = createCoalescingClassicGroup({
        commitLingerMs: 20,
        offsetCommit,
        retry: { retries: 2, initialRetryTime: 50 },
      });
      await consumerGroup.joinAndSync();

      const p1 = consumerGroup.enqueueCommitOffsets({
        topics: [{ topic: 'topic1', partitions: [{ partition: 0, offset: 10n }] }],
      });
      const p2 = consumerGroup.enqueueCommitOffsets({
        topics: [{ topic: 'topic1', partitions: [{ partition: 1, offset: 20n }] }],
      });

      await vi.advanceTimersByTimeAsync(20);
      expect(offsetCommit).toHaveBeenCalledTimes(1);

      // Partition 0 is revoked while waiting for retry backoff.
      consumerGroup.offsetTracker.updateAssignment({ topic1: [1] });

      await vi.advanceTimersByTimeAsync(200);
      await Promise.all([p1, p2]);

      expect(offsetCommit).toHaveBeenCalledTimes(2);
      expect(offsetCommit).toHaveBeenLastCalledWith(
        expect.objectContaining({
          topics: [{ topic: 'topic1', topicId: undefined, partitions: [{ partition: 1, offset: 20n }] }],
        }),
      );
    });

    it('flushes the pending batch before JoinGroup on rebalance', async () => {
      vi.useFakeTimers();
      const order: string[] = [];
      let joins = 0;
      const offsetCommit = vi.fn(async () => {
        order.push('offsetCommit');
      });
      const joinGroup = vi.fn(async () => {
        joins += 1;
        order.push(`joinGroup:${joins}`);
        return {
          generationId: joins,
          leaderId: 'other-member',
          memberId: 'member-1',
          members: [],
          groupProtocol: 'eager',
        };
      });
      const { consumerGroup } = createCoalescingClassicGroup({
        commitLingerMs: 5_000,
        offsetCommit,
        joinGroup,
      });
      await consumerGroup.joinAndSync();

      const pending = consumerGroup.enqueueCommitOffsets({
        topics: [{ topic: 'topic1', partitions: [{ partition: 0, offset: 15n }] }],
      });
      expect(offsetCommit).not.toHaveBeenCalled();

      await consumerGroup.joinAndSync();
      await pending;

      expect(order).toEqual(['joinGroup:1', 'offsetCommit', 'joinGroup:2']);
      expect(offsetCommit).toHaveBeenCalledWith(
        expect.objectContaining({
          groupGenerationId: 1,
          topics: [{ topic: 'topic1', topicId: undefined, partitions: [{ partition: 0, offset: 15n }] }],
        }),
      );
    });

    it('flushes pending commits before leave() even when shuttingDown is true', async () => {
      vi.useFakeTimers();
      const order: string[] = [];
      const offsetCommit = vi.fn(async () => {
        order.push('offsetCommit');
      });
      const leaveGroup = vi.fn(async () => {
        order.push('leaveGroup');
      });
      const { consumerGroup } = createCoalescingClassicGroup({
        commitLingerMs: 10_000,
        offsetCommit,
        leaveGroup,
      });
      await consumerGroup.joinAndSync();

      const p1 = consumerGroup.enqueueCommitOffsets({
        topics: [{ topic: 'topic1', partitions: [{ partition: 0, offset: 7n }] }],
      });
      const p2 = consumerGroup.enqueueCommitOffsets({
        topics: [{ topic: 'topic1', partitions: [{ partition: 0, offset: 11n }] }],
      });

      consumerGroup.shuttingDown = true;
      await consumerGroup.leave();
      await Promise.all([p1, p2]);

      expect(order).toEqual(['offsetCommit', 'leaveGroup']);
      expect(offsetCommit).toHaveBeenCalledTimes(1);
      expect(offsetCommit).toHaveBeenCalledWith(
        expect.objectContaining({
          topics: [{ topic: 'topic1', topicId: undefined, partitions: [{ partition: 0, offset: 11n }] }],
        }),
      );
    });

    it('drops lost partitions without sending OffsetCommit on notifyPartitionsLost()', async () => {
      vi.useFakeTimers();
      const { consumerGroup, offsetCommit } = createCoalescingClassicGroup({ commitLingerMs: 5_000 });
      await consumerGroup.joinAndSync();

      const pending = consumerGroup.enqueueCommitOffsets({
        topics: [{ topic: 'topic1', partitions: [{ partition: 0, offset: 33n }] }],
      });

      await consumerGroup.notifyPartitionsLost();
      await expect(pending).resolves.toBeUndefined();
      expect(offsetCommit).not.toHaveBeenCalled();
    });

    it('flushes pending commits before KIP-848 revocation and sends commits made inside onPartitionsRevoked immediately', async () => {
      vi.useFakeTimers();
      const topicId = Buffer.from('0123456789abcdef');
      const order: string[] = [];
      const offsetCommit = vi.fn(
        async ({ topics }: { topics: { partitions: { partition: number; offset: bigint }[] }[] }) => {
          const offsets = topics.flatMap((t) => t.partitions.map((p) => `${p.partition}:${p.offset}`));
          order.push(`offsetCommit(${offsets.join(',')})`);
        },
      );
      const consumerGroupHeartbeat = vi
        .fn()
        // Initial join -> assigned [0, 1] at epoch 1
        .mockResolvedValueOnce({
          memberId: 'member-1',
          memberEpoch: 1,
          heartbeatIntervalMs: 5_000,
          assignment: { topicPartitions: [{ topicId, partitions: [0, 1] }] },
        })
        // Ack initial assignment
        .mockResolvedValueOnce({
          memberId: 'member-1',
          memberEpoch: 1,
          heartbeatIntervalMs: 5_000,
          assignment: null,
        })
        // Rebalance -> revokes partition 0, keeps partition 1 at epoch 2
        .mockResolvedValueOnce({
          memberId: 'member-1',
          memberEpoch: 2,
          heartbeatIntervalMs: 5_000,
          assignment: { topicPartitions: [{ topicId, partitions: [1] }] },
        })
        // Ack revocation
        .mockResolvedValueOnce({
          memberId: 'member-1',
          memberEpoch: 2,
          heartbeatIntervalMs: 5_000,
          assignment: null,
        });

      const coordinator = withSend({
        nodeId: 1,
        isConnected: () => true,
        consumerGroupHeartbeat,
        offsetCommit,
      });

      const consumerGroup: ConsumerGroup = createGroup({
        groupProtocol: 'consumer',
        commitLingerMs: 10_000,
        onPartitionsRevoked: async (revoked) => {
          order.push(`revoked(${revoked.map((p) => p.partition).join(',')})`);
          // Must send immediately without waiting 10_000ms.
          await consumerGroup.enqueueCommitOffsets({
            topics: [{ topic: 'topic1', partitions: [{ partition: 0, offset: 50n }] }],
          });
        },
        cluster: withSend({
          findGroupCoordinator: vi.fn(async () => coordinator),
          findBroker: vi.fn(async () => coordinator),
          refreshMetadata: vi.fn(async () => undefined),
          ...topicPartitionMetadataCalls([
            { partitionId: 0, leader: 1 },
            { partitionId: 1, leader: 1 },
          ]),
          findTopicId: vi.fn(() => topicId),
          ...committedOffsetCalls(),
        }) as unknown as Cluster,
      });

      await consumerGroup.joinAndSync();

      const pendingBeforeRebalance = consumerGroup.enqueueCommitOffsets({
        topics: [{ topic: 'topic1', partitions: [{ partition: 0, offset: 49n }] }],
      });

      await vi.advanceTimersByTimeAsync(5_000);
      await consumerGroup.heartbeat();
      await pendingBeforeRebalance;

      expect(order).toEqual(['offsetCommit(0:49)', 'revoked(0)', 'offsetCommit(0:50)']);
    });

    it('coalesces manual commits in assign mode and flushes on leave()', async () => {
      vi.useFakeTimers();
      const offsetCommit = vi.fn(async () => undefined);
      const coordinator = withSend({
        nodeId: 1,
        isConnected: () => true,
        offsetCommit,
      });
      const consumerGroup = createGroup({
        groupId: 'assign-group',
        assignedPartitions: [{ topic: 'topic1', partitions: [0, 1] }],
        commitLingerMs: 1_000,
        cluster: withSend({
          findGroupCoordinator: vi.fn(async () => coordinator),
          refreshMetadata: vi.fn(async () => undefined),
          findTopicPartitionMetadata: vi.fn(() => [{ partitionId: 0 }, { partitionId: 1 }]),
          findTopicId: vi.fn(() => undefined),
          ...committedOffsetCalls(),
        }) as unknown as Cluster,
      });
      await consumerGroup.joinAndSync();

      const p1 = consumerGroup.enqueueCommitOffsets({
        topics: [{ topic: 'topic1', partitions: [{ partition: 0, offset: 3n }] }],
      });
      const p2 = consumerGroup.enqueueCommitOffsets({
        topics: [{ topic: 'topic1', partitions: [{ partition: 0, offset: 8n }] }],
      });

      expect(offsetCommit).not.toHaveBeenCalled();
      await consumerGroup.leave();
      await Promise.all([p1, p2]);

      expect(offsetCommit).toHaveBeenCalledTimes(1);
      expect(offsetCommit).toHaveBeenCalledWith(
        expect.objectContaining({
          groupId: 'assign-group',
          memberId: '',
          groupGenerationId: -1,
          topics: [{ topic: 'topic1', topicId: undefined, partitions: [{ partition: 0, offset: 8n }] }],
        }),
      );
    });

    it('sends each manual commit immediately when commitLingerMs is 0 (default)', async () => {
      const { consumerGroup, offsetCommit } = createCoalescingClassicGroup({ commitLingerMs: 0 });
      await consumerGroup.joinAndSync();

      await Promise.all([
        consumerGroup.enqueueCommitOffsets({
          topics: [{ topic: 'topic1', partitions: [{ partition: 0, offset: 1n }] }],
        }),
        consumerGroup.enqueueCommitOffsets({
          topics: [{ topic: 'topic1', partitions: [{ partition: 0, offset: 2n }] }],
        }),
      ]);

      expect(offsetCommit).toHaveBeenCalledTimes(2);
    });

    it('bails immediately without retrying when a coalesced commit throws KafkaNotImplemented', async () => {
      vi.useFakeTimers();
      const notImplemented = new Error('OffsetCommit not implemented');
      notImplemented.name = 'KafkaNotImplemented';
      const offsetCommit = vi.fn(async () => {
        throw notImplemented;
      });
      const { consumerGroup } = createCoalescingClassicGroup({
        commitLingerMs: 20,
        offsetCommit,
        retry: { retries: 3, initialRetryTime: 10 },
      });
      await consumerGroup.joinAndSync();

      const p1 = consumerGroup.enqueueCommitOffsets({
        topics: [{ topic: 'topic1', partitions: [{ partition: 0, offset: 1n }] }],
      });
      const p2 = consumerGroup.enqueueCommitOffsets({
        topics: [{ topic: 'topic1', partitions: [{ partition: 1, offset: 2n }] }],
      });
      const settled = Promise.allSettled([p1, p2]);

      await vi.advanceTimersByTimeAsync(20);
      expect(await settled).toEqual([
        { status: 'rejected', reason: notImplemented },
        { status: 'rejected', reason: notImplemented },
      ]);
      expect(offsetCommit).toHaveBeenCalledTimes(1);
    });

    it('rejects all callers if the shutdown flush fails while still completing leave()', async () => {
      vi.useFakeTimers();
      const failure = new Error('broker closed during shutdown');
      const offsetCommit = vi.fn(async () => {
        throw failure;
      });
      const leaveGroup = vi.fn(async () => undefined);
      const { consumerGroup } = createCoalescingClassicGroup({
        commitLingerMs: 10_000,
        offsetCommit,
        leaveGroup,
        retry: { retries: 3, initialRetryTime: 10 },
      });
      await consumerGroup.joinAndSync();

      const p1 = consumerGroup.enqueueCommitOffsets({
        topics: [{ topic: 'topic1', partitions: [{ partition: 0, offset: 5n }] }],
      });
      const p2 = consumerGroup.enqueueCommitOffsets({
        topics: [{ topic: 'topic1', partitions: [{ partition: 0, offset: 8n }] }],
      });
      const settled = Promise.allSettled([p1, p2]);

      consumerGroup.shuttingDown = true;
      await expect(consumerGroup.leave()).resolves.toBeUndefined();

      expect(await settled).toEqual([
        { status: 'rejected', reason: failure },
        { status: 'rejected', reason: failure },
      ]);
      expect(offsetCommit).toHaveBeenCalledTimes(1);
      expect(leaveGroup).toHaveBeenCalledTimes(1);
    });
  });
});
