import type { AddressInfo } from 'node:net';
import { describe, expect, it, vi } from 'vitest';
import { createStudioServer } from '../create-server';
import { AdminPool } from '../kafka/admin-pool';
import { createFakeAdmin, type FakeAdminOverrides } from '../kafka/create-fake-admin';
import { Router } from '../router';
import { registerGroupRoutes, type GroupsRouteContext } from './groups';

function buildContext(overrides: FakeAdminOverrides = {}): GroupsRouteContext {
  const pool = new AdminPool(() => ({
    admin: () => createFakeAdmin({ connect: async () => {}, disconnect: async () => {}, ...overrides }),
  }));
  return { pool, getActiveProfile: () => null };
}

async function withServer<T>(context: GroupsRouteContext, run: (baseUrl: string) => Promise<T>): Promise<T> {
  const router = new Router();
  registerGroupRoutes(router, context);
  const server = createStudioServer({ router });

  await new Promise<void>((resolve) => server.listen(0, '127.0.0.1', resolve));
  const { port } = server.address() as AddressInfo;
  try {
    return await run(`http://127.0.0.1:${String(port)}`);
  } finally {
    server.closeAllConnections();
    await new Promise<void>((resolve) => server.close(() => resolve()));
  }
}

function protocolError(type: string, message: string): Error {
  return Object.assign(new Error(message), { name: 'KafkaProtocolError', type });
}

function deleteGroupsError(groups: { groupId: string; errorCode: number; error: Error }[]): Error {
  return Object.assign(new Error('Error in DeleteGroups'), { name: 'KafkaDeleteGroupsError', groups });
}

const classicMember = {
  memberId: 'm1',
  clientId: 'c1',
  clientHost: 'localhost',
  memberMetadata: Buffer.alloc(0),
  memberAssignment: Buffer.alloc(0),
};

describe('registerGroupRoutes', () => {
  it('GET /api/groups lists only consumer-protocol groups, with one ListGroups call', async () => {
    const context = buildContext({
      listGroups: async () => ({
        groups: [
          { groupId: 'checkout', protocolType: 'consumer', groupState: 'Stable' },
          { groupId: 'shares', protocolType: 'share' },
        ],
      }),
    });

    await withServer(context, async (baseUrl) => {
      const res = await fetch(`${baseUrl}/api/groups`);
      expect(res.status).toBe(200);
      await expect(res.json()).resolves.toEqual({ groups: [{ groupId: 'checkout', protocolType: 'consumer' }] });
    });
  });

  it('GET /api/groups?summary=true adds state, assigner, members and total lag from batched reads', async () => {
    const listConsumerGroupOffsets = vi.fn(async () => ({
      groups: [
        {
          groupId: 'checkout',
          topics: [
            {
              topic: 'orders',
              partitions: [
                { partition: 0, offset: 5n, metadata: null },
                { partition: 1, offset: 1n, metadata: null },
              ],
            },
          ],
        },
        { groupId: 'billing', topics: [] },
      ],
    }));
    const fetchTopicOffsets = vi.fn(async () => [
      { partition: 0, offset: 10n, high: 10n, low: 0n },
      { partition: 1, offset: 3n, high: 3n, low: 0n },
    ]);
    const context = buildContext({
      listGroups: async () => ({
        groups: [
          { groupId: 'checkout', protocolType: 'consumer', groupState: 'Stable' },
          { groupId: 'billing', protocolType: 'consumer' },
          { groupId: 'shares', protocolType: 'share' },
        ],
      }),
      describeGroups: async () => ({
        groups: [
          {
            errorCode: 0,
            groupId: 'checkout',
            state: 'Stable',
            protocolType: 'consumer',
            protocol: 'range',
            members: [classicMember],
          },
          { errorCode: 0, groupId: 'billing', state: 'Empty', protocolType: 'consumer', protocol: '', members: [] },
        ],
      }),
      listConsumerGroupOffsets,
      fetchTopicOffsets,
    });

    await withServer(context, async (baseUrl) => {
      const res = await fetch(`${baseUrl}/api/groups?summary=true`);
      expect(res.status).toBe(200);
      await expect(res.json()).resolves.toEqual({
        groups: [
          {
            groupId: 'checkout',
            protocolType: 'consumer',
            state: 'Stable',
            assigner: 'range',
            memberCount: 1,
            totalLag: '7',
          },
          {
            groupId: 'billing',
            protocolType: 'consumer',
            state: 'Empty',
            assigner: '',
            memberCount: 0,
            totalLag: null,
          },
        ],
      });
    });
    expect(listConsumerGroupOffsets).toHaveBeenCalledWith({
      groups: [{ groupId: 'checkout' }, { groupId: 'billing' }],
    });
    expect(fetchTopicOffsets).toHaveBeenCalledTimes(1);
  });

  it('GET /api/groups?summary=true reads group by group after a protocol error, leaving unreadable figures null', async () => {
    const describeGroups = vi.fn(async (groupIds: string[]) => {
      if (groupIds.length > 1 || groupIds[0] === 'new-protocol') throw protocolError('GROUP_ID_NOT_FOUND', 'not found');
      return {
        groups: [
          {
            errorCode: 0,
            groupId: 'checkout',
            state: 'Stable',
            protocolType: 'consumer',
            protocol: 'range',
            members: [],
          },
        ],
      };
    });
    const context = buildContext({
      listGroups: async () => ({
        groups: [
          { groupId: 'checkout', protocolType: 'consumer' },
          { groupId: 'new-protocol', protocolType: 'consumer', groupState: 'Stable' },
        ],
      }),
      describeGroups,
      listConsumerGroupOffsets: async () => {
        throw protocolError('GROUP_AUTHORIZATION_FAILED', 'denied');
      },
      fetchOffsets: async ({ groupId }) => {
        if (groupId === 'new-protocol') throw protocolError('GROUP_AUTHORIZATION_FAILED', 'denied');
        return [{ topic: 'orders', partitions: [{ partition: 0, offset: 2n, metadata: null }] }];
      },
      fetchTopicOffsets: async () => [{ partition: 0, offset: 10n, high: 10n, low: 0n }],
    });

    await withServer(context, async (baseUrl) => {
      const res = await fetch(`${baseUrl}/api/groups?summary=true`);
      expect(res.status).toBe(200);
      await expect(res.json()).resolves.toEqual({
        groups: [
          {
            groupId: 'checkout',
            protocolType: 'consumer',
            state: 'Stable',
            assigner: 'range',
            memberCount: 0,
            totalLag: '8',
          },
          {
            groupId: 'new-protocol',
            protocolType: 'consumer',
            state: 'Stable',
            assigner: null,
            memberCount: null,
            totalLag: null,
          },
        ],
      });
    });
    expect(describeGroups).toHaveBeenCalledTimes(3);
  });

  it('GET /api/groups?summary=true does not fan out after a non-protocol failure, and a bad topic only blanks its own groups', async () => {
    const describeGroups = vi.fn(async () => {
      throw new Error('Request timed out');
    });
    const context = buildContext({
      listGroups: async () => ({
        groups: [
          { groupId: 'orders-reader', protocolType: 'consumer', groupState: 'Stable' },
          { groupId: 'audit-reader', protocolType: 'consumer', groupState: 'Stable' },
        ],
      }),
      describeGroups,
      listConsumerGroupOffsets: async () => ({
        groups: [
          {
            groupId: 'orders-reader',
            topics: [{ topic: 'orders', partitions: [{ partition: 0, offset: 1n, metadata: null }] }],
          },
          {
            groupId: 'audit-reader',
            topics: [{ topic: 'audit', partitions: [{ partition: 0, offset: 1n, metadata: null }] }],
          },
        ],
      }),
      fetchTopicOffsets: async (topic) => {
        if (topic === 'audit') throw protocolError('LEADER_NOT_AVAILABLE', 'no leader');
        return [{ partition: 0, offset: 4n, high: 4n, low: 0n }];
      },
    });

    await withServer(context, async (baseUrl) => {
      const res = await fetch(`${baseUrl}/api/groups?summary=true`);
      const body = (await res.json()) as {
        groups: { groupId: string; memberCount: number | null; totalLag: string | null }[];
      };
      expect(body.groups.map(({ groupId, memberCount, totalLag }) => ({ groupId, memberCount, totalLag }))).toEqual([
        { groupId: 'orders-reader', memberCount: null, totalLag: '3' },
        { groupId: 'audit-reader', memberCount: null, totalLag: null },
      ]);
    });
    expect(describeGroups).toHaveBeenCalledTimes(1);
  });

  it('GET /api/groups/:id returns members and computed per-partition lag', async () => {
    const context = buildContext({
      describeGroups: async () => ({
        groups: [
          {
            errorCode: 0,
            groupId: 'checkout',
            state: 'Stable',
            protocolType: 'consumer',
            protocol: 'range',
            members: [classicMember],
          },
        ],
      }),
      fetchOffsets: async () => [
        {
          topic: 'orders',
          partitions: [
            { partition: 0, offset: 5n, metadata: null },
            { partition: 1, offset: -1n, metadata: null },
          ],
        },
      ],
      fetchTopicOffsets: async () => [
        { partition: 0, offset: 10n, high: 10n, low: 0n },
        { partition: 1, offset: 3n, high: 3n, low: 0n },
      ],
    });

    await withServer(context, async (baseUrl) => {
      const res = await fetch(`${baseUrl}/api/groups/checkout`);
      expect(res.status).toBe(200);
      const body = (await res.json()) as {
        groupId: string;
        partitionLag: { partition: number; committedOffset: string | null; logEndOffset: string; lag: string | null }[];
      };
      expect(body.groupId).toBe('checkout');
      expect(body.partitionLag).toEqual([
        { topic: 'orders', partition: 0, committedOffset: '5', logEndOffset: '10', lag: '5' },
        { topic: 'orders', partition: 1, committedOffset: null, logEndOffset: '3', lag: null },
      ]);
    });
  });

  it('GET /api/groups/:id returns 404 when the group does not exist', async () => {
    const context = buildContext({
      describeGroups: async () => ({
        groups: [{ errorCode: 0, groupId: 'missing', state: 'Dead', protocolType: '', protocol: '', members: [] }],
      }),
    });

    await withServer(context, async (baseUrl) => {
      const res = await fetch(`${baseUrl}/api/groups/missing`);
      expect(res.status).toBe(404);
    });
  });

  it('GET /api/groups/:id returns 404 when DescribeGroups v6 reports GROUP_ID_NOT_FOUND', async () => {
    const context = buildContext({
      describeGroups: async () => {
        // Admin wraps the broker's non-retriable error, so its type is on `cause`.
        throw Object.assign(new Error('Group missing not found.'), {
          name: 'KafkaNonRetriableError',
          cause: { name: 'KafkaProtocolError', type: 'GROUP_ID_NOT_FOUND' },
        });
      },
    });

    await withServer(context, async (baseUrl) => {
      const res = await fetch(`${baseUrl}/api/groups/missing`);
      expect(res.status).toBe(404);
      const body = (await res.json()) as { error: { code: string } };
      expect(body.error.code).toBe('unknown_group');
    });
  });

  it('POST /api/groups/:id/offsets/reset resolves earliest/latest/offset/timestamp targets before committing', async () => {
    const setOffsets = vi.fn(async () => {});
    const context = buildContext({
      setOffsets,
      fetchTopicOffsets: async () => [
        { partition: 0, offset: 10n, high: 10n, low: 0n },
        { partition: 1, offset: 10n, high: 10n, low: 0n },
        { partition: 2, offset: 10n, high: 10n, low: 0n },
      ],
      fetchTopicOffsetsByTimestamp: async () => [{ partition: 2, offset: 4n }],
    });

    await withServer(context, async (baseUrl) => {
      const res = await fetch(`${baseUrl}/api/groups/checkout/offsets/reset`, {
        method: 'POST',
        headers: { 'content-type': 'application/json' },
        body: JSON.stringify({
          topic: 'orders',
          partitions: [
            { partition: 0, to: 'earliest' },
            { partition: 1, to: 'offset', offset: '7' },
            { partition: 2, to: 'timestamp', timestamp: 1_700_000_000_000 },
          ],
        }),
      });
      expect(res.status).toBe(200);
    });

    expect(setOffsets).toHaveBeenCalledWith({
      groupId: 'checkout',
      topic: 'orders',
      partitions: [
        { partition: 0, offset: 0n },
        { partition: 1, offset: 7n },
        { partition: 2, offset: 4n },
      ],
    });
  });

  it('DELETE /api/groups/:id deletes the group and returns 204', async () => {
    const deleteGroups = vi.fn(async () => [{ groupId: 'checkout', errorCode: 0 }]);
    const context = buildContext({ deleteGroups });

    await withServer(context, async (baseUrl) => {
      const res = await fetch(`${baseUrl}/api/groups/checkout`, { method: 'DELETE' });
      expect(res.status).toBe(204);
    });

    expect(deleteGroups).toHaveBeenCalledWith(['checkout']);
  });

  it.each([
    [69, 'GROUP_ID_NOT_FOUND', 'The group id was not found', 404, 'unknown_group'],
    [68, 'NON_EMPTY_GROUP', 'The group is not empty', 409, 'group_not_empty'],
    [134, 'GROUP_DELETION_FAILED', 'Streams topology plugin failed', 500, 'internal_error'],
  ])(
    'DELETE /api/groups/:id answers a group failing with code %i (%s) with its message',
    async (errorCode, type, message, status, code) => {
      const context = buildContext({
        deleteGroups: async () => {
          throw deleteGroupsError([{ groupId: 'checkout', errorCode, error: protocolError(type, message) }]);
        },
      });

      await withServer(context, async (baseUrl) => {
        const res = await fetch(`${baseUrl}/api/groups/checkout`, { method: 'DELETE' });
        expect(res.status).toBe(status);
        await expect(res.json()).resolves.toEqual({
          error: { code, message: `could not delete group "checkout": ${message}` },
        });
      });
    },
  );

  it('POST /api/groups/:id/members/remove removes the given members', async () => {
    const removeMembersFromConsumerGroup = vi.fn(async () => ({
      members: [{ memberId: 'm1', groupInstanceId: null, errorCode: 0 }],
    }));
    const context = buildContext({ removeMembersFromConsumerGroup });

    await withServer(context, async (baseUrl) => {
      const res = await fetch(`${baseUrl}/api/groups/checkout/members/remove`, {
        method: 'POST',
        headers: { 'content-type': 'application/json' },
        body: JSON.stringify({ members: [{ memberId: 'm1' }] }),
      });
      expect(res.status).toBe(200);
    });

    expect(removeMembersFromConsumerGroup).toHaveBeenCalledWith({
      groupId: 'checkout',
      members: [{ memberId: 'm1', groupInstanceId: undefined }],
    });
  });

  it('GET /api/share-groups lists only share-protocol groups', async () => {
    const context = buildContext({
      listGroups: async () => ({
        groups: [
          { groupId: 'checkout', protocolType: 'consumer' },
          { groupId: 'shares', protocolType: 'share' },
        ],
      }),
    });

    await withServer(context, async (baseUrl) => {
      const res = await fetch(`${baseUrl}/api/share-groups`);
      expect(res.status).toBe(200);
      await expect(res.json()).resolves.toEqual({ groups: [{ groupId: 'shares', protocolType: 'share' }] });
    });
  });

  it('GET /api/share-groups/:id returns members and offsets', async () => {
    const context = buildContext({
      describeShareGroups: async () => ({
        groups: [
          {
            errorCode: 0,
            errorMessage: null,
            groupId: 'shares',
            groupState: 'Stable',
            groupEpoch: 1,
            assignmentEpoch: 1,
            assignorName: 'simple',
            members: [
              {
                memberId: 'm1',
                rackId: null,
                memberEpoch: 0,
                clientId: 'c1',
                clientHost: 'localhost',
                subscribedTopicNames: ['orders'],
                assignment: { topicPartitions: [{ topicId: Buffer.alloc(16), topicName: 'orders', partitions: [0] }] },
              },
            ],
            authorizedOperations: 0,
          },
        ],
      }),
      listShareGroupOffsets: async () => ({
        groups: [
          {
            groupId: 'shares',
            errorCode: 0,
            errorMessage: null,
            topics: [
              {
                topicName: 'orders',
                topicId: Buffer.alloc(16),
                partitions: [
                  { partitionIndex: 0, startOffset: 3n, leaderEpoch: 0, lag: 2n, errorCode: 0, errorMessage: null },
                ],
              },
            ],
          },
        ],
      }),
    });

    await withServer(context, async (baseUrl) => {
      const res = await fetch(`${baseUrl}/api/share-groups/shares`);
      expect(res.status).toBe(200);
      const body = (await res.json()) as {
        offsets: { topic: string; partitions: { partition: number; startOffset: string; lag: string }[] }[];
      };
      expect(body.offsets).toEqual([{ topic: 'orders', partitions: [{ partition: 0, startOffset: '3', lag: '2' }] }]);
    });
  });

  it('GET /api/streams-groups lists only streams-protocol groups', async () => {
    const context = buildContext({
      listGroups: async () => ({
        groups: [
          { groupId: 'checkout', protocolType: 'consumer' },
          { groupId: 'word-count', protocolType: 'streams', groupState: 'Stable', groupType: 'streams' },
        ],
      }),
    });

    await withServer(context, async (baseUrl) => {
      const res = await fetch(`${baseUrl}/api/streams-groups`);
      expect(res.status).toBe(200);
      await expect(res.json()).resolves.toEqual({ groups: [{ groupId: 'word-count', protocolType: 'streams' }] });
    });
  });

  it('GET /api/streams-groups/:id returns the topology and each member with its tasks', async () => {
    const assignment = {
      activeTasks: [{ subtopologyId: '0', partitions: [0, 1] }],
      standbyTasks: [{ subtopologyId: '1', partitions: [0] }],
      warmupTasks: [],
    };
    const describeStreamsGroups = vi.fn(async () => ({
      groups: [
        {
          errorCode: 0,
          errorMessage: null,
          groupId: 'word-count',
          groupState: 'Stable',
          groupEpoch: 4,
          assignmentEpoch: 4,
          topology: {
            epoch: 2,
            subtopologies: [
              {
                subtopologyId: '0',
                sourceTopics: ['orders'],
                repartitionSinkTopics: ['word-count-repartition'],
                stateChangelogTopics: [
                  { name: 'word-count-store-changelog', partitions: 0, replicationFactor: 0, topicConfigs: [] },
                ],
                repartitionSourceTopics: [],
              },
            ],
          },
          members: [
            {
              memberId: 'm1',
              memberEpoch: 4,
              instanceId: null,
              rackId: null,
              clientId: 'c1',
              clientHost: '/127.0.0.1',
              topologyEpoch: 2,
              processId: 'p1',
              userEndpoint: null,
              clientTags: [],
              taskOffsets: [],
              taskEndOffsets: [],
              assignment,
              targetAssignment: assignment,
              isClassic: false,
            },
          ],
          authorizedOperations: -2147483648,
          topologyDescription: null,
          topologyDescriptionStatus: 0,
          assignorName: 'sticky',
        },
      ],
    }));
    const context = buildContext({ describeStreamsGroups });

    await withServer(context, async (baseUrl) => {
      const res = await fetch(`${baseUrl}/api/streams-groups/word-count`);
      expect(res.status).toBe(200);
      await expect(res.json()).resolves.toEqual({
        groupId: 'word-count',
        state: 'Stable',
        groupEpoch: 4,
        assignorName: 'sticky',
        topologyEpoch: 2,
        subtopologies: [
          {
            subtopologyId: '0',
            sourceTopics: ['orders'],
            repartitionSinkTopics: ['word-count-repartition'],
            stateChangelogTopics: ['word-count-store-changelog'],
            repartitionSourceTopics: [],
          },
        ],
        members: [
          {
            memberId: 'm1',
            processId: 'p1',
            clientId: 'c1',
            clientHost: '/127.0.0.1',
            activeTasks: assignment.activeTasks,
            standbyTasks: assignment.standbyTasks,
            warmupTasks: [],
          },
        ],
      });
    });
    expect(describeStreamsGroups).toHaveBeenCalledWith(['word-count']);
  });

  it('GET /api/streams-groups/:id returns 404 when the broker reports GROUP_ID_NOT_FOUND', async () => {
    const context = buildContext({
      describeStreamsGroups: async () => {
        // Admin wraps the broker's non-retriable error, so its type is on `cause`.
        throw Object.assign(new Error('Group checkout is not a streams group.'), {
          name: 'KafkaNonRetriableError',
          cause: { name: 'KafkaProtocolError', type: 'GROUP_ID_NOT_FOUND' },
        });
      },
    });

    await withServer(context, async (baseUrl) => {
      const res = await fetch(`${baseUrl}/api/streams-groups/checkout`);
      expect(res.status).toBe(404);
      const body = (await res.json()) as { error: { code: string } };
      expect(body.error.code).toBe('unknown_group');
    });
  });
});
