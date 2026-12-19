import type { KafkaDeleteGroupsError, ListedGroup } from '@cookiemonsterdev/kafka-core';
import {
  deleteGroupOffsetsRequestSchema,
  type ConsumerGroupSummary,
  removeGroupMembersRequestSchema,
  resetGroupOffsetsRequestSchema,
  type DeleteGroupOffsetsResponse,
  type GroupDetailResponse,
  type GroupListResponse,
  type GroupMember,
  type GroupOffsetResetTarget,
  type GroupPartitionLag,
  type GroupSummaryListResponse,
  type RemoveGroupMembersResponse,
  type ResetGroupOffsetsResponse,
  type ShareGroupDetailResponse,
  type ShareGroupListResponse,
  type StreamsGroupDetailResponse,
  type StreamsGroupListResponse,
} from '../../shared/contracts/group';
import { sumKnownLags } from '../../shared/group-lag';
import { sendError, sendJson } from '../create-server';
import type { AdminPool, PooledAdmin } from '../kafka/admin-pool';
import { hasErrorName } from '../kafka/has-error-name';
import { readJsonBody } from '../json';
import { requireParam, type Router } from '../router';

export interface GroupsRouteContext {
  readonly pool: AdminPool;
  getActiveProfile(): string | null;
}

/**
 * Classic and KIP-848 consumer groups both report this `protocolType`; KIP-932 share groups report
 * `share` and KIP-1071 streams groups report `streams`.
 */
const CONSUMER_PROTOCOL_TYPE = 'consumer';
const SHARE_PROTOCOL_TYPE = 'share';
const STREAMS_PROTOCOL_TYPE = 'streams';

function listingsByProtocol(
  groups: readonly { readonly groupId: string; readonly protocolType: string }[],
  protocolType: string,
): { readonly groupId: string; readonly protocolType: string }[] {
  const matches: { groupId: string; protocolType: string }[] = [];
  for (const group of groups) {
    if (group.protocolType === protocolType) matches.push({ groupId: group.groupId, protocolType: group.protocolType });
  }
  return matches;
}

/**
 * The classic `DescribeGroups` API (what most consumers still join with — `kafka-consumer-groups.sh`
 * and this repo's own `kafka group describe` both use it) reports members as raw, assignor-specific
 * `memberAssignment` bytes with no public decoder in this codebase, so — matching the CLI's own
 * documented choice in `packages/cli/src/commands/group/describe.ts` — only the identifying fields
 * survive here. This is not a KIP-848 `ConsumerGroupDescribe` group, so there is no structured
 * per-member assignment to report; partition lag below is computed independently of it.
 */
function toGroupMember(member: { memberId: string; clientId: string; clientHost: string }): GroupMember {
  return {
    memberId: member.memberId,
    instanceId: null,
    clientId: member.clientId,
    clientHost: member.clientHost,
    assignedTopicPartitions: [],
  };
}

type CommittedOffsets = Awaited<ReturnType<PooledAdmin['fetchOffsets']>>;
/** Each topic's high watermark by partition; `null` for a topic whose offsets could not be read. */
type EndOffsets = ReadonlyMap<string, ReadonlyMap<number, bigint> | null>;

async function fetchHighWatermarks(admin: PooledAdmin, topic: string): Promise<ReadonlyMap<number, bigint>> {
  return new Map((await admin.fetchTopicOffsets(topic)).map((offset) => [offset.partition, offset.high]));
}

function partitionLag(committedByTopic: CommittedOffsets, endOffsets: EndOffsets): GroupPartitionLag[] {
  const lag: GroupPartitionLag[] = [];
  for (const entry of committedByTopic) {
    for (const partitionEntry of entry.partitions) {
      const logEndOffset = endOffsets.get(entry.topic)?.get(partitionEntry.partition) ?? 0n;
      const hasCommitted = partitionEntry.offset >= 0n;
      lag.push({
        topic: entry.topic,
        partition: partitionEntry.partition,
        committedOffset: hasCommitted ? partitionEntry.offset.toString() : null,
        logEndOffset: logEndOffset.toString(),
        lag: hasCommitted ? (logEndOffset - partitionEntry.offset).toString() : null,
      });
    }
  }
  return lag;
}

/**
 * A group's own describe response has no per-partition consumption telemetry — the studio derives
 * lag itself from two real reads: the group's own committed offsets (`fetchOffsets` with no topic
 * filter, which the OffsetFetch protocol treats as "every topic this group has committed to" — not
 * every topic on the cluster) and each of those topics' current high watermark (`fetchTopicOffsets`).
 */
async function computePartitionLag(admin: PooledAdmin, groupId: string): Promise<GroupPartitionLag[]> {
  const committedByTopic = await admin.fetchOffsets({ groupId });
  const endOffsets = await Promise.all(
    committedByTopic.map(async ({ topic }) => [topic, await fetchHighWatermarks(admin, topic)] as const),
  );
  return partitionLag(committedByTopic, new Map(endOffsets));
}

/** Runs `read`, answering `null` instead of throwing — for summaries that degrade per field. */
async function orNull<T>(read: () => Promise<T>): Promise<T | null> {
  try {
    return await read();
  } catch {
    return null;
  }
}

/**
 * Runs a batched read over many groups. A protocol error, which one failing group raises for the
 * whole batch, falls back to `readEach` group by group, so only the failing groups lose their
 * figures. Any other failure, such as a timeout or a dropped connection, answers `null` for every
 * group instead of multiplying the requests.
 */
async function readBatchOrEach<T>(readBatch: () => Promise<T>, readEach: () => Promise<T>): Promise<T | null> {
  try {
    return await readBatch();
  } catch (error) {
    return hasErrorName(error, 'KafkaProtocolError') ? readEach() : null;
  }
}

/** Each group's committed offsets in one OffsetFetch per coordinator (KIP-709); `null` for a group that could not be read. */
async function fetchCommittedOffsets(
  admin: PooledAdmin,
  groupIds: readonly string[],
): Promise<ReadonlyMap<string, CommittedOffsets | null>> {
  const entries = await readBatchOrEach(
    async () =>
      (await admin.listConsumerGroupOffsets({ groups: groupIds.map((groupId) => ({ groupId })) })).groups.map(
        (group) => [group.groupId, group.topics] as const,
      ),
    () =>
      Promise.all(
        groupIds.map(async (groupId) => [groupId, await orNull(() => admin.fetchOffsets({ groupId }))] as const),
      ),
  );
  return new Map(entries ?? []);
}

/**
 * Each group's total lag, or `null` for a group whose committed offsets, or the high watermark of
 * any topic it committed on, could not be read. Topics several groups consume are read once.
 */
async function totalLagByGroup(admin: PooledAdmin, groupIds: readonly string[]): Promise<Map<string, string | null>> {
  const committed = await fetchCommittedOffsets(admin, groupIds);
  const topics = new Set([...committed.values()].flatMap((offsets) => (offsets ?? []).map(({ topic }) => topic)));
  const endOffsets: EndOffsets = new Map(
    await Promise.all(
      [...topics].map(async (topic) => [topic, await orNull(() => fetchHighWatermarks(admin, topic))] as const),
    ),
  );

  const totals = new Map<string, string | null>();
  for (const groupId of groupIds) {
    const offsets = committed.get(groupId) ?? null;
    const readable = offsets !== null && offsets.every(({ topic }) => endOffsets.get(topic) !== null);
    totals.set(groupId, readable ? sumKnownLags(partitionLag(offsets, endOffsets).map(({ lag }) => lag)) : null);
  }
  return totals;
}

type DescribedGroup = Awaited<ReturnType<PooledAdmin['describeGroups']>>['groups'][number];

/**
 * Describes every group in one batch, or group by group when the batch fails with a protocol error,
 * such as DescribeGroups v6 on a KIP-848 group. Groups that cannot be described are left out.
 */
async function describeEachGroup(admin: PooledAdmin, groupIds: readonly string[]): Promise<DescribedGroup[]> {
  const described = await readBatchOrEach(
    async () => (await admin.describeGroups([...groupIds])).groups,
    async () =>
      (
        await Promise.all(groupIds.map((groupId) => orNull(async () => (await admin.describeGroups([groupId])).groups)))
      ).flatMap((groups) => groups ?? []),
  );
  return described ?? [];
}

/**
 * Adds state, assigner, member count and total lag to each listed consumer group. The listing's
 * own state (ListGroups v4+) wins; DescribeGroups fills it in on older brokers. A read that fails
 * leaves the affected figures `null` instead of failing the whole list.
 */
async function summarizeConsumerGroups(
  admin: PooledAdmin,
  listings: readonly ListedGroup[],
): Promise<ConsumerGroupSummary[]> {
  if (listings.length === 0) return [];
  const groupIds = listings.map((listing) => listing.groupId);
  const [described, totalLags] = await Promise.all([
    describeEachGroup(admin, groupIds),
    totalLagByGroup(admin, groupIds),
  ]);
  const describedById = new Map(
    described.filter((group) => !isGroupErrored(group)).map((group) => [group.groupId, group]),
  );

  return listings.map((listing) => {
    const group = describedById.get(listing.groupId);
    return {
      groupId: listing.groupId,
      protocolType: listing.protocolType,
      state: listing.groupState ?? group?.state ?? null,
      assigner: group?.protocol ?? null,
      memberCount: group?.members.length ?? null,
      totalLag: totalLags.get(listing.groupId) ?? null,
    };
  });
}

/** Resolves every reset target to a concrete offset before committing — the same client-side resolution `kafka-consumer-groups.sh --reset-offsets` does, since `Admin.setOffsets` only accepts explicit offsets. */
async function resolveResetTargets(
  admin: PooledAdmin,
  topic: string,
  targets: readonly GroupOffsetResetTarget[],
): Promise<{ partition: number; offset: bigint }[]> {
  const needsBounds = targets.some((target) => target.to !== 'offset');
  const bounds = needsBounds ? await admin.fetchTopicOffsets(topic) : [];
  const boundByPartition = new Map(bounds.map((bound) => [bound.partition, bound]));

  const timestampTargets = targets.filter(
    (target): target is Extract<GroupOffsetResetTarget, { to: 'timestamp' }> => target.to === 'timestamp',
  );
  const resolvedByTimestamp = new Map<number, bigint>();
  await Promise.all(
    timestampTargets.map(async (target) => {
      const entries = await admin.fetchTopicOffsetsByTimestamp(topic, target.timestamp);
      const match = entries.find((entry) => entry.partition === target.partition);
      if (match !== undefined && match.offset >= 0n) resolvedByTimestamp.set(target.partition, match.offset);
    }),
  );

  return targets.map((target) => {
    if (target.to === 'offset') return { partition: target.partition, offset: BigInt(target.offset) };

    const bound = boundByPartition.get(target.partition);
    if (target.to === 'earliest') return { partition: target.partition, offset: bound?.low ?? 0n };
    if (target.to === 'latest') return { partition: target.partition, offset: bound?.high ?? 0n };
    // 'timestamp' with no message at or after it falls back to the partition's latest offset.
    return { partition: target.partition, offset: resolvedByTimestamp.get(target.partition) ?? bound?.high ?? 0n };
  });
}

function isGroupErrored(group: { readonly errorCode: number }): boolean {
  return group.errorCode !== 0;
}

/**
 * `deleteGroups` reports a group it could not delete by throwing `KafkaDeleteGroupsError`, whose
 * `.groups` holds that group's protocol error. Returns an error naming the group, with that error's
 * message (the broker's own reason on DeleteGroups v3, Kafka 4.4+) and the protocol error as
 * `.cause`, whose `type` lets `mapErrorToApiError` answer 404 or 409. Any other error, or one
 * without that group's protocol error, is returned unchanged.
 */
function groupDeletionError(error: unknown, groupId: string): unknown {
  if (!hasErrorName(error, 'KafkaDeleteGroupsError')) return error;
  const failure = (error as Partial<KafkaDeleteGroupsError>).groups?.find((group) => group.groupId === groupId);
  if (failure?.error === undefined) return error;
  return new Error(`could not delete group "${groupId}": ${failure.error.message}`, { cause: failure.error });
}

/**
 * Consumer group inspection, offset reset/delete, member removal, and read-only share group
 * (KIP-932) and streams group (KIP-1071) inspection.
 */
export function registerGroupRoutes(router: Router, context: GroupsRouteContext): void {
  // `?summary=true` adds each group's figures, which cost a describe and offset reads; the plain
  // listing stays one ListGroups call for callers that only need the ids, such as the flow board.
  router.get('/api/groups', async (_req, res, _params, url) => {
    const admin = await context.pool.get(context.getActiveProfile());
    const { groups } = await admin.listGroups();
    if (url.searchParams.get('summary') !== 'true') {
      const response: GroupListResponse = { groups: listingsByProtocol(groups, CONSUMER_PROTOCOL_TYPE) };
      sendJson(res, 200, response);
      return;
    }
    const listings = groups.filter((group) => group.protocolType === CONSUMER_PROTOCOL_TYPE);
    const response: GroupSummaryListResponse = { groups: await summarizeConsumerGroups(admin, listings) };
    sendJson(res, 200, response);
  });

  router.get('/api/groups/:id', async (_req, res, params) => {
    const groupId = requireParam(params, 'id');
    const admin = await context.pool.get(context.getActiveProfile());
    const { groups } = await admin.describeGroups([groupId]);
    const group = groups[0];
    // On DescribeGroups v6 (Kafka 4.0+) an unknown id throws GROUP_ID_NOT_FOUND, which the shared
    // error mapping turns into this same 404. Older brokers reply with `errorCode: 0` and
    // `state: "Dead"` instead (the same case `kafka group describe` in this repo's CLI checks for).
    if (group === undefined || isGroupErrored(group) || group.state === 'Dead') {
      sendError(res, 404, 'unknown_group', `group "${groupId}" not found`);
      return;
    }

    const partitionLag = await computePartitionLag(admin, groupId);
    const response: GroupDetailResponse = {
      groupId: group.groupId,
      state: group.state,
      protocolType: group.protocolType,
      assignorName: group.protocol,
      members: group.members.map(toGroupMember),
      partitionLag,
    };
    sendJson(res, 200, response);
  });

  router.post('/api/groups/:id/offsets/reset', async (req, res, params) => {
    const groupId = requireParam(params, 'id');
    const body = await readJsonBody(req);
    const parsed = resetGroupOffsetsRequestSchema.safeParse(body);
    if (!parsed.success) {
      sendError(res, 400, 'bad_request', 'invalid offset reset request', { issues: parsed.error.issues });
      return;
    }

    const admin = await context.pool.get(context.getActiveProfile());
    const resolved = await resolveResetTargets(admin, parsed.data.topic, parsed.data.partitions);
    await admin.setOffsets({ groupId, topic: parsed.data.topic, partitions: resolved });

    const response: ResetGroupOffsetsResponse = {
      groupId,
      topic: parsed.data.topic,
      partitions: resolved.map((entry) => ({ partition: entry.partition, offset: entry.offset.toString() })),
    };
    sendJson(res, 200, response);
  });

  router.delete('/api/groups/:id/offsets', async (req, res, params) => {
    const groupId = requireParam(params, 'id');
    const body = await readJsonBody(req);
    const parsed = deleteGroupOffsetsRequestSchema.safeParse(body);
    if (!parsed.success) {
      sendError(res, 400, 'bad_request', 'invalid delete offsets request', { issues: parsed.error.issues });
      return;
    }

    const admin = await context.pool.get(context.getActiveProfile());
    const result = await admin.deleteGroupOffsets({
      groupId,
      topics: parsed.data.topics.map((entry) => ({ topic: entry.topic, partitions: entry.partitions })),
    });

    const response: DeleteGroupOffsetsResponse = {
      groupId,
      topics: result.topics.map((topic) => ({
        topic: topic.name,
        partitions: topic.partitions.map((partition) => ({
          partition: partition.partitionIndex,
          errorCode: partition.errorCode,
        })),
      })),
    };
    sendJson(res, 200, response);
  });

  router.post('/api/groups/:id/members/remove', async (req, res, params) => {
    const groupId = requireParam(params, 'id');
    const body = await readJsonBody(req);
    const parsed = removeGroupMembersRequestSchema.safeParse(body);
    if (!parsed.success) {
      sendError(res, 400, 'bad_request', 'invalid remove members request', { issues: parsed.error.issues });
      return;
    }

    const admin = await context.pool.get(context.getActiveProfile());
    const result = await admin.removeMembersFromConsumerGroup({
      groupId,
      members: parsed.data.members.map((member) => ({
        memberId: member.memberId,
        groupInstanceId: member.groupInstanceId,
      })),
    });

    const response: RemoveGroupMembersResponse = { groupId, members: result.members };
    sendJson(res, 200, response);
  });

  router.delete('/api/groups/:id', async (_req, res, params) => {
    const groupId = requireParam(params, 'id');
    const admin = await context.pool.get(context.getActiveProfile());
    try {
      await admin.deleteGroups([groupId]);
    } catch (error) {
      throw groupDeletionError(error, groupId);
    }
    res.writeHead(204);
    res.end();
  });

  router.get('/api/share-groups', async (_req, res) => {
    const admin = await context.pool.get(context.getActiveProfile());
    const { groups } = await admin.listGroups();
    const response: ShareGroupListResponse = { groups: listingsByProtocol(groups, SHARE_PROTOCOL_TYPE) };
    sendJson(res, 200, response);
  });

  router.get('/api/share-groups/:id', async (_req, res, params) => {
    const groupId = requireParam(params, 'id');
    const admin = await context.pool.get(context.getActiveProfile());
    const { groups } = await admin.describeShareGroups([groupId]);
    const group = groups[0];
    if (group === undefined || isGroupErrored(group)) {
      sendError(res, 404, 'unknown_group', `share group "${groupId}" not found`);
      return;
    }

    const topics = new Set<string>();
    for (const member of group.members) {
      for (const assigned of member.assignment.topicPartitions) topics.add(assigned.topicName);
    }

    const { groups: offsetGroups } =
      topics.size === 0
        ? { groups: [] }
        : await admin.listShareGroupOffsets({
            groups: [{ groupId, topics: [...topics].map((topicName) => ({ topicName })) }],
          });

    const response: ShareGroupDetailResponse = {
      groupId: group.groupId,
      state: group.groupState,
      members: group.members.map((member) => ({
        memberId: member.memberId,
        instanceId: null,
        clientId: member.clientId,
        clientHost: member.clientHost,
        assignedTopicPartitions: member.assignment.topicPartitions.map((entry) => ({
          topic: entry.topicName,
          partitions: entry.partitions,
        })),
      })),
      offsets: (offsetGroups[0]?.topics ?? []).map((topic) => ({
        topic: topic.topicName,
        partitions: topic.partitions.map((partition) => ({
          partition: partition.partitionIndex,
          startOffset: partition.startOffset.toString(),
          lag: partition.lag.toString(),
        })),
      })),
    };
    sendJson(res, 200, response);
  });

  router.get('/api/streams-groups', async (_req, res) => {
    const admin = await context.pool.get(context.getActiveProfile());
    const { groups } = await admin.listGroups();
    const response: StreamsGroupListResponse = { groups: listingsByProtocol(groups, STREAMS_PROTOCOL_TYPE) };
    sendJson(res, 200, response);
  });

  router.get('/api/streams-groups/:id', async (_req, res, params) => {
    const groupId = requireParam(params, 'id');
    const admin = await context.pool.get(context.getActiveProfile());
    // An unknown id, or one that is not a streams group, throws GROUP_ID_NOT_FOUND, which the
    // shared error mapping turns into this same 404.
    const { groups } = await admin.describeStreamsGroups([groupId]);
    const group = groups[0];
    if (group === undefined || isGroupErrored(group)) {
      sendError(res, 404, 'unknown_group', `streams group "${groupId}" not found`);
      return;
    }

    const response: StreamsGroupDetailResponse = {
      groupId: group.groupId,
      state: group.groupState,
      groupEpoch: group.groupEpoch,
      assignorName: group.assignorName,
      topologyEpoch: group.topology?.epoch ?? null,
      subtopologies:
        group.topology?.subtopologies?.map((subtopology) => ({
          subtopologyId: subtopology.subtopologyId,
          sourceTopics: subtopology.sourceTopics,
          repartitionSinkTopics: subtopology.repartitionSinkTopics,
          stateChangelogTopics: subtopology.stateChangelogTopics.map((topic) => topic.name),
          repartitionSourceTopics: subtopology.repartitionSourceTopics.map((topic) => topic.name),
        })) ?? null,
      members: group.members.map((member) => ({
        memberId: member.memberId,
        processId: member.processId,
        clientId: member.clientId,
        clientHost: member.clientHost,
        activeTasks: member.assignment.activeTasks,
        standbyTasks: member.assignment.standbyTasks,
        warmupTasks: member.assignment.warmupTasks,
      })),
    };
    sendJson(res, 200, response);
  });
}
