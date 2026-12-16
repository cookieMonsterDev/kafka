import type { Cluster, PartitionMetadata } from '../cluster/index';
import type { InstrumentationEventEmitter, RemoveInstrumentationEventListener } from '../instrumentation/emitter';
import type { InstrumentationEvent } from '../instrumentation/event';
import type { Logger } from '../loggers/index';
import type { AclOperationType } from '../protocol/enums/acl-operation-types';
import type { AclPermissionType } from '../protocol/enums/acl-permission-types';
import type { AclResourceType } from '../protocol/enums/acl-resource-types';
import type { ConfigResourceType } from '../protocol/enums/config-resource-types';
import type { OffsetSpec } from '../protocol/enums/offset-specs';
import type { ResourcePatternType } from '../protocol/enums/resource-pattern-types';
import type { AlterClientQuotasResponseV1Body } from '../protocol/requests/alter-client-quotas/v1/response';
import type { AlterConfigsResponseV1Body } from '../protocol/requests/alter-configs/v1/response';
import type { AlterReplicaLogDirsResponseV2Body } from '../protocol/requests/alter-replica-log-dirs/v2/response';
import type { DescribeAclsResponseV1Body } from '../protocol/requests/describe-acls/v1/response';
import type { DescribeClientQuotasResponseV1Body } from '../protocol/requests/describe-client-quotas/v1/response';
import type { DescribeLogDirsResult } from '../protocol/requests/describe-log-dirs/v0/response';
import type { DescribeConfigsResponseV2Body } from '../protocol/requests/describe-configs/v2/response';
import type { DescribeGroupsResponseV2Body } from '../protocol/requests/describe-groups/v2/response';
import type {
  ConsumerGroupDescribeGroupV1,
  ConsumerGroupDescribeMemberV1,
} from '../protocol/requests/consumer-group-describe/v1/response';
import type {
  StreamsGroupDescribeGroupV1,
  StreamsGroupDescribeMemberV1,
} from '../protocol/requests/streams-group-describe/v1/response';
import type { StreamsTopologyDescription } from '../protocol/requests/streams-group-describe/v0/response';
import type {
  DescribeTransactionsState,
  DescribeTransactionsTopic,
} from '../protocol/requests/describe-transactions/v0/response';
import type { ListTransactionsOptions } from '../protocol/requests/list-transactions/index';
import type { ListTransactionsState } from '../protocol/requests/list-transactions/v0/response';
import type { DeleteAclsResponseV1Body } from '../protocol/requests/delete-acls/v1/response';
import type { DeleteGroupsResult } from '../protocol/requests/delete-groups/v0/response';
import type { ElectLeadersResponseV0Body } from '../protocol/requests/elect-leaders/v0/response';
import type { IncrementalAlterConfigsResponseV1Body } from '../protocol/requests/incremental-alter-configs/v1/response';
import type { ListPartitionReassignmentsResponseV0Body } from '../protocol/requests/list-partition-reassignments/v0/response';
import type { OffsetDeleteResponseV0Body } from '../protocol/requests/offset-delete/v0/response';
import type { AlterUserScramCredentialsResponseV0Body } from '../protocol/requests/alter-user-scram-credentials/v0/response';
import type { DescribeUserScramCredentialsResponseV0Body } from '../protocol/requests/describe-user-scram-credentials/v0/response';
import type { RetryOptions } from '../retry/index';
import type { ConnectOptions } from '../utils/abort';
import type { AdminEventName } from './instrumentation-events';
import { events } from './instrumentation-events';

export type OffsetInput = bigint | number | string;
export type TransactionDescription = DescribeTransactionsState;
export type TransactionTopic = DescribeTransactionsTopic;
export type TransactionListing = ListTransactionsState;
export type ConsumerGroupDescription = ConsumerGroupDescribeGroupV1;
export type ConsumerGroupMemberDescription = ConsumerGroupDescribeMemberV1;
export type StreamsGroupDescription = StreamsGroupDescribeGroupV1;
export type StreamsGroupMemberDescription = StreamsGroupDescribeMemberV1;
export type { StreamsTopologyDescription };
export type { ListTransactionsOptions };

export const FEATURE_UPDATE_UPGRADE_TYPES = Object.freeze({
  UPGRADE: 1,
  SAFE_DOWNGRADE: 2,
  UNSAFE_DOWNGRADE: 3,
} as const);

export type FeatureUpdateUpgradeType = (typeof FEATURE_UPDATE_UPGRADE_TYPES)[keyof typeof FEATURE_UPDATE_UPGRADE_TYPES];

export interface FeatureUpdate {
  feature: string;
  maxVersionLevel: number;
  upgradeType?: FeatureUpdateUpgradeType;
}

export interface UpdateFeaturesOptions {
  featureUpdates: FeatureUpdate[];
  timeout?: number;
  validateOnly?: boolean;
}

export interface UpdateFeaturesResult {
  feature: string;
  errorCode: number;
  errorMessage: string | null;
}

export interface SupportedFeatureDescription {
  name: string;
  minVersion: number;
  maxVersion: number;
}

export interface FinalizedFeatureDescription {
  name: string;
  maxVersionLevel: number;
  minVersionLevel: number;
}

export interface DescribeFeaturesResult {
  supportedFeatures: SupportedFeatureDescription[];
  finalizedFeatures: FinalizedFeatureDescription[];
  finalizedFeaturesEpoch: bigint;
  zkMigrationReady: boolean | null;
}

export interface MetadataQuorumReplica {
  replicaId: number;
  logEndOffset: bigint;
  lastFetchTimestamp?: bigint;
  lastCaughtUpTimestamp?: bigint;
  replicaDirectoryId?: Buffer;
}

export interface MetadataQuorumListener {
  name: string;
  host: string;
  port: number;
}

export interface MetadataQuorumNode {
  nodeId: number;
  listeners: MetadataQuorumListener[];
}

export interface MetadataQuorumPartition {
  partitionIndex: number;
  errorCode: number;
  errorMessage?: string | null;
  leaderId: number;
  leaderEpoch: number;
  highWatermark: bigint;
  currentVoters: MetadataQuorumReplica[];
  observers: MetadataQuorumReplica[];
}

export interface MetadataQuorumTopic {
  topicName: string;
  partitions: MetadataQuorumPartition[];
}

export interface DescribeMetadataQuorumResult {
  errorMessage?: string | null;
  topics: MetadataQuorumTopic[];
  nodes?: MetadataQuorumNode[];
}

export interface UnregisterBrokerOptions {
  brokerId: number;
}

export interface UnregisterControllerOptions {
  controllerId: number;
}

export interface AssignReplicasToDirsReplica {
  topic: string;
  partition: number;
  directoryId: Buffer;
}

export interface AssignReplicasToDirsOptions {
  brokerId: number;
  brokerEpoch?: bigint;
  replicas: AssignReplicasToDirsReplica[];
}

export interface RaftVoterListener {
  name: string;
  host: string;
  port: number;
}

export interface AddRaftVoterOptions {
  clusterId?: string | null;
  timeoutMs?: number;
  voterId: number;
  voterDirectoryId: Buffer;
  listeners: RaftVoterListener[];
  ackWhenCommitted?: boolean;
}

export interface RemoveRaftVoterOptions {
  clusterId?: string | null;
  voterId: number;
  voterDirectoryId: Buffer;
}

export interface FenceProducersOptions {
  transactionalIds: string[];
  transactionTimeout?: number;
}

export interface FenceProducerResult {
  transactionalId: string;
  errorCode: number;
  producerId?: bigint;
  producerEpoch?: number;
}

export interface AbortTransactionOptions {
  topic: string;
  partition: number;
  producerId: bigint;
  producerEpoch: number;
  coordinatorEpoch?: number;
  transactionVersion?: number;
}

export interface ForceTerminateTransactionOptions {
  transactionalId: string;
  transactionTimeout?: number;
}

export interface ForceTerminateTransactionResult {
  transactionalId: string;
  errorCode: number;
  producerId?: bigint;
  producerEpoch?: number;
}

/** One group as `listGroups` reports it. */
export interface ListedGroup {
  groupId: string;
  protocolType: string;
  /** The group's state, such as `Stable` or `Empty`. Absent when the broker negotiates ListGroups v3 or older. */
  groupState?: string;
  /**
   * The group's type: `classic`, `consumer`, `share` or `streams`. Absent when the broker negotiates
   * ListGroups v4 or older (before Kafka 3.8).
   */
  groupType?: string;
}

export interface ListGroupsOptions {
  /**
   * List only groups of these types (`classic`, `consumer`, `share`, `streams`), matched without
   * regard to case (KIP-848). Needs ListGroups v5 (Kafka 3.8+); on an older broker a non-empty list
   * throws instead of being ignored. Omitted or empty lists groups of every type.
   */
  types?: string[];
}

export interface RemoveMembersFromConsumerGroupMember {
  memberId: string;
  groupInstanceId?: string | null;
  reason?: string | null;
}

export interface RemoveMembersFromConsumerGroupOptions {
  groupId: string;
  members: RemoveMembersFromConsumerGroupMember[];
}

export interface RemoveMembersFromConsumerGroupResult {
  memberId: string;
  groupInstanceId: string | null;
  errorCode: number;
}

export type ShareGroupDescription =
  import('../protocol/requests/share-group-describe/v1/response').ShareGroupDescribeGroupV1;

export interface DescribeStreamsGroupsOptions {
  /**
   * Ask for each group's topology description (KIP-1331), which the broker returns when a
   * topology description plugin stored one. Needs StreamsGroupDescribe v1 (Kafka 4.4+); on an
   * older broker `true` throws instead of being ignored. Defaults to `false`.
   */
  includeTopologyDescription?: boolean;
}

export interface ListShareGroupOffsetsTopicInput {
  topicName: string;
  partitions?: number[];
}

export interface ListShareGroupOffsetsGroupInput {
  groupId: string;
  topics?: ListShareGroupOffsetsTopicInput[] | null;
}

export interface ListShareGroupOffsetsOptions {
  groups: ListShareGroupOffsetsGroupInput[];
}

export type DescribeShareGroupOffsetsOptions = ListShareGroupOffsetsOptions;

export interface AlterShareGroupOffsetsPartitionInput {
  partitionIndex: number;
  startOffset: bigint;
}

export interface AlterShareGroupOffsetsTopicInput {
  topicName: string;
  partitions: AlterShareGroupOffsetsPartitionInput[];
}

export interface AlterShareGroupOffsetsOptions {
  groupId: string;
  topics: AlterShareGroupOffsetsTopicInput[];
}

export interface DeleteShareGroupOffsetsOptions {
  groupId: string;
  topics: string[];
}

/** One log dir on a broker, as `describeLogDirs` reports it. */
export interface LogDirDescription extends DescribeLogDirsResult {
  /**
   * Size in bytes of the volume that holds the log dir, excluding remote storage. Absent when the
   * broker negotiates DescribeLogDirs v3 or older, or cannot read the volume.
   */
  totalBytes?: bigint;
  /** Usable bytes on that volume, excluding remote storage. Absent in the same cases as `totalBytes`. */
  usableBytes?: bigint;
  /**
   * Whether the broker keeps new partition replicas off this log dir. Absent when the broker
   * negotiates DescribeLogDirs v4 or older.
   */
  isCordoned?: boolean;
}

/** Options for {@link Admin.describeApiVersions}. */
export interface DescribeApiVersionsOptions {
  /** The brokers to describe, by node id; every broker in the cluster metadata when omitted or empty. */
  brokerIds?: number[];
}

/** One Kafka API as a broker advertises it and this client implements it. */
export interface ApiVersionDescription {
  apiKey: number;
  /** The protocol's name for the API, such as `Produce`; absent for an api key this client cannot name. */
  apiName?: string;
  /** The lowest and highest version the broker advertises; absent when the broker does not support the API. */
  brokerVersions?: { minVersion: number; maxVersion: number };
  /** Whether this client implements the API. */
  isImplemented: boolean;
  /**
   * The API version this client negotiates with the broker: the highest version both support,
   * bounded by any cap configured in {@link KafkaConfig.apiVersions}. Absent when the broker does
   * not support the API, this client does not implement it, or the two share no version. A request
   * whose options need an older version, such as Produce without topic ids, still goes out at that
   * version.
   */
  version?: number;
}

/** One broker's Kafka APIs, as {@link Admin.describeApiVersions} reports them. */
export interface BrokerApiVersionsDescription {
  nodeId: number;
  host: string;
  port: number;
  rack: string | null;
  /** Every API the broker advertises or this client implements, in api key order. */
  apis: ApiVersionDescription[];
}

export interface DescribeReplicaLogDirsReplica {
  topic: string;
  partition: number;
  brokerId: number | string;
}

export interface DescribeReplicaLogDirsResult {
  topic: string;
  partition: number;
  brokerId: number;
  logDir: string | null;
  errorCode: number;
  size?: bigint;
  offsetLag?: bigint;
  isFuture?: boolean;
}

/**
 * Kafka principal (`principalType` + `name`), matching `org.apache.kafka.common.security.auth.KafkaPrincipal`.
 */
export interface KafkaPrincipal {
  principalType: string;
  name: string;
}

export interface CreateDelegationTokenOptions {
  renewers?: KafkaPrincipal[];
  maxLifeTimeMs?: bigint;
  owner?: KafkaPrincipal;
}

export interface CreateDelegationTokenResult {
  owner: KafkaPrincipal;
  tokenRequester?: KafkaPrincipal;
  issueTimestamp: bigint;
  expiryTimestamp: bigint;
  maxTimestamp: bigint;
  tokenId: string;
  hmac: Buffer;
}

export interface RenewDelegationTokenOptions {
  hmac: Buffer;
  renewTimePeriodMs?: bigint;
}

export interface ExpireDelegationTokenOptions {
  hmac: Buffer;
  expiryTimePeriodMs?: bigint;
}

export interface DescribeDelegationTokenOptions {
  owners?: KafkaPrincipal[];
}

export interface DelegationToken {
  owner: KafkaPrincipal;
  tokenRequester?: KafkaPrincipal;
  issueTimestamp: bigint;
  expiryTimestamp: bigint;
  maxTimestamp: bigint;
  tokenId: string;
  hmac: Buffer;
  renewers: KafkaPrincipal[];
}

export interface ReplicaAssignment {
  partition: number;
  replicas: number[];
}

export interface ResourceConfigEntry {
  name: string;
  value: string;
}

/**
 * Topic to create via {@link Admin.createTopics}.
 * @see https://kafka.apache.org/44/configuration/topic-configs/
 * @see https://kafka.apache.org/44/operations/basic-kafka-operations/
 */
export interface TopicConfig {
  topic: string;
  numPartitions?: number;
  replicationFactor?: number;
  replicaAssignment?: ReplicaAssignment[];
  configEntries?: ResourceConfigEntry[];
}

export interface TopicPartitionConfig {
  topic: string;
  count: number;
  assignments?: number[][];
}

export interface TopicMetadata {
  name: string;
  topicId?: Buffer;
  partitions: PartitionMetadata[];
}

export interface SeekEntry {
  partition: number;
  offset: bigint;
}

export interface SeekInput {
  partition: number;
  offset: OffsetInput;
}

export interface TopicOffset {
  partition: number;
  /** The offset `offsetSpec` selects; `-1n` when the broker has none, such as without tiered storage. */
  offset: bigint;
  high: bigint;
  low: bigint;
}

export interface FetchTopicOffsetsOptions {
  /**
   * Which offset `offset` holds for each partition. One of `OffsetSpecs`; defaults to
   * `OffsetSpecs.LATEST`, the high watermark.
   */
  offsetSpec?: OffsetSpec;
}

export interface FetchOffsetsPartition {
  partition: number;
  offset: bigint;
  metadata: string | null;
}

export interface ListConsumerGroupOffsetsGroupInput {
  groupId: string;
  /**
   * The topics to look up, each with every partition. Omitted or empty, the group's committed
   * offsets for every topic it has any for.
   */
  topics?: string[];
}

export interface ListConsumerGroupOffsetsOptions {
  /** Distinct consumer groups; a group id may appear once. */
  groups: ListConsumerGroupOffsetsGroupInput[];
}

/** One consumer group's committed offsets; `-1n` for a requested partition it has none for. */
export interface ConsumerGroupOffsets {
  groupId: string;
  topics: { topic: string; partitions: FetchOffsetsPartition[] }[];
}

export interface ResourceConfigQuery {
  type: ConfigResourceType;
  name: string;
  configNames?: string[];
}

export interface ResourceConfig {
  type: ConfigResourceType;
  name: string;
  configEntries: ResourceConfigEntry[];
}

export interface IncrementalResourceConfigEntry {
  name: string;
  value: string | null;
  operation: number;
}

export interface IncrementalResourceConfig {
  type: ConfigResourceType;
  name: string;
  configs: IncrementalResourceConfigEntry[];
}

/**
 * ACL identity and permission.
 * @see https://kafka.apache.org/44/security/authorization-and-acls/
 */
export interface Acl {
  principal: string;
  host: string;
  operation: AclOperationType;
  permissionType: AclPermissionType;
}

export interface AclResource {
  resourceType: AclResourceType;
  resourceName: string;
  resourcePatternType: ResourcePatternType;
}

export type AclEntry = Acl & AclResource;

export interface AclFilter {
  resourceType: AclResourceType;
  resourceName?: string;
  resourcePatternType: ResourcePatternType;
  principal?: string;
  host?: string;
  operation: AclOperationType;
  permissionType: AclPermissionType;
}

export interface PartitionReassignment {
  topic: string;
  partitionAssignment: ReplicaAssignment[];
}

export interface AlterPartitionReassignmentsOptions {
  topics: PartitionReassignment[];
  timeout?: number;
  /**
   * When `false`, the broker rejects every partition whose replica count would change
   * (KIP-860). Needs AlterPartitionReassignments v1; on an older broker `false` throws instead of
   * being ignored. Defaults to `true`.
   */
  allowReplicationFactorChange?: boolean;
}

export interface TopicPartitions {
  topic: string;
  partitions: number[];
}

/** Options for {@link Admin.describeProducers}. Defaults to querying each partition leader. */
export interface DescribeProducersOptions {
  topicPartitions: TopicPartitions[];
  /** Query a specific replica broker instead of the partition leaders. */
  brokerId?: string | number;
}

/** Producer state retained by a broker for a topic partition. */
export interface ActiveProducerState {
  producerId: bigint;
  producerEpoch: number;
  lastSequence: number;
  lastTimestamp: bigint;
  coordinatorEpoch: number;
  /** First offset of the open transaction, or `null` when the producer is not in a transaction. */
  currentTransactionStartOffset: bigint | null;
}

/** Active producers for one requested topic partition. */
export interface PartitionProducerState {
  topic: string;
  partition: number;
  activeProducers: ActiveProducerState[];
}

export interface ClusterDescription {
  brokers: { nodeId: number; host: string; port: number }[];
  controller: number | null;
  clusterId: string | null;
}

/** Topic to describe via {@link Admin.describeTopicPartitions}. Request is name-based. */
export interface DescribeTopicPartitionsTopicInput {
  topic: string;
  topicId?: Buffer;
}

/** Cursor for {@link Admin.describeTopicPartitions} pagination. */
export interface DescribeTopicPartitionsCursor {
  topic: string;
  partitionIndex: number;
}

/** Options for {@link Admin.describeTopicPartitions}. Returns one page plus `nextCursor`. */
export interface DescribeTopicPartitionsOptions {
  topics: Array<string | DescribeTopicPartitionsTopicInput>;
  responsePartitionLimit?: number;
  cursor?: DescribeTopicPartitionsCursor | null;
  includeAuthorizedOperations?: boolean;
}

export interface DescribeTopicPartitionsPartition {
  partitionIndex: number;
  leader: number;
  leaderEpoch: number;
  replicas: number[];
  isr: number[];
  eligibleLeaderReplicas: number[] | null;
  lastKnownElr: number[] | null;
  offlineReplicas: number[];
}

export interface DescribeTopicPartitionsTopic {
  name: string | null;
  topicId: Buffer;
  isInternal: boolean;
  partitions: DescribeTopicPartitionsPartition[];
  topicAuthorizedOperations: number;
}

export interface DescribeTopicPartitionsResult {
  topics: DescribeTopicPartitionsTopic[];
  nextCursor: DescribeTopicPartitionsCursor | null;
}

export interface AdminOptions {
  cluster: Cluster;
  logger: Logger;
  retry?: RetryOptions;
  instrumentationEmitter?: InstrumentationEventEmitter | null;
}

/**
 * Admin client returned by {@link Kafka.admin}.
 * @see https://kafka.apache.org/44/operations/basic-kafka-operations/
 * @see https://kafka.apache.org/44/configuration/admin-configs/
 */
export interface Admin {
  connect: (options?: ConnectOptions) => Promise<void>;
  disconnect: (options?: ConnectOptions) => Promise<void>;
  /** KIP-714 client instance UUID, or `null` until the broker assigns one (or telemetry is off). */
  clientInstanceId: () => Buffer | null;
  listTopics: () => Promise<string[]>;
  createTopics: (options: {
    topics: TopicConfig[];
    validateOnly?: boolean;
    timeout?: number;
    waitForLeaders?: boolean;
  }) => Promise<boolean>;
  deleteTopics: (options: { topics: string[]; timeout?: number }) => Promise<void>;
  createPartitions: (options: {
    topicPartitions: TopicPartitionConfig[];
    validateOnly?: boolean;
    timeout?: number;
  }) => Promise<void>;
  fetchTopicMetadata: (options?: { topics?: string[] }) => Promise<{ topics: TopicMetadata[] }>;
  describeCluster: () => Promise<ClusterDescription>;
  describeTopicPartitions: (options: DescribeTopicPartitionsOptions) => Promise<DescribeTopicPartitionsResult>;
  describeProducers: (options: DescribeProducersOptions) => Promise<PartitionProducerState[]>;
  deleteTopicRecords: (options: { topic: string; partitions: SeekInput[] }) => Promise<void>;
  fetchOffsets: (options: {
    groupId: string;
    topics?: string[];
    resolveOffsets?: boolean;
  }) => Promise<{ topic: string; partitions: FetchOffsetsPartition[] }[]>;
  /**
   * The committed offsets of several consumer groups, in `groups` order. A group coordinator on
   * Kafka 3.0+ answers for all of its groups in one OffsetFetch (KIP-709); an older one gets one
   * request per group. An error for any group, such as GROUP_AUTHORIZATION_FAILED, rejects the call.
   */
  listConsumerGroupOffsets: (options: ListConsumerGroupOffsetsOptions) => Promise<{ groups: ConsumerGroupOffsets[] }>;
  /**
   * The high and low watermark of every partition of `topic`, plus the offset `offsetSpec` selects.
   * A spec the broker is too old for throws `KafkaServerDoesNotSupportApiKey`; `OffsetSpecs` lists
   * the version each one needs.
   */
  fetchTopicOffsets: (topic: string, options?: FetchTopicOffsetsOptions) => Promise<TopicOffset[]>;
  fetchTopicOffsetsByTimestamp: (topic: string, timestamp?: OffsetInput) => Promise<SeekEntry[]>;
  setOffsets: (options: { groupId: string; topic: string; partitions: SeekInput[] }) => Promise<void>;
  resetOffsets: (options: { groupId: string; topic: string; earliest?: boolean }) => Promise<void>;
  describeConfigs: (options: {
    resources: ResourceConfigQuery[];
    includeSynonyms?: boolean;
    includeDocumentation?: boolean;
  }) => Promise<{ resources: DescribeConfigsResponseV2Body['resources'] }>;
  alterConfigs: (options: {
    resources: ResourceConfig[];
    validateOnly?: boolean;
  }) => Promise<{ resources: AlterConfigsResponseV1Body['resources'] }>;
  incrementalAlterConfigs: (options: {
    resources: IncrementalResourceConfig[];
    validateOnly?: boolean;
  }) => Promise<{ resources: IncrementalAlterConfigsResponseV1Body['resources'] }>;
  listGroups: (options?: ListGroupsOptions) => Promise<{ groups: ListedGroup[] }>;
  describeGroups: (groupIds: string[]) => Promise<{ groups: DescribeGroupsResponseV2Body['groups'] }>;
  describeClassicGroups: (groupIds: string[]) => Promise<{ groups: DescribeGroupsResponseV2Body['groups'] }>;
  describeConsumerGroups: (groupIds: string[]) => Promise<{ groups: ConsumerGroupDescription[] }>;
  deleteGroups: (groupIds: string[]) => Promise<DeleteGroupsResult[]>;
  deleteGroupOffsets: (options: {
    groupId: string;
    topics: TopicPartitions[];
  }) => Promise<{ topics: OffsetDeleteResponseV0Body['topics'] }>;
  removeMembersFromConsumerGroup: (
    options: RemoveMembersFromConsumerGroupOptions,
  ) => Promise<{ members: RemoveMembersFromConsumerGroupResult[] }>;
  describeShareGroups: (groupIds: string[]) => Promise<{ groups: ShareGroupDescription[] }>;
  describeStreamsGroups: (
    groupIds: string[],
    options?: DescribeStreamsGroupsOptions,
  ) => Promise<{ groups: StreamsGroupDescription[] }>;
  listShareGroupOffsets: (options: ListShareGroupOffsetsOptions) => Promise<{
    groups: import('../protocol/requests/describe-share-group-offsets/v1/response').DescribeShareGroupOffsetsGroupV1[];
  }>;
  alterShareGroupOffsets: (options: AlterShareGroupOffsetsOptions) => Promise<{
    responses: import('../protocol/requests/alter-share-group-offsets/v0/response').AlterShareGroupOffsetsTopicResult[];
  }>;
  deleteShareGroupOffsets: (options: DeleteShareGroupOffsetsOptions) => Promise<{
    responses: import('../protocol/requests/delete-share-group-offsets/v0/response').DeleteShareGroupOffsetsTopicResult[];
  }>;
  deleteShareGroups: (groupIds: string[]) => Promise<DeleteGroupsResult[]>;
  createAcls: (options: { acl: AclEntry[] }) => Promise<boolean>;
  describeAcls: (options: AclFilter) => Promise<{ resources: DescribeAclsResponseV1Body['resources'] }>;
  deleteAcls: (options: {
    filters: AclFilter[];
  }) => Promise<{ filterResponses: DeleteAclsResponseV1Body['filterResponses'] }>;
  alterPartitionReassignments: (options: AlterPartitionReassignmentsOptions) => Promise<void>;
  listPartitionReassignments: (options?: {
    topics?: TopicPartitions[] | null;
    timeout?: number;
  }) => Promise<{ topics: ListPartitionReassignmentsResponseV0Body['topics'] }>;
  electLeaders: (options: {
    topicPartitions?: TopicPartitions[] | null;
    electionType?: number;
    timeout?: number;
  }) => Promise<{ results: ElectLeadersResponseV0Body['results'] }>;
  describeUserScramCredentials: (options?: {
    users?: string[] | null;
  }) => Promise<{ results: DescribeUserScramCredentialsResponseV0Body['results'] }>;
  alterUserScramCredentials: (options: {
    deletions?: { name: string; mechanism: number }[];
    upsertions?: (
      | { name: string; mechanism: number; iterations?: number; password: string; salt?: Buffer }
      | { name: string; mechanism: number; iterations: number; salt: Buffer; saltedPassword: Buffer }
    )[];
  }) => Promise<{ results: AlterUserScramCredentialsResponseV0Body['results'] }>;
  describeClientQuotas: (options?: {
    components?: { entityType: string; matchType: number; match: string | null }[];
    strict?: boolean;
  }) => Promise<{ entries: DescribeClientQuotasResponseV1Body['entries'] }>;
  alterClientQuotas: (options: {
    entries: {
      entity: { entityType: string; entityName: string | null }[];
      ops: { key: string; value: number; remove: boolean }[];
    }[];
    validateOnly?: boolean;
  }) => Promise<{ entries: AlterClientQuotasResponseV1Body['entries'] }>;
  describeLogDirs: (options?: {
    topics?: { topic: string; partitions: number[] }[] | null;
    brokerIds?: Array<string | number>;
  }) => Promise<{ brokers: { brokerId: number; logDirs: LogDirDescription[] }[] }>;
  /**
   * The Kafka APIs each broker advertises in a fresh ApiVersions response, with the API version this
   * client negotiates for each (KIP-1220). Lists every API the broker advertises or this client
   * implements. One unreachable broker rejects the call.
   */
  describeApiVersions: (options?: DescribeApiVersionsOptions) => Promise<{ brokers: BrokerApiVersionsDescription[] }>;
  describeReplicaLogDirs: (replicas: DescribeReplicaLogDirsReplica[]) => Promise<{
    replicas: DescribeReplicaLogDirsResult[];
  }>;
  alterReplicaLogDirs: (options: {
    dirs: { path: string; topics: { topic: string; partitions: number[] }[] }[];
    brokerId: string | number;
  }) => Promise<{ results: AlterReplicaLogDirsResponseV2Body['results'] }>;
  updateFeatures: (options: UpdateFeaturesOptions) => Promise<{ results: UpdateFeaturesResult[] }>;
  describeFeatures: () => Promise<DescribeFeaturesResult>;
  describeMetadataQuorum: () => Promise<DescribeMetadataQuorumResult>;
  unregisterBroker: (options: UnregisterBrokerOptions) => Promise<void>;
  unregisterController: (options: UnregisterControllerOptions) => Promise<void>;
  assignReplicasToDirs: (options: AssignReplicasToDirsOptions) => Promise<void>;
  addRaftVoter: (options: AddRaftVoterOptions) => Promise<void>;
  removeRaftVoter: (options: RemoveRaftVoterOptions) => Promise<void>;
  listConfigResources: (options?: {
    resourceTypes?: number[];
  }) => Promise<{ resources: Array<{ resourceName: string; resourceType: number }> }>;
  describeTransactions: (transactionalIds: string[]) => Promise<{ transactionStates: TransactionDescription[] }>;
  listTransactions: (options?: ListTransactionsOptions) => Promise<{ transactionStates: TransactionListing[] }>;
  fenceProducers: (options: FenceProducersOptions) => Promise<{ results: FenceProducerResult[] }>;
  abortTransaction: (options: AbortTransactionOptions) => Promise<void>;
  forceTerminateTransaction: (options: ForceTerminateTransactionOptions) => Promise<ForceTerminateTransactionResult>;
  createDelegationToken: (options?: CreateDelegationTokenOptions) => Promise<CreateDelegationTokenResult>;
  renewDelegationToken: (options: RenewDelegationTokenOptions) => Promise<{ expiryTimestamp: bigint }>;
  expireDelegationToken: (options: ExpireDelegationTokenOptions) => Promise<{ expiryTimestamp: bigint }>;
  describeDelegationToken: (options?: DescribeDelegationTokenOptions) => Promise<{ tokens: DelegationToken[] }>;
  on: (
    eventName: AdminEventName,
    listener: (event: InstrumentationEvent<unknown>) => void | Promise<void>,
  ) => RemoveInstrumentationEventListener;
  logger: () => Logger;
  readonly events: typeof events;
  [Symbol.asyncDispose]: () => Promise<void>;
}
