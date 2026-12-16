/**
 * TypeScript Kafka client for Kafka 0.10+.
 *
 * @see https://kafka.apache.org/44/getting-started/introduction/
 * @see https://kafka.apache.org/44/design/design/
 * @see https://kafka.apache.org/44/design/protocol/
 */
export { Kafka } from './client';

export {
  defineConfig,
  fromEnv,
  loadKafkaConfig,
  loadKafkaConfigAsync,
  redactKafkaConfig,
  resolveKafkaConfig,
  resolveKafkaConfigAsync,
} from './config/index';
export type {
  ConfigKeySource,
  FromEnvDiagnostic,
  FromEnvOptions,
  KafkaConfigSource,
  KafkaFileConfig,
  LoadKafkaConfigOptions,
  OnFromEnvDiagnostic,
  ResolvedKafkaConfig,
  ResolveKafkaConfigOptions,
  ResolveKafkaConfigResult,
} from './config/index';

import { MemberAssignment, MemberMetadata } from './consumer/assigner-protocol';
import { cooperativeSticky, range, roundRobin, sticky } from './consumer/assigners/index';
import { DefaultPartitioner, LegacyPartitioner, StickyPartitioner } from './producer/partitioners/index';

export const PartitionAssigners = Object.freeze({ roundRobin, range, sticky, cooperativeSticky });
export const AssignerProtocol = Object.freeze({ MemberMetadata, MemberAssignment });
export const Partitioners = Object.freeze({
  DefaultPartitioner,
  LegacyPartitioner,
  StickyPartitioner,
});

export { throughputPreset } from './throughput-preset';
export type { ThroughputPreset, ThroughputPresetConsumer, ThroughputPresetProducer } from './throughput-preset';
export type { StickyPartitionerOptions } from './producer/partitioners/index';

export { LOG_LEVELS as logLevel } from './loggers/index';
export { COMPRESSION_TYPES as CompressionTypes, CompressionCodecs } from './protocol/compression/index';
export { getCrc32cImplementation } from './protocol/crc32c';

export { CONFIG_RESOURCE_TYPES as ConfigResourceTypes } from './protocol/enums/config-resource-types';
export { INCREMENTAL_ALTER_CONFIGS_OPERATIONS as ConfigOperations } from './protocol/enums/incremental-alter-configs-operations';
export { CONFIG_SOURCE as ConfigSource } from './protocol/enums/config-source';
export { CONFIG_TYPE as ConfigType } from './protocol/enums/config-type';
export { ACL_RESOURCE_TYPES as AclResourceTypes } from './protocol/enums/acl-resource-types';
export { ACL_OPERATION_TYPES as AclOperationTypes } from './protocol/enums/acl-operation-types';
export { ACL_PERMISSION_TYPES as AclPermissionTypes } from './protocol/enums/acl-permission-types';
export { RESOURCE_PATTERN_TYPES as ResourcePatternTypes } from './protocol/enums/resource-pattern-types';
export { SCRAM_MECHANISMS as ScramMechanisms } from './protocol/enums/scram-mechanisms';
export { FEATURE_UPDATE_UPGRADE_TYPES as FeatureUpdateUpgradeTypes } from './admin/types';
export { OFFSET_SPECS as OffsetSpecs } from './protocol/enums/offset-specs';
export { STREAMS_TOPOLOGY_DESCRIPTION_STATUSES as StreamsTopologyDescriptionStatuses } from './protocol/enums/streams-topology-description-statuses';
export type { StreamsTopologyDescriptionStatus } from './protocol/enums/streams-topology-description-statuses';
export type { OffsetSpec } from './protocol/enums/offset-specs';
export { SHARE_ACKNOWLEDGE_TYPE, SHARE_ACQUIRE_MODE } from './share-consumer/index';

export {
  KafkaError,
  KafkaNonRetriableError,
  KafkaProtocolError,
  KafkaOffsetOutOfRange,
  KafkaMemberIdRequired,
  KafkaNumberOfRetriesExceeded,
  KafkaConnectionError,
  KafkaConnectionClosedError,
  KafkaRequestTimeoutError,
  KafkaMetadataNotLoaded,
  KafkaTopicMetadataNotLoaded,
  KafkaStaleTopicMetadataAssignment,
  KafkaDeleteGroupsError,
  KafkaServerDoesNotSupportApiKey,
  KafkaBrokerNotFound,
  KafkaPartialMessageError,
  KafkaSASLAuthenticationError,
  KafkaGroupCoordinatorNotFound,
  KafkaNotImplemented,
  KafkaTimeout,
  KafkaLockTimeout,
  KafkaDeliveryTimeoutError,
  KafkaMessageTooLargeError,
  KafkaUnsupportedMagicByteInMessageSet,
  KafkaCorruptRecordError,
  KafkaDeleteTopicRecordsError,
  KafkaInvariantViolation,
  KafkaInvalidVarIntError,
  KafkaInvalidLongError,
  KafkaCreateTopicError,
  KafkaAggregateError,
  KafkaFetcherRebalanceError,
  KafkaNoBrokerAvailableError,
  KafkaAlterPartitionReassignmentsError,
  KafkaUpdateFeaturesError,
  KafkaConfigError,
  KafkaConfigRequiresAsyncError,
} from './errors';
export type { KafkaConfigErrorOptions, KafkaConfigErrorTag } from './errors';

export type {
  Admin,
  AdminConfig,
  ApiVersionCaps,
  Assigner,
  AuthenticationProviderArgs,
  AutoOffsetReset,
  Batch,
  BrokersFunction,
  CompressionType,
  ConnectOptions,
  Consumer,
  ConsumerConfig,
  ConsumerHooks,
  ConsumerRetryOptions,
  ConsumerRunConfig,
  ConsumerSubscribeTopic,
  ConsumerSubscribeTopics,
  CustomPartitioner,
  ClientDnsLookup,
  EachBatchHandler,
  EachBatchPayload,
  EachMessageHandler,
  EachMessagePayload,
  EachShareBatchHandler,
  EachShareBatchPayload,
  GroupProtocol,
  GroupRemoteAssignor,
  GssTokenChallenge,
  GssTokenProvider,
  GssTokenStep,
  KafkaApiName,
  KafkaConfig,
  KafkaMessage,
  LogCreator,
  LogEntry,
  LogLevel,
  Logger,
  Message,
  NodeLatencyReader,
  OauthbearerProviderResponse,
  OnCommitEvent,
  OnCommitHook,
  OnConsumeEvent,
  OnConsumeHook,
  PartitionAssigner,
  PartitionMetadata,
  TopicPartitionInfo,
  Partitioner,
  PartitionerArgs,
  PartitionerBatchArgs,
  Producer,
  ProducerAckHook,
  ProducerAckHookEvent,
  ProducerBatch,
  ProducerConfig,
  ProducerHooks,
  ProducerRecord,
  ProducerSendHook,
  ProducerSendHookEvent,
  RebalanceListener,
  RecordHeaders,
  RecordMetadata,
  RetryOptions,
  ShareConsumer,
  ShareConsumerConfig,
  ShareConsumerRunConfig,
  ShareConsumerSubscribeTopics,
  ShareAcknowledgeType,
  ShareAcquireMode,
  SaslAuthenticationProvider,
  SaslMechanism,
  SaslMechanismProvider,
  SaslOptions,
  ScramSaslOptions,
  SocketFactory,
  TopicMessages,
  TopicPartition,
  TopicPartitionOffset,
  TopicPartitionOffsetAndMetadata,
  TopicPartitions,
  Transaction,
} from './types/index';

export type {
  ActiveProducerState,
  AclEntry,
  AclFilter,
  ApiVersionDescription,
  BrokerApiVersionsDescription,
  DescribeApiVersionsOptions,
  DescribeFeaturesResult,
  DescribeMetadataQuorumResult,
  DescribeProducersOptions,
  AlterPartitionReassignmentsOptions,
  DescribeReplicaLogDirsReplica,
  DescribeReplicaLogDirsResult,
  DescribeTopicPartitionsCursor,
  DescribeTopicPartitionsOptions,
  DescribeTopicPartitionsPartition,
  DescribeTopicPartitionsResult,
  DescribeTopicPartitionsTopic,
  DescribeTopicPartitionsTopicInput,
  LogDirDescription,
  ListedGroup,
  ListGroupsOptions,
  FeatureUpdate,
  FeatureUpdateUpgradeType,
  FetchTopicOffsetsOptions,
  ListConsumerGroupOffsetsGroupInput,
  ListConsumerGroupOffsetsOptions,
  ListTransactionsOptions,
  PartitionProducerState,
  AddRaftVoterOptions,
  RemoveRaftVoterOptions,
  UnregisterBrokerOptions,
  UnregisterControllerOptions,
  AssignReplicasToDirsOptions,
  AssignReplicasToDirsReplica,
  TopicConfig,
  TopicOffset,
  ConsumerGroupDescription,
  ConsumerGroupMemberDescription,
  ConsumerGroupOffsets,
  DescribeStreamsGroupsOptions,
  StreamsGroupDescription,
  StreamsGroupMemberDescription,
  StreamsTopologyDescription,
  CreateDelegationTokenOptions,
  CreateDelegationTokenResult,
  DelegationToken,
  DescribeDelegationTokenOptions,
  ExpireDelegationTokenOptions,
  FenceProducerResult,
  FenceProducersOptions,
  AbortTransactionOptions,
  ForceTerminateTransactionOptions,
  ForceTerminateTransactionResult,
  KafkaPrincipal,
  RenewDelegationTokenOptions,
  RemoveMembersFromConsumerGroupMember,
  RemoveMembersFromConsumerGroupOptions,
  RemoveMembersFromConsumerGroupResult,
  TransactionDescription,
  TransactionListing,
  TransactionTopic,
  UpdateFeaturesOptions,
  UpdateFeaturesResult,
} from './admin/types';
export type { CompressionCodec, CompressionCodecFactory } from './protocol/compression/index';
export type { Crc32cImplementation } from './protocol/crc32c';
export type { MetadataRecovery } from './cluster/broker-pool';
export type {
  KafkaCounter,
  KafkaHistogram,
  KafkaMeter,
  KafkaMetricAttributes,
  KafkaMetrics,
  KafkaMetricsConfig,
  KafkaUpDownCounter,
} from './instrumentation/metrics';
export { METRIC_NAMES } from './instrumentation/metrics';
