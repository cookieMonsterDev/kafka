import {
  measureRecordBody,
  writeRecord,
  type RecordFieldSizes,
  type RecordHeaders,
  type RecordMeasurement,
} from '../../records/record';
import { prepareRecordBatch } from '../../records/batch';
import { COMPRESSION_TYPES, type CompressionType } from '../../compression/index';
import { Decoder } from '../../decoder';
import { Encoder } from '../../encoder';
import { createErrorFromCode, failure } from '../../error-codes';
import {
  array,
  compactArray,
  compactNullableString,
  compactSizedBytes,
  compactString,
  field,
  flexibleObject,
  int16,
  int32,
  int64,
  nullableString,
  object,
  sizedBytes,
  string,
  uuid,
  type RequestDefinition,
  type ResponseDefinition,
  type SizedBytes,
} from '../../schema';
import { API_KEYS } from '../api-keys';
import { requireTopicId } from '../topic-ids';

/** First Produce version that addresses topics by UUID instead of name (KIP-516). */
export const PRODUCE_TOPIC_ID_MIN_VERSION = 13;

/**
 * First Produce version that adds its partitions to the transaction it writes to, which the broker
 * allows only under transaction version 2 (KIP-890 part 2).
 */
export const PRODUCE_TRANSACTION_V2_MIN_VERSION = 12;

export interface ProduceMessage {
  key?: Buffer | string | null;
  value?: Buffer | string | null;
  timestamp?: number;
  headers?: RecordHeaders;
}

export interface ProducePartitionData {
  partition: number;
  /** The idempotent producer's next sequence number for this partition; 0 for non-idempotent sends. */
  firstSequence?: number;
  messages: readonly ProduceMessage[];
}

export interface ProduceTopicData {
  topic: string;
  /** KIP-516 topic UUID; required on Produce v13+ and ignored on earlier versions. */
  topicId?: Buffer;
  partitions: ProducePartitionData[];
}

export interface ProduceRequestOptions {
  acks: number;
  timeout: number;
  transactionalId?: string | null;
  /**
   * With a `transactionalId`: whether the transaction runs under transaction version 2. Without
   * it, a transactional Produce is sent at v11 or lower. Defaults to false.
   */
  isTransactionV2Enabled?: boolean;
  producerId?: bigint;
  producerEpoch?: number;
  compression?: CompressionType;
  /** Passed to the active codec, when it honors one. @see EncodeRecordBatchOptions.compressionLevel */
  compressionLevel?: number;
  topicData: ProduceTopicData[];
}

const requestBodySchema = object([
  field('transactionalId', nullableString),
  field('acks', int16),
  field('timeout', int32),
  field(
    'topicData',
    array(
      object([
        field('topic', string),
        field('partitions', array(object([field('partition', int32), field('recordSet', sizedBytes)]))),
      ]),
    ),
  ),
]);

/** A partition's record batch, sized but written only once the request frame is. */
interface PreparedPartition {
  partition: number;
  recordSet: SizedBytes;
}

const RECORD_SIZE_STRIDE = 4;
const RECORD_BODY_BYTES_OFFSET = 0;
const RECORD_HEADER_COUNT_OFFSET = 1;
const RECORD_KEY_BYTES_OFFSET = 2;
const RECORD_VALUE_BYTES_OFFSET = 3;

function timestampDelta(timestamp: number, firstTimestamp: number): number | bigint {
  const delta = timestamp - firstTimestamp;
  return delta === (delta | 0) ? delta : BigInt(delta);
}

/** Synchronous for an uncompressed batch; a promise only when a codec has to compress the records. */
function preparePartition(
  { partition, firstSequence = 0, messages }: ProducePartitionData,
  {
    compression,
    compressionLevel,
    transactionalId,
    producerId,
    producerEpoch,
  }: {
    compression: CompressionType;
    compressionLevel?: number;
    transactionalId?: string | null;
    producerId?: bigint;
    producerEpoch?: number;
  },
): PreparedPartition | Promise<PreparedPartition> {
  const dateNow = Date.now();
  let firstTimestamp = dateNow;
  let maxTimestamp = dateNow;
  let seenTimestamp = false;

  for (const message of messages) {
    const timestamp = message.timestamp;
    if (timestamp != null) {
      if (!seenTimestamp) {
        firstTimestamp = timestamp;
        maxTimestamp = timestamp;
        seenTimestamp = true;
      } else {
        if (timestamp < firstTimestamp) firstTimestamp = timestamp;
        if (timestamp > maxTimestamp) maxTimestamp = timestamp;
      }
    }
  }

  const recordSizes = new Int32Array(messages.length * RECORD_SIZE_STRIDE);
  let headerValueSizes: number[] | undefined;
  const measurement: RecordMeasurement = { headerCount: 0, headersSize: 0, keyBytes: -1, valueBytes: -1 };
  let recordsBytes = 0;
  let offsetDelta = 0;
  for (const message of messages) {
    const delta = timestampDelta(message.timestamp ?? dateNow, firstTimestamp);
    if (message.headers !== undefined && headerValueSizes === undefined) headerValueSizes = [];
    const bodyBytes = measureRecordBody(message, offsetDelta, delta, measurement, headerValueSizes);
    const slot = offsetDelta * RECORD_SIZE_STRIDE;
    recordSizes[slot + RECORD_BODY_BYTES_OFFSET] = bodyBytes;
    recordSizes[slot + RECORD_HEADER_COUNT_OFFSET] = measurement.headerCount;
    recordSizes[slot + RECORD_KEY_BYTES_OFFSET] = measurement.keyBytes;
    recordSizes[slot + RECORD_VALUE_BYTES_OFFSET] = measurement.valueBytes;
    recordsBytes += Encoder.sizeOfVarInt(bodyBytes) + bodyBytes;
    offsetDelta += 1;
  }

  const recordBatch = prepareRecordBatch({
    compression,
    compressionLevel,
    firstTimestamp,
    maxTimestamp,
    producerId,
    producerEpoch,
    firstSequence,
    transactional: transactionalId != null,
    lastOffsetDelta: messages.length - 1,
    recordCount: messages.length,
    recordsBytes,
    writeRecords: (encoder) => {
      const fieldSizes: RecordFieldSizes = {
        keyBytes: -1,
        valueBytes: -1,
        headerValues: headerValueSizes !== undefined ? { sizes: headerValueSizes, cursor: 0 } : undefined,
      };
      let offsetDelta = 0;
      for (const message of messages) {
        const slot = offsetDelta * RECORD_SIZE_STRIDE;
        fieldSizes.keyBytes = recordSizes[slot + RECORD_KEY_BYTES_OFFSET];
        fieldSizes.valueBytes = recordSizes[slot + RECORD_VALUE_BYTES_OFFSET];
        writeRecord(
          encoder,
          message,
          offsetDelta,
          timestampDelta(message.timestamp ?? dateNow, firstTimestamp),
          recordSizes[slot + RECORD_BODY_BYTES_OFFSET] as number,
          recordSizes[slot + RECORD_HEADER_COUNT_OFFSET] as number,
          fieldSizes,
        );
        offsetDelta += 1;
      }
    },
  });

  if (recordBatch instanceof Promise) {
    return recordBatch.then((recordSet) => ({ partition, recordSet }));
  }
  return { partition, recordSet: recordBatch };
}

function isPrepared(
  topicPartitions: readonly (PreparedPartition | Promise<PreparedPartition>)[][],
): topicPartitions is PreparedPartition[][] {
  return topicPartitions.every((partitions) => partitions.every((partition) => !(partition instanceof Promise)));
}

const flexibleRequestBodySchema = flexibleObject([
  field('transactionalId', compactNullableString),
  field('acks', int16),
  field('timeout', int32),
  field(
    'topicData',
    compactArray(
      flexibleObject([
        field('topic', compactString),
        field(
          'partitions',
          compactArray(flexibleObject([field('partition', int32), field('recordSet', compactSizedBytes)])),
        ),
      ]),
    ),
  ),
]);

const flexibleRequestBodySchemaV13 = flexibleObject([
  field('transactionalId', compactNullableString),
  field('acks', int16),
  field('timeout', int32),
  field(
    'topicData',
    compactArray(
      flexibleObject([
        field('topicId', uuid),
        field(
          'partitions',
          compactArray(flexibleObject([field('partition', int32), field('recordSet', compactSizedBytes)])),
        ),
      ]),
    ),
  ),
]);

/**
 * Every version from 3 through 8 shares this exact request wire shape (KIP-98's RecordBatch v2
 * became mandatory at v3; each later version bump only signals a client capability — quota
 * timing in v6, ZSTD in v7, record-level errors in v8 — with no request field changes at all).
 * v9–v12 use the same fields with compact types and tagged fields (KIP-482). v13 replaces the
 * topic name with a topic UUID (KIP-516).
 */
export function createProduceRequest(apiVersion: number, options: ProduceRequestOptions): RequestDefinition {
  const { acks, timeout, transactionalId = null, producerId, producerEpoch, compressionLevel, topicData } = options;
  const compression = options.compression ?? COMPRESSION_TYPES.None;
  const partitionOptions = { compression, compressionLevel, transactionalId, producerId, producerEpoch };
  const schema = apiVersion >= 9 ? flexibleRequestBodySchema : requestBodySchema;

  function encode(header?: Encoder): Encoder | Promise<Encoder> {
    // When compressing, `async` turns a partition's prepare throw into a rejection that
    // `Promise.all` observes, so batches already compressing never reject unhandled.
    const prepareTopicPartition =
      compression === COMPRESSION_TYPES.None
        ? (partition: ProducePartitionData) => preparePartition(partition, partitionOptions)
        : async (partition: ProducePartitionData) => preparePartition(partition, partitionOptions);
    const topicPartitions = topicData.map(({ partitions }) => partitions.map(prepareTopicPartition));
    // Uncompressed batches are prepared synchronously, so the body is written without a promise hop.
    if (isPrepared(topicPartitions)) {
      return writeBody(topicPartitions, header);
    }
    return Promise.all(
      // eslint-disable-next-line @typescript-eslint/await-thenable -- only the compressed partitions are promises
      topicPartitions.map((partitions) => Promise.all(partitions)),
    ).then((partitions) => writeBody(partitions, header));
  }

  return {
    apiKey: API_KEYS.Produce,
    apiVersion,
    apiName: 'Produce',
    // A request sent with acks=0 gets no response at all - the broker never writes one to the
    // wire, so the network layer must know not to wait for one.
    expectResponse: () => acks !== 0,
    encode: () => encode(),
    encodeWithHeader: encode,
  };

  /**
   * `preparedPartitions[i]` holds the prepared partitions of `topicData[i]`. Each record batch is
   * written straight into the frame, so its bytes are copied only once.
   */
  function writeBody(preparedPartitions: readonly PreparedPartition[][], header: Encoder | undefined): Encoder {
    // Upper-bound the framing, including room for the encoder's speculative varint writes.
    let bytes = (header?.size() ?? 0) + 32 + Buffer.byteLength(transactionalId ?? '');
    for (const [index, topic] of topicData.entries()) {
      bytes += apiVersion >= PRODUCE_TOPIC_ID_MIN_VERSION ? 24 : 16 + Buffer.byteLength(topic.topic);
      for (const { recordSet } of preparedPartitions[index] ?? []) bytes += 10 + recordSet.size;
    }
    const encoder = new Encoder(bytes);
    if (header) encoder.writeEncoder(header, { release: true });

    if (apiVersion >= PRODUCE_TOPIC_ID_MIN_VERSION) {
      const encodedTopicData = topicData.map((topic, index) => ({
        topicId: requireTopicId('Produce', apiVersion, topic),
        partitions: preparedPartitions[index] ?? [],
      }));
      flexibleRequestBodySchemaV13.write(encoder, { transactionalId, acks, timeout, topicData: encodedTopicData });
      return encoder;
    }

    const encodedTopicData = topicData.map(({ topic }, index) => ({
      topic,
      partitions: preparedPartitions[index] ?? [],
    }));
    schema.write(encoder, { transactionalId, acks, timeout, topicData: encodedTopicData });
    return encoder;
  }
}

export interface ProducePartitionResult {
  partition: number;
  errorCode: number;
  baseOffset: bigint;
  logAppendTime: bigint;
  logStartOffset: bigint;
}

export interface ProduceTopicResult {
  topicName: string;
  topicId?: Buffer;
  partitions: ProducePartitionResult[];
}

export interface ProduceResponseV3Body {
  topics: ProduceTopicResult[];
  throttleTime: number;
}

const responseBodySchema = object([
  field(
    'topics',
    array(
      object([
        field('topicName', string),
        field(
          'partitions',
          array(
            object([
              field('partition', int32),
              field('errorCode', int16),
              field('baseOffset', int64),
              field('logAppendTime', int64),
            ]),
          ),
        ),
      ]),
    ),
  ),
  field('throttleTime', int32),
]);

export interface LeaderIdAndEpoch {
  leaderId: number;
  leaderEpoch: number;
}

export interface ProduceNodeEndpoint {
  nodeId: number;
  host: string;
  port: number;
  rack: string | null;
}

const produceNodeEndpointSchema = flexibleObject([
  field('nodeId', int32),
  field('host', compactString),
  field('port', int32),
  field('rack', compactNullableString),
]);
const produceNodeEndpointsArraySchema = compactArray(produceNodeEndpointSchema);

/**
 * Reads a Produce partition's trailing tagged fields: CurrentLeader (tag 0, v10+, KIP-951).
 * Each tag's value is `tag:uvarint, size:uvarint, <size> bytes` (KIP-482).
 *
 * @see https://kafka.apache.org/44/design/protocol/
 */
export function readProducePartitionTaggedFields(decoder: Decoder): LeaderIdAndEpoch | null {
  let currentLeader: LeaderIdAndEpoch | null = null;
  decoder.forEachTaggedField((tag, fieldDecoder) => {
    if (tag === 0) {
      currentLeader = { leaderId: fieldDecoder.readInt32(), leaderEpoch: fieldDecoder.readInt32() };
    }
  });

  return currentLeader;
}

/**
 * Reads the Produce response's trailing tagged fields: NodeEndpoints (tag 0, v10+, KIP-951) —
 * the broker addresses for any `currentLeader.leaderId` values in the response the client may
 * not already have cached.
 *
 * @see https://kafka.apache.org/44/design/protocol/
 */
export function readProduceResponseNodeEndpoints(decoder: Decoder): ProduceNodeEndpoint[] {
  let nodeEndpoints: ProduceNodeEndpoint[] = [];
  decoder.forEachTaggedField((tag, fieldDecoder) => {
    if (tag === 0) {
      nodeEndpoints = produceNodeEndpointsArraySchema.read(fieldDecoder);
    }
  });

  return nodeEndpoints;
}

/**
 * Shared by every Produce response version: throw the first partition-level failure found,
 * scanning topics in wire order.
 */
export function parseProduceResponse<
  T extends {
    topics: readonly {
      topicName?: string;
      partitions: readonly { errorCode: number; partition?: number; currentLeader?: LeaderIdAndEpoch | null }[];
    }[];
    nodeEndpoints?: readonly ProduceNodeEndpoint[];
  },
>(data: T): T {
  for (const topic of data.topics) {
    const firstError = topic.partitions.find((p) => failure(p.errorCode));
    if (firstError) {
      throw createErrorFromCode(firstError.errorCode, {
        topic: topic.topicName,
        partition: firstError.partition,
        currentLeader: firstError.currentLeader ?? undefined,
        nodeEndpoints: data.nodeEndpoints,
      });
    }
  }
  return data;
}

/**
 * Response for v3-v4 - identical, so v4's response.ts re-exports this directly. The wire has no
 * `log_start_offset` before v5, so it decodes as -1, the field's default in Kafka's
 * `ProduceResponse.json` and what the Java client reports for these versions.
 */
export const produceResponseV3: ResponseDefinition<ProduceResponseV3Body> = {
  decode: (rawData) => {
    const decoded = responseBodySchema.read(new Decoder(rawData));
    return {
      topics: decoded.topics.map((topic) => ({
        topicName: topic.topicName,
        partitions: topic.partitions.map((partition) => ({ ...partition, logStartOffset: -1n })),
      })),
      throttleTime: decoded.throttleTime,
    };
  },
  parse: parseProduceResponse,
};
