import { KafkaCorruptRecordError, KafkaPartialMessageError } from '../../errors';
import {
  COMPRESSION_CODEC_MASK,
  COMPRESSION_TYPES,
  lookupCodec,
  lookupCodecByAttributes,
  type CompressionType,
} from '../compression/index';
import { crc32c } from '../crc32c';
import { Decoder } from '../decoder';
import { Encoder } from '../encoder';
import { TIMESTAMP_TYPES } from '../enums/timestamp-types';
import type { SizedBytes } from '../schema';
import {
  createRecordDecodeCache,
  decodeRecord,
  type DecodedRecord,
  type RecordBatchContext,
  type RecordDecodeCache,
} from './record';
import type { RecordSetMetrics } from './record-set-metrics';

/**
 * v2
 * RecordBatch =>
 *  FirstOffset => int64
 *  Length => int32
 *  PartitionLeaderEpoch => int32
 *  Magic => int8
 *  CRC => int32
 *  Attributes => int16
 *  LastOffsetDelta => int32
 *  FirstTimestamp => int64
 *  MaxTimestamp => int64
 *  ProducerId => int64
 *  ProducerEpoch => int16
 *  FirstSequence => int32
 *  Records => [Record]
 */

const MAGIC_BYTE = 2;
const TIMESTAMP_MASK = 0; // the fourth lowest bit, always 0 (since Kafka 0.10.0)
const TRANSACTIONAL_MASK = 16; // the fifth lowest bit
const TIMESTAMP_TYPE_FLAG_MASK = 0x8;
const TRANSACTIONAL_FLAG_MASK = 0x10;
const CONTROL_FLAG_MASK = 0x20;

export interface EncodeRecordBatchOptions {
  compression?: CompressionType;
  /**
   * Passed to the active codec, when it honors one. GZIP maps it straight to zlib's `level`
   * (0-9). ZSTD maps it to `zlib.constants.ZSTD_c_compressionLevel` (roughly 1-22). Snappy and
   * LZ4 have no compression-level concept in this client's codecs and ignore it.
   */
  compressionLevel?: number;
  firstOffset?: bigint;
  firstTimestamp?: number;
  maxTimestamp?: number;
  partitionLeaderEpoch?: number;
  lastOffsetDelta?: number;
  transactional?: boolean;
  producerId?: bigint;
  producerEpoch?: number;
  firstSequence?: number;
  /** Already-encoded records, e.g. via `encodeRecord()`. Ignored when `writeRecords` is set. */
  records?: readonly Encoder[];
  /** Record count on the wire. Defaults to `records.length`. Required when using `writeRecords`. */
  recordCount?: number;
  /** Write records in place into the batch encoder (or a temp encoder when compressing). */
  writeRecords?: (encoder: Encoder) => void;
}

/**
 * Size of the full v2 RecordBatch header, baseOffset through the records count (including
 * baseOffset and batchLength), matching Java `DefaultRecordBatch.RECORD_BATCH_OVERHEAD`.
 */
export const RECORD_BATCH_OVERHEAD_BYTES = 61;

function sizeOfEncodedRecords(records: readonly Encoder[]): number {
  let size = 0;
  for (const record of records) {
    size += record.size();
  }
  return size;
}

/**
 * Writes a v2 RecordBatch at `encoder`'s current offset; `writeRecords` writes its records, either
 * uncompressed or already compressed with `compression`.
 */
function writeRecordBatch(
  encoder: Encoder,
  {
    compression = COMPRESSION_TYPES.None,
    firstOffset = 0n,
    firstTimestamp = Date.now(),
    maxTimestamp = Date.now(),
    partitionLeaderEpoch = 0,
    lastOffsetDelta = 0,
    transactional = false,
    producerId = -1n, // for idempotent messages
    producerEpoch = 0, // for idempotent messages
    firstSequence = 0, // for idempotent messages
  }: EncodeRecordBatchOptions,
  recordCount: number,
  writeRecords: (encoder: Encoder) => void,
): void {
  const compressionCodecBits = compression & COMPRESSION_CODEC_MASK;
  const inTransactionBit = transactional ? TRANSACTIONAL_MASK : 0;
  const attributes = compressionCodecBits | TIMESTAMP_MASK | inTransactionBit;

  encoder.writeInt64(firstOffset);

  const lengthOffset = encoder.size();
  encoder.writeInt32(0);

  encoder.writeInt32(partitionLeaderEpoch);
  encoder.writeInt8(MAGIC_BYTE);

  const crcOffset = encoder.size();
  encoder.writeUInt32(0);

  // CRC32C covers attributes through the last record:
  // https://github.com/apache/kafka/blob/0.11.0.1/clients/src/main/java/org/apache/kafka/common/record/DefaultRecordBatch.java#L148
  const bodyStart = encoder.size();
  encoder
    .writeInt16(attributes)
    .writeInt32(lastOffsetDelta)
    .writeInt64(firstTimestamp)
    .writeInt64(maxTimestamp)
    .writeInt64(producerId)
    .writeInt16(producerEpoch)
    .writeInt32(firstSequence)
    .writeInt32(recordCount);
  writeRecords(encoder);

  const end = encoder.size();
  encoder.writeInt32At(lengthOffset, end - lengthOffset - 4);
  encoder.writeUInt32At(crcOffset, crc32c(encoder.buffer.subarray(bodyStart)));
}

export interface PrepareRecordBatchOptions extends Omit<
  EncodeRecordBatchOptions,
  'records' | 'recordCount' | 'writeRecords'
> {
  recordCount: number;
  /**
   * Size in bytes of everything `writeRecords` writes. It must be exact for a batch written into a
   * larger encoder, whose length prefix is written first.
   */
  recordsBytes: number;
  writeRecords: (encoder: Encoder) => void;
}

async function compressRecords(
  compression: CompressionType,
  { compressionLevel, recordsBytes, writeRecords }: PrepareRecordBatchOptions,
): Promise<Buffer> {
  const codec = lookupCodec(compression);
  if (!codec) {
    throw new Error(`Invariant violated: no codec registered for compression type ${compression}`);
  }
  const recordsEncoder = new Encoder(recordsBytes);
  try {
    writeRecords(recordsEncoder);
    return await codec.compress(recordsEncoder, compressionLevel);
  } finally {
    // `CompressionCodec.compress` must not touch the encoder once it settles, so its pooled
    // buffer can go back now instead of to GC.
    recordsEncoder.release();
  }
}

/**
 * Prepares a v2 RecordBatch to be written straight into a larger encoder, such as a Produce
 * request frame, so the batch never needs a buffer of its own. Uncompressed records are written
 * only when `write` runs. Compressed records are compressed here, so a promise is returned only
 * then.
 */
export function prepareRecordBatch(options: PrepareRecordBatchOptions): SizedBytes | Promise<SizedBytes> {
  const { compression = COMPRESSION_TYPES.None, recordCount, recordsBytes, writeRecords } = options;
  if (compression === COMPRESSION_TYPES.None) {
    return {
      size: RECORD_BATCH_OVERHEAD_BYTES + recordsBytes,
      write: (encoder) => writeRecordBatch(encoder, options, recordCount, writeRecords),
    };
  }
  return compressRecords(compression, options).then((compressedRecords) => ({
    size: RECORD_BATCH_OVERHEAD_BYTES + compressedRecords.length,
    write: (encoder) =>
      writeRecordBatch(
        encoder,
        options,
        recordCount,
        (batchEncoder) => void batchEncoder.writeBuffer(compressedRecords),
      ),
  }));
}

function encodeOnItsOwn(batch: SizedBytes): Encoder {
  const encoder = new Encoder(batch.size);
  batch.write(encoder);
  return encoder;
}

/**
 * Encodes a v2 RecordBatch into an encoder of its own. Returns the encoder directly for an
 * uncompressed batch and a promise only when a codec has to compress the records.
 */
export function encodeRecordBatch(options: EncodeRecordBatchOptions = {}): Encoder | Promise<Encoder> {
  const { records = [] } = options;
  const batch = prepareRecordBatch({
    ...options,
    recordCount: options.recordCount ?? records.length,
    // Only a capacity hint here: with `writeRecords` the size is unknown, and the batch's own
    // encoder grows as needed.
    recordsBytes: sizeOfEncodedRecords(records),
    writeRecords: options.writeRecords ?? ((encoder) => void encoder.writeEncoderArray(records)),
  });
  return batch instanceof Promise ? batch.then(encodeOnItsOwn) : encodeOnItsOwn(batch);
}

export type DecodedRecordBatch = Omit<RecordBatchContext, 'magicByte'> & {
  records: DecodedRecord[];
};

function decodeRecords(
  decoder: Decoder,
  length: number,
  batchContext: RecordBatchContext,
  records: DecodedRecord[],
  metrics: RecordSetMetrics | undefined,
): DecodedRecord[] {
  const start = decoder.offset;
  const cache = createRecordDecodeCache(batchContext.firstTimestamp);
  for (let i = 0; i < length; i++) {
    records.push(decodeOneRecord(decoder, batchContext, cache));
  }
  if (metrics && length > 0) {
    metrics.bytes += RECORD_BATCH_OVERHEAD_BYTES + decoder.offset - start;
    metrics.hasControlRecords ||= batchContext.isControlBatch;
  }
  return records;
}

/** Decodes a length-prefixed record in place, without a per-record buffer view or decoder. */
function decodeOneRecord(decoder: Decoder, batchContext: RecordBatchContext, cache: RecordDecodeCache): DecodedRecord {
  const recordLength = decoder.readVarInt();
  const recordEnd = decoder.offset + recordLength;
  if (recordLength < 0 || recordEnd > decoder.buffer.length) {
    throw new RangeError(
      `Record length ${recordLength} does not fit the ${decoder.buffer.length - decoder.offset} remaining bytes`,
    );
  }
  return decodeRecord(decoder, batchContext, recordEnd, cache);
}

export interface DecodeRecordBatchOptions {
  /**
   * Verify the batch's CRC-32C on decode and throw {@link KafkaCorruptRecordError} on mismatch.
   * Default `true` (matches `ConsumerConfig.checkCrcs`). Set `false` to skip the check for
   * throughput - silent data corruption then goes undetected.
   */
  checkCrcs?: boolean;
  /** Append uncompressed records directly to the partition's array. */
  records?: DecodedRecord[];
  metrics?: RecordSetMetrics;
}

export function decodeRecordBatch(
  fetchDecoder: Decoder,
  { checkCrcs = true, records, metrics }: DecodeRecordBatchOptions = {},
): DecodedRecordBatch | Promise<DecodedRecordBatch> {
  const firstOffset = fetchDecoder.readInt64();
  const length = fetchDecoder.readInt32();
  const decoder = fetchDecoder.slice(length);
  fetchDecoder.forward(length);

  const remainingBytes = Buffer.byteLength(decoder.buffer);
  if (remainingBytes < length) {
    throw new KafkaPartialMessageError(
      `Tried to decode a partial record batch: remainingBytes(${remainingBytes}) < recordBatchLength(${length})`,
    );
  }

  const partitionLeaderEpoch = decoder.readInt32();

  // The magic byte was read by the Fetch protocol to distinguish the record batch from the
  // legacy message set. It's not used here directly, but it has to be read off the wire.
  const magicByte = decoder.readInt8();

  const crc = decoder.readUInt32();
  // CRC32C covers attributes through the last record - everything from here to the end of
  // `decoder.buffer` (which is exactly this batch's `length` bytes), matching the encode side.
  const bodyStart = decoder.offset;

  const attributes = decoder.readInt16();
  const lastOffsetDelta = decoder.readInt32();
  const firstTimestamp = decoder.readInt64();
  const maxTimestamp = decoder.readInt64();
  const producerId = decoder.readInt64();
  const producerEpoch = decoder.readInt16();
  const firstSequence = decoder.readInt32();

  const inTransaction = (attributes & TRANSACTIONAL_FLAG_MASK) > 0;
  const isControlBatch = (attributes & CONTROL_FLAG_MASK) > 0;
  const timestampType =
    (attributes & TIMESTAMP_TYPE_FLAG_MASK) > 0 ? TIMESTAMP_TYPES.LOG_APPEND_TIME : TIMESTAMP_TYPES.CREATE_TIME;

  const codec = lookupCodecByAttributes(attributes);

  const batchContext: Omit<RecordBatchContext, 'magicByte'> = {
    firstOffset,
    firstTimestamp,
    partitionLeaderEpoch,
    inTransaction,
    isControlBatch,
    lastOffsetDelta,
    producerId,
    producerEpoch,
    firstSequence,
    maxTimestamp,
    timestampType,
  };

  if (checkCrcs) {
    const computedCrc = crc32c(decoder.buffer.subarray(bodyStart));
    if (computedCrc !== crc) {
      throw new KafkaCorruptRecordError(`Record batch CRC mismatch: expected ${crc}, computed ${computedCrc}`, {
        expectedCrc: crc,
        computedCrc,
      });
    }
  }

  const lengthOnWire = decoder.readInt32();
  const context = { ...batchContext, magicByte };
  if (codec && lengthOnWire > 0) {
    return Promise.resolve(codec.decompress(decoder.readAll())).then((output) => ({
      ...batchContext,
      records: decodeRecords(new Decoder(output), lengthOnWire, context, [], metrics),
    }));
  }
  if (!codec && lengthOnWire < -1) throw new RangeError('Invalid record count');
  return { ...batchContext, records: decodeRecords(decoder, lengthOnWire, context, records ?? [], metrics) };
}
