import { Decoder } from '../decoder';
import { Encoder } from '../encoder';
import type { TimestampType } from '../enums/timestamp-types';
import { TIMESTAMP_TYPES } from '../enums/timestamp-types';

/**
 * v2
 * Record =>
 *   Length => Varint
 *   Attributes => Int8
 *   TimestampDelta => Varlong
 *   OffsetDelta => Varint
 *   Key => varInt|Bytes
 *   Value => varInt|Bytes
 *   Headers => [HeaderKey HeaderValue]
 *     HeaderKey => VarInt|String
 *     HeaderValue => VarInt|Bytes
 */

export type HeaderValue = Buffer | string | null;

export interface RecordHeaders {
  [key: string]: HeaderValue | HeaderValue[];
}

export interface EncodeRecordOptions {
  offsetDelta?: number;
  timestampDelta?: bigint;
  key?: Buffer | string | null;
  value?: Buffer | string | null;
  headers?: RecordHeaders;
}

const NULL_HEADER_VALUE_SIZE = Encoder.sizeOfVarInt(-1);
const MAX_CACHED_HEADER_KEYS = 256;
const MAX_CACHED_HEADER_KEY_LENGTH = 128;
const encodedHeaderKeys = new Map<string, Buffer>();

function encodedHeaderKey(key: string): Buffer {
  const cached = encodedHeaderKeys.get(key);
  if (cached) return cached;
  const bytes = Buffer.from(key);
  if (key.length <= MAX_CACHED_HEADER_KEY_LENGTH) {
    if (encodedHeaderKeys.size === MAX_CACHED_HEADER_KEYS) encodedHeaderKeys.clear();
    encodedHeaderKeys.set(key, bytes);
  }
  return bytes;
}

interface HeadersMeasurement {
  /** Header entries on the wire; an array value contributes one entry per element. */
  count: number;
  /** Encoded size of the headers array, including the leading entry-count varint. */
  size: number;
}

function sizeOfHeaderValue(value: HeaderValue): number {
  if (value === null) return NULL_HEADER_VALUE_SIZE;
  const valueSize = Buffer.byteLength(value);
  return Encoder.sizeOfVarInt(valueSize) + valueSize;
}

/**
 * Walks the own enumerable keys in `Object.entries` order without building intermediate arrays.
 * Values typed as headers but `undefined` at runtime throw from `Buffer.byteLength`.
 */
function measureHeaders(headers: RecordHeaders | undefined, measurement: HeadersMeasurement): void {
  let count = 0;
  let entriesSize = 0;
  if (headers === undefined) {
    measurement.count = 0;
    measurement.size = 1;
    return;
  }
  for (const key in headers) {
    if (!Object.hasOwn(headers, key)) continue;
    const value = headers[key] as HeaderValue | HeaderValue[];
    const sizeOfKey = Encoder.sizeOfVarIntBytes(encodedHeaderKey(key));
    if (Array.isArray(value)) {
      // `forEach` skips the holes of a sparse array, so a hole is not an entry.
      value.forEach((item) => {
        count += 1;
        entriesSize += sizeOfKey + sizeOfHeaderValue(item);
      });
    } else {
      count += 1;
      entriesSize += sizeOfKey + sizeOfHeaderValue(value);
    }
  }
  measurement.count = count;
  measurement.size = Encoder.sizeOfVarInt(count) + entriesSize;
}

/** Encoded size of a record's headers array: the entry count followed by every key and value. */
export function sizeOfRecordHeaders(headers: RecordHeaders): number {
  const measurement = { count: 0, size: 0 };
  measureHeaders(headers, measurement);
  return measurement.size;
}

/** Must write the same entries, in the same order, as `measureHeaders` counted and sized. */
function writeHeaderEntries(encoder: Encoder, headers: RecordHeaders | undefined): void {
  if (headers === undefined) return;
  for (const key in headers) {
    if (!Object.hasOwn(headers, key)) continue;
    const value = headers[key] as HeaderValue | HeaderValue[];
    const bytes = encodedHeaderKey(key);
    if (Array.isArray(value)) {
      value.forEach((item) => encoder.writeVarIntBytes(bytes).writeVarIntBytes(item));
    } else {
      encoder.writeVarIntBytes(bytes).writeVarIntBytes(value);
    }
  }
}

/**
 * Encode one v2 Record. When `encoder` is provided, bytes are appended in place (RecordBatch
 * hot path). Otherwise a new Encoder is allocated, sized to the record.
 */
export function encodeRecord(record: EncodeRecordOptions = {}, encoder?: Encoder): Encoder {
  const { offsetDelta = 0, timestampDelta = 0, key, value, headers } = record;
  const fields = { key, value, headers };
  const measurement = { count: 0, size: 0 };
  const bodyBytes = measureRecordBody(fields, offsetDelta, timestampDelta, measurement);
  const target = encoder ?? new Encoder(Encoder.sizeOfVarInt(bodyBytes) + bodyBytes);
  writeRecord(target, fields, offsetDelta, timestampDelta, bodyBytes, measurement.count);
  return target;
}

export function measureRecordBody(
  record: Pick<EncodeRecordOptions, 'key' | 'value' | 'headers'>,
  offsetDelta: number,
  timestampDelta: number | bigint,
  headers: HeadersMeasurement,
): number {
  measureHeaders(record.headers, headers);
  return (
    1 + // always one byte for attributes
    (typeof timestampDelta === 'number'
      ? Encoder.sizeOfVarInt(timestampDelta)
      : Encoder.sizeOfVarLong(timestampDelta)) +
    Encoder.sizeOfVarInt(offsetDelta) +
    Encoder.sizeOfVarIntBytes(record.key) +
    Encoder.sizeOfVarIntBytes(record.value) +
    headers.size
  );
}

export function writeRecord(
  encoder: Encoder,
  record: Pick<EncodeRecordOptions, 'key' | 'value' | 'headers'>,
  offsetDelta: number,
  timestampDelta: number | bigint,
  bodyBytes: number,
  headerCount: number,
): void {
  encoder.writeVarInt(bodyBytes).writeInt8(0); // no used record attributes at the moment
  if (typeof timestampDelta === 'number') encoder.writeVarInt(timestampDelta);
  else encoder.writeVarLong(timestampDelta);
  encoder.writeVarInt(offsetDelta).writeVarIntBytes(record.key).writeVarIntBytes(record.value).writeVarInt(headerCount);
  writeHeaderEntries(encoder, record.headers);
}

export interface RecordBatchContext {
  firstOffset: bigint;
  firstTimestamp: bigint;
  partitionLeaderEpoch: number;
  inTransaction: boolean;
  isControlBatch: boolean;
  lastOffsetDelta: number;
  producerId: bigint;
  producerEpoch: number;
  firstSequence: number;
  maxTimestamp: bigint;
  timestampType: TimestampType;
  /**
   * The magic byte is read by the Fetch protocol to distinguish the record batch from the
   * legacy message set; it's carried through the batch context rather than used directly.
   */
  magicByte: number;
}

/**
 * A decoded record: a plain object whose ten fields are all own, enumerable data properties, so
 * object spread, `Object.keys()`, `structuredClone()`, and `JSON.stringify()` see every field.
 */
export interface DecodedRecord {
  magicByte: number;
  attributes: number;
  timestamp: bigint;
  offset: bigint;
  key: Buffer | null;
  value: Buffer | null;
  headers: Record<string, HeaderValue | HeaderValue[]>;
  isControlRecord: boolean;
  batchContext: RecordBatchContext;
  /**
   * This record's on-wire size (post-decompression): attributes, timestamp/offset deltas, key,
   * value, and headers, all together - excluding the record's own length-prefix varint. It is the
   * length already read off the wire to isolate this record's bytes, so byte-usage accounting (e.g.
   * the consumer's adaptive fetch-size controller) can use it without measuring the fields.
   */
  byteSize: number;
}

export interface RecordTimestampCache {
  delta: number | bigint;
  timestamp: bigint;
}

function throwRecordOverrun(recordStart: number, recordEnd: number): never {
  throw new RangeError(`Record fields overran the record length (${recordEnd - recordStart} bytes)`);
}

/** Always returns a fresh object, even with no headers, because callers may mutate it. */
function decodeHeaders(
  decoder: Decoder,
  recordStart: number,
  recordEnd: number,
): Record<string, HeaderValue | HeaderValue[]> {
  const headers: Record<string, HeaderValue | HeaderValue[]> = {};
  const headerCount = decoder.readVarInt();
  for (let i = 0; i < headerCount; i++) {
    const headerKey = String(decoder.readVarIntString());
    const headerValue = decoder.readVarIntBytes();
    // Checked per header so a corrupt header count stops at the record end instead of parsing
    // the following records as headers.
    if (decoder.offset > recordEnd) throwRecordOverrun(recordStart, recordEnd);
    const existing = headers[headerKey];
    if (existing === undefined) {
      headers[headerKey] = headerValue;
    } else if (Array.isArray(existing)) {
      existing.push(headerValue);
    } else {
      headers[headerKey] = [existing, headerValue];
    }
  }
  return headers;
}

/**
 * Decodes one record body that runs from `decoder.offset` to `recordEnd` (the end of the buffer by
 * default) and leaves `decoder` at `recordEnd`. Decoding reads the shared batch decoder in place,
 * with no per-record decoder, and throws a `RangeError` when the fields overrun `recordEnd`.
 *
 * The result is an object literal with no accessors, built with its fields in one fixed order, so
 * every record shares one V8 hidden class. Getters on a literal are defined through a runtime call
 * with fresh closures per record, which moved each record into slow dictionary mode.
 */
export function decodeRecord(
  decoder: Decoder,
  batchContext: RecordBatchContext,
  recordEnd: number = decoder.buffer.length,
  timestamps?: RecordTimestampCache,
): DecodedRecord {
  const recordStart = decoder.offset;
  const attributes = decoder.readInt8();
  const timestampDelta = decoder.readVarLongNumberOrBigInt();
  const offsetDelta = decoder.readVarInt();
  const key = decoder.readVarIntBytes();
  const value = decoder.readVarIntBytes();
  if (decoder.offset > recordEnd) throwRecordOverrun(recordStart, recordEnd);
  const headers = decodeHeaders(decoder, recordStart, recordEnd);
  if (decoder.offset > recordEnd) throwRecordOverrun(recordStart, recordEnd);
  decoder.offset = recordEnd;

  const { firstOffset, firstTimestamp, maxTimestamp, timestampType } = batchContext;
  let timestamp = maxTimestamp;
  if (timestampType !== TIMESTAMP_TYPES.LOG_APPEND_TIME) {
    if (timestamps?.delta === timestampDelta) {
      timestamp = timestamps.timestamp;
    } else {
      timestamp = firstTimestamp + BigInt(timestampDelta);
      if (timestamps) {
        timestamps.delta = timestampDelta;
        timestamps.timestamp = timestamp;
      }
    }
  }

  return {
    magicByte: batchContext.magicByte,
    attributes,
    timestamp,
    offset: firstOffset + BigInt(offsetDelta),
    key,
    value,
    headers,
    isControlRecord: batchContext.isControlBatch,
    batchContext,
    byteSize: recordEnd - recordStart,
  };
}
