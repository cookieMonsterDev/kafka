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

const NULL_VARINT_BYTES_SIZE = Encoder.sizeOfVarInt(-1);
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

export interface RecordMeasurement {
  /** Header entries on the wire; an array value contributes one entry per element. */
  headerCount: number;
  /** Encoded size of the headers array, including the leading entry-count varint. */
  headersSize: number;
  /** Encoded byte length of `key`, or `-1` when `key` is `null`/`undefined`. */
  keyBytes: number;
  /** Encoded byte length of `value`, or `-1` when `value` is `null`/`undefined`. */
  valueBytes: number;
}

/**
 * UTF-8 byte lengths of string header values collected during `measureRecordBody`, consumed in
 * exact traversal order by `writeRecord`.
 */
export interface MeasuredHeaderValues {
  sizes: number[];
  cursor: number;
}

/**
 * Pre-measured byte lengths from `measureRecordBody` passed into `writeRecord` so string keys,
 * values, and header values are not UTF-8 scanned a second time. All fields must come from the
 * matching measure pass on the same unmodified record.
 */
export interface RecordFieldSizes {
  keyBytes?: number;
  valueBytes?: number;
  headerValues?: MeasuredHeaderValues;
}

function measureNullableBytes(value: Buffer | string | null | undefined): number {
  if (value == null) return -1;
  if (typeof value === 'string') return Buffer.byteLength(value);
  return ArrayBuffer.isView(value) ? value.byteLength : Buffer.byteLength(value);
}

function sizeOfVarIntBytesField(byteLength: number): number {
  return byteLength < 0 ? NULL_VARINT_BYTES_SIZE : Encoder.sizeOfVarInt(byteLength) + byteLength;
}

function sizeOfHeaderValue(value: HeaderValue, headerValueSizes: number[] | undefined): number {
  if (value === null) return NULL_VARINT_BYTES_SIZE;
  if (typeof value === 'string') {
    const valueSize = Buffer.byteLength(value);
    headerValueSizes?.push(valueSize);
    return Encoder.sizeOfVarInt(valueSize) + valueSize;
  }
  const valueSize = ArrayBuffer.isView(value) ? value.byteLength : Buffer.byteLength(value);
  return Encoder.sizeOfVarInt(valueSize) + valueSize;
}

/**
 * Walks the own enumerable keys in `Object.entries` order without building intermediate arrays.
 * Values typed as headers but `undefined` at runtime throw from `Buffer.byteLength`.
 */
function measureHeaders(
  headers: RecordHeaders | undefined,
  measurement: Pick<RecordMeasurement, 'headerCount' | 'headersSize'>,
  headerValueSizes?: number[],
): void {
  let count = 0;
  let entriesSize = 0;
  if (headers === undefined) {
    measurement.headerCount = 0;
    measurement.headersSize = 1;
    return;
  }
  for (const key in headers) {
    if (!Object.hasOwn(headers, key)) continue;
    const value = headers[key] as HeaderValue | HeaderValue[];
    const keyBytes = encodedHeaderKey(key);
    const sizeOfKey = Encoder.sizeOfVarInt(keyBytes.length) + keyBytes.length;
    if (Array.isArray(value)) {
      // Skip holes in sparse arrays to match `forEach` / `Object.entries` semantics without closures.
      for (let i = 0; i < value.length; i++) {
        if (!(i in value)) continue;
        count += 1;
        entriesSize += sizeOfKey + sizeOfHeaderValue(value[i] as HeaderValue, headerValueSizes);
      }
    } else {
      count += 1;
      entriesSize += sizeOfKey + sizeOfHeaderValue(value, headerValueSizes);
    }
  }
  measurement.headerCount = count;
  measurement.headersSize = Encoder.sizeOfVarInt(count) + entriesSize;
}

/** Encoded size of a record's headers array: the entry count followed by every key and value. */
export function sizeOfRecordHeaders(headers: RecordHeaders): number {
  const measurement = { headerCount: 0, headersSize: 0 };
  measureHeaders(headers, measurement);
  return measurement.headersSize;
}

/** Must write the same entries, in the same order, as `measureHeaders` counted and sized. */
function writeHeaderEntries(
  encoder: Encoder,
  headers: RecordHeaders | undefined,
  headerValues: MeasuredHeaderValues | undefined,
): void {
  if (headers === undefined) return;
  for (const key in headers) {
    if (!Object.hasOwn(headers, key)) continue;
    const value = headers[key] as HeaderValue | HeaderValue[];
    const bytes = encodedHeaderKey(key);
    if (Array.isArray(value)) {
      for (let i = 0; i < value.length; i++) {
        if (!(i in value)) continue;
        const item = value[i] as HeaderValue;
        const valueBytes =
          typeof item === 'string' && headerValues !== undefined
            ? headerValues.sizes[headerValues.cursor++]
            : undefined;
        encoder.writeVarIntBytes(bytes).writeVarIntBytes(item, valueBytes);
      }
    } else {
      const valueBytes =
        typeof value === 'string' && headerValues !== undefined ? headerValues.sizes[headerValues.cursor++] : undefined;
      encoder.writeVarIntBytes(bytes).writeVarIntBytes(value, valueBytes);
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
  const measurement: RecordMeasurement = { headerCount: 0, headersSize: 0, keyBytes: -1, valueBytes: -1 };
  const headerValueSizes = headers !== undefined ? [] : undefined;
  const bodyBytes = measureRecordBody(fields, offsetDelta, timestampDelta, measurement, headerValueSizes);
  const target = encoder ?? new Encoder(Encoder.sizeOfVarInt(bodyBytes) + bodyBytes);
  writeRecord(target, fields, offsetDelta, timestampDelta, bodyBytes, measurement.headerCount, {
    keyBytes: measurement.keyBytes,
    valueBytes: measurement.valueBytes,
    headerValues: headerValueSizes !== undefined ? { sizes: headerValueSizes, cursor: 0 } : undefined,
  });
  return target;
}

/**
 * Measures one v2 Record body in bytes and populates `measurement` (`headerCount`, `headersSize`,
 * `keyBytes`, `valueBytes`). When `headerValueSizes` is provided, each string header value's UTF-8
 * byte length is appended in traversal order for `writeRecord` to reuse.
 */
export function measureRecordBody(
  record: Pick<EncodeRecordOptions, 'key' | 'value' | 'headers'>,
  offsetDelta: number,
  timestampDelta: number | bigint,
  measurement: RecordMeasurement,
  headerValueSizes?: number[],
): number {
  measureHeaders(record.headers, measurement, headerValueSizes);
  const keyBytes = measureNullableBytes(record.key);
  const valueBytes = measureNullableBytes(record.value);
  measurement.keyBytes = keyBytes;
  measurement.valueBytes = valueBytes;
  return (
    1 + // always one byte for attributes
    (typeof timestampDelta === 'number'
      ? Encoder.sizeOfVarInt(timestampDelta)
      : Encoder.sizeOfVarLong(timestampDelta)) +
    Encoder.sizeOfVarInt(offsetDelta) +
    sizeOfVarIntBytesField(keyBytes) +
    sizeOfVarIntBytesField(valueBytes) +
    measurement.headersSize
  );
}

/**
 * Writes one v2 Record into `encoder` using the `bodyBytes` and `headerCount` from
 * `measureRecordBody`. Pass `fieldSizes` from the same measure pass so string `key`, `value`, and
 * header values are written without re-scanning their UTF-8 byte lengths.
 */
export function writeRecord(
  encoder: Encoder,
  record: Pick<EncodeRecordOptions, 'key' | 'value' | 'headers'>,
  offsetDelta: number,
  timestampDelta: number | bigint,
  bodyBytes: number,
  headerCount: number,
  fieldSizes?: RecordFieldSizes,
): void {
  encoder.writeVarInt(bodyBytes).writeInt8(0); // no used record attributes at the moment
  if (typeof timestampDelta === 'number') encoder.writeVarInt(timestampDelta);
  else encoder.writeVarLong(timestampDelta);
  encoder
    .writeVarInt(offsetDelta)
    .writeVarIntBytes(record.key, fieldSizes?.keyBytes)
    .writeVarIntBytes(record.value, fieldSizes?.valueBytes)
    .writeVarInt(headerCount);
  writeHeaderEntries(encoder, record.headers, fieldSizes?.headerValues);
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

// Most header keys are short and few; these limits bound the per-batch work and memory, and
// stop probing in batches whose keys keep changing.
const MAX_CACHED_HEADER_KEYS_PER_BATCH = 8;
const MAX_CACHED_BATCH_HEADER_KEY_BYTES = 32;
const MAX_BATCH_HEADER_KEY_MISSES = 8;

interface CachedHeaderKey {
  bytes: Buffer;
  key: string;
}

/**
 * Values the records of one batch repeat, reused while decoding that batch: the last timestamp
 * delta and its timestamp, and header keys by header position, so records that repeat the same
 * keys skip the UTF-8 conversion. Create one per batch with {@link createRecordDecodeCache}.
 */
export interface RecordDecodeCache {
  timestampDelta: number | bigint;
  timestamp: bigint;
  headerKeys: (CachedHeaderKey | undefined)[];
  headerKeyMisses: number;
}

export function createRecordDecodeCache(firstTimestamp: bigint): RecordDecodeCache {
  return { timestampDelta: 0, timestamp: firstTimestamp, headerKeys: [], headerKeyMisses: 0 };
}

function throwRecordOverrun(recordStart: number, recordEnd: number): never {
  throw new RangeError(`Record fields overran the record length (${recordEnd - recordStart} bytes)`);
}

// A plain loop instead of `Buffer.compare`, which would add a native call for every key of at most
// `MAX_CACHED_BATCH_HEADER_KEY_BYTES` bytes.
function hasSameBytes(buffer: Buffer, start: number, cached: Buffer): boolean {
  for (let i = 0; i < cached.length; i++) {
    if (buffer[start + i] !== cached[i]) return false;
  }
  return true;
}

/**
 * Reads one header key, reusing the cached string when the bytes at this header position equal
 * the cached key's bytes exactly. After `MAX_BATCH_HEADER_KEY_MISSES` mismatches the rest of the
 * batch decodes every key without probing.
 */
function readHeaderKey(decoder: Decoder, position: number, cache: RecordDecodeCache | undefined): string {
  if (
    cache === undefined ||
    position >= MAX_CACHED_HEADER_KEYS_PER_BATCH ||
    cache.headerKeyMisses >= MAX_BATCH_HEADER_KEY_MISSES
  ) {
    return String(decoder.readVarIntString());
  }
  const lengthStart = decoder.offset;
  const byteLength = decoder.readVarInt();
  const start = decoder.offset;
  const end = start + byteLength;
  const { buffer } = decoder;
  if (byteLength < 0 || end > buffer.length) {
    // Null, invalid and truncated keys take the uncached path, which handles each case.
    decoder.offset = lengthStart;
    return String(decoder.readVarIntString());
  }
  decoder.offset = end;
  if (byteLength > MAX_CACHED_BATCH_HEADER_KEY_BYTES) return buffer.toString('utf8', start, end);

  const cached = cache.headerKeys[position];
  if (cached !== undefined) {
    if (cached.bytes.length === byteLength && hasSameBytes(buffer, start, cached.bytes)) return cached.key;
    cache.headerKeyMisses += 1;
  }
  const key = buffer.toString('utf8', start, end);
  cache.headerKeys[position] = { bytes: buffer.subarray(start, end), key };
  return key;
}

/** Always returns a fresh object, even with no headers, because callers may mutate it. */
function decodeHeaders(
  decoder: Decoder,
  recordStart: number,
  recordEnd: number,
  cache: RecordDecodeCache | undefined,
): Record<string, HeaderValue | HeaderValue[]> {
  const headers: Record<string, HeaderValue | HeaderValue[]> = {};
  const headerCount = decoder.readVarInt();
  for (let i = 0; i < headerCount; i++) {
    const headerKey = readHeaderKey(decoder, i, cache);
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
 * with no per-record decoder, and throws a `RangeError` when the fields overrun `recordEnd`. Pass
 * the same `cache` to every record of one batch, and only that batch, to reuse repeated values.
 *
 * The result is an object literal with no accessors, built with its fields in one fixed order, so
 * every record shares one V8 hidden class. Getters on a literal are defined through a runtime call
 * with fresh closures per record, which moved each record into slow dictionary mode.
 */
export function decodeRecord(
  decoder: Decoder,
  batchContext: RecordBatchContext,
  recordEnd: number = decoder.buffer.length,
  cache?: RecordDecodeCache,
): DecodedRecord {
  const recordStart = decoder.offset;
  const attributes = decoder.readInt8();
  const timestampDelta = decoder.readVarLongNumberOrBigInt();
  const offsetDelta = decoder.readVarInt();
  const key = decoder.readVarIntBytes();
  const value = decoder.readVarIntBytes();
  if (decoder.offset > recordEnd) throwRecordOverrun(recordStart, recordEnd);
  const headers = decodeHeaders(decoder, recordStart, recordEnd, cache);
  if (decoder.offset > recordEnd) throwRecordOverrun(recordStart, recordEnd);
  decoder.offset = recordEnd;

  const { firstOffset, firstTimestamp, maxTimestamp, timestampType } = batchContext;
  let timestamp = maxTimestamp;
  if (timestampType !== TIMESTAMP_TYPES.LOG_APPEND_TIME) {
    if (cache?.timestampDelta === timestampDelta) {
      timestamp = cache.timestamp;
    } else {
      timestamp = firstTimestamp + BigInt(timestampDelta);
      if (cache) {
        cache.timestampDelta = timestampDelta;
        cache.timestamp = timestamp;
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
