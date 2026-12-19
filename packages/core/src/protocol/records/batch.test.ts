import { describe, expect, it } from 'vitest';
import { KafkaCorruptRecordError } from '../../errors';
import { bufferPoolStats, clearBufferPool } from '../buffer-pool';
import { gzipCodec } from '../compression/gzip';
import { COMPRESSION_TYPES, CompressionCodecs, type CompressionCodecFactory } from '../compression/index';
import { Decoder } from '../decoder';
import { Encoder } from '../encoder';
import { TIMESTAMP_TYPES } from '../enums/timestamp-types';
import { decodeRecordBatch, encodeRecordBatch, prepareRecordBatch, RECORD_BATCH_OVERHEAD_BYTES } from './batch';
import { encodeRecord } from './record';

// One gzip-compressed record batch.
const V0_RECORD_BATCH_FIXTURE = Buffer.from([
  0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 113, 0, 0, 0, 0, 2, 228, 195, 36, 165, 0, 9, 0, 0, 0, 0, 0, 0, 1, 115, 237, 245, 255,
  167, 0, 0, 1, 115, 237, 245, 255, 201, 255, 255, 255, 255, 255, 255, 255, 255, 0, 0, 0, 0, 0, 0, 0, 0, 0, 1, 31, 139,
  8, 0, 0, 0, 0, 0, 0, 19, 11, 99, 96, 96, 224, 202, 78, 173, 212, 53, 112, 40, 75, 204, 41, 77, 213, 53, 208, 53, 50,
  48, 50, 208, 53, 176, 208, 53, 52, 9, 49, 52, 183, 50, 52, 182, 50, 176, 208, 51, 179, 48, 138, 98, 0, 0, 181, 227,
  241, 167, 44, 0, 0, 0,
]);

describe('protocol/records/batch', () => {
  it('decodes a known-good gzip-compressed fixture', async () => {
    const decoded = await decodeRecordBatch(new Decoder(V0_RECORD_BATCH_FIXTURE));

    expect(decoded).toMatchObject({
      firstOffset: 0n,
      firstTimestamp: 1597425188775n,
      partitionLeaderEpoch: 0,
      inTransaction: false,
      isControlBatch: false,
      lastOffsetDelta: 0,
      producerId: -1n,
      producerEpoch: 0,
      firstSequence: 0,
      maxTimestamp: 1597425188809n,
      timestampType: TIMESTAMP_TYPES.LOG_APPEND_TIME,
    });
    expect(decoded.records).toHaveLength(1);
  });

  it('round-trips an uncompressed batch with multiple records', async () => {
    const records = [
      encodeRecord({ offsetDelta: 0, key: 'k0', value: 'v0' }),
      encodeRecord({ offsetDelta: 1, key: 'k1', value: 'v1' }),
      encodeRecord({ offsetDelta: 2, key: 'k2', value: 'v2' }),
    ];

    const encoded = await encodeRecordBatch({
      firstOffset: 100n,
      lastOffsetDelta: 2,
      records,
    });

    const fetchDecoder = new Decoder(encoded.buffer);
    const decoded = await decodeRecordBatch(fetchDecoder);

    expect(decoded.firstOffset).toBe(100n);
    expect(decoded.records).toHaveLength(3);
    expect(decoded.records.map((r) => r.key?.toString())).toEqual(['k0', 'k1', 'k2']);
    expect(decoded.records.map((r) => r.value?.toString())).toEqual(['v0', 'v1', 'v2']);
    expect(decoded.records.map((r) => r.offset)).toEqual([100n, 101n, 102n]);
    expect(decoded.records.map((r) => r.byteSize)).toEqual(records.map((r) => r.size() - 1));
  });

  it('round-trips headers that repeat their keys on every record', async () => {
    const records = Array.from({ length: 4 }, (_, index) =>
      encodeRecord({
        offsetDelta: index,
        key: 'k',
        value: 'v',
        headers: { 'trace-id': `t${index}`, kind: ['a', 'b'] },
      }),
    );

    const encoded = await encodeRecordBatch({ lastOffsetDelta: 3, records });
    const decoded = await decodeRecordBatch(new Decoder(encoded.buffer));

    expect(decoded.records.map((r) => r.headers)).toEqual(
      Array.from({ length: 4 }, (_, index) => ({
        'trace-id': Buffer.from(`t${index}`),
        kind: [Buffer.from('a'), Buffer.from('b')],
      })),
    );
  });

  it('RECORD_BATCH_OVERHEAD_BYTES is the size of an encoded batch with no records', async () => {
    const encoded = await encodeRecordBatch({ records: [] });
    expect(encoded.size()).toBe(RECORD_BATCH_OVERHEAD_BYTES);
  });

  it('rejects a record whose length prefix runs past the end of the batch', async () => {
    const encoded = await encodeRecordBatch({ records: [encodeRecord({ key: 'k', value: 'v' })] });
    const corrupted = Buffer.from(encoded.buffer);
    const recordLengthIndex = RECORD_BATCH_OVERHEAD_BYTES; // the first record's length varint follows the header
    corrupted[recordLengthIndex] = 0x7e; // zigzag 63, longer than the record bytes that follow

    expect(() => decodeRecordBatch(new Decoder(corrupted), { checkCrcs: false })).toThrow(RangeError);
  });

  it('encodes an uncompressed batch synchronously and returns a promise only when compressing', async () => {
    const records = [encodeRecord({ key: 'k', value: 'v' })];

    expect(encodeRecordBatch({ records })).toBeInstanceOf(Encoder);
    const compressed = encodeRecordBatch({ compression: COMPRESSION_TYPES.GZIP, records });
    expect(compressed).toBeInstanceOf(Promise);
    await expect(compressed).resolves.toBeInstanceOf(Encoder);
  });

  it('round-trips a gzip-compressed batch', async () => {
    const records = [encodeRecord({ key: 'k', value: 'v'.repeat(100) })];
    const encoded = await encodeRecordBatch({ compression: COMPRESSION_TYPES.GZIP, records });

    const decoded = await decodeRecordBatch(new Decoder(encoded.buffer));
    expect(decoded.records).toHaveLength(1);
    expect(decoded.records[0]?.value?.toString()).toBe('v'.repeat(100));
  });

  it('round-trips an lz4-compressed batch', async () => {
    const records = [encodeRecord({ key: 'k', value: 'v'.repeat(100) })];
    const encoded = await encodeRecordBatch({ compression: COMPRESSION_TYPES.LZ4, records });

    const decoded = await decodeRecordBatch(new Decoder(encoded.buffer));
    expect(decoded.records).toHaveLength(1);
    expect(decoded.records[0]?.value?.toString()).toBe('v'.repeat(100));
  });

  it('round-trips a zstd-compressed batch', async () => {
    const records = [encodeRecord({ key: 'k', value: 'v'.repeat(100) })];
    const encoded = await encodeRecordBatch({ compression: COMPRESSION_TYPES.ZSTD, records });

    const decoded = await decodeRecordBatch(new Decoder(encoded.buffer));
    expect(decoded.records).toHaveLength(1);
    expect(decoded.records[0]?.value?.toString()).toBe('v'.repeat(100));
  });

  it('marks the batch transactional when requested', async () => {
    const encoded = await encodeRecordBatch({ transactional: true, records: [encodeRecord({ value: 'v' })] });
    const decoded = await decodeRecordBatch(new Decoder(encoded.buffer));
    expect(decoded.inTransaction).toBe(true);
  });

  it('throws KafkaPartialMessageError when the batch is truncated', async () => {
    const encoded = await encodeRecordBatch({ records: [encodeRecord({ value: 'v' })] });
    const truncated = encoded.buffer.subarray(0, encoded.buffer.length - 5);
    expect(() => decodeRecordBatch(new Decoder(truncated))).toThrow(/partial record batch/);
  });

  it('in-place writeRecords matches pre-encoded records byte-for-byte', async () => {
    const options = {
      firstOffset: 100n,
      firstTimestamp: 1_500_000_000_000,
      maxTimestamp: 1_500_000_000_100,
      lastOffsetDelta: 2,
      producerId: 7n,
      producerEpoch: 1,
      firstSequence: 3,
    };
    const records = [
      encodeRecord({ offsetDelta: 0, key: 'k0', value: 'v0' }),
      encodeRecord({ offsetDelta: 1, key: 'k1', value: 'v1' }),
      encodeRecord({ offsetDelta: 2, key: 'k2', value: 'v2' }),
    ];

    const copied = await encodeRecordBatch({ ...options, records });
    const inplace = await encodeRecordBatch({
      ...options,
      recordCount: 3,
      writeRecords: (encoder) => {
        encodeRecord({ offsetDelta: 0, key: 'k0', value: 'v0' }, encoder);
        encodeRecord({ offsetDelta: 1, key: 'k1', value: 'v1' }, encoder);
        encodeRecord({ offsetDelta: 2, key: 'k2', value: 'v2' }, encoder);
      },
    });

    expect(inplace.buffer).toEqual(copied.buffer);
  });

  it.each([
    ['uncompressed', COMPRESSION_TYPES.None],
    ['GZIP', COMPRESSION_TYPES.GZIP],
  ])('prepareRecordBatch writes a %s batch in place, matching encodeRecordBatch', async (_label, compression) => {
    const options = {
      compression,
      firstTimestamp: 1_500_000_000_000,
      maxTimestamp: 1_500_000_000_100,
      lastOffsetDelta: 1,
      producerId: 7n,
      producerEpoch: 1,
      firstSequence: 3,
      transactional: true,
    };
    const records = [
      encodeRecord({ offsetDelta: 0, key: 'k0', value: 'v0'.repeat(50) }),
      encodeRecord({ offsetDelta: 1, key: 'k1', value: 'v1'.repeat(50) }),
    ];
    const recordsBytes = records.reduce((size, record) => size + record.size(), 0);

    const expected = await encodeRecordBatch({ ...options, records });
    const prepared = await prepareRecordBatch({
      ...options,
      recordCount: records.length,
      recordsBytes,
      writeRecords: (encoder) => void encoder.writeEncoderArray(records),
    });
    const target = new Encoder().writeInt32(42);
    prepared.write(target);

    expect(prepared.size).toBe(expected.size());
    expect(target.buffer.subarray(4)).toEqual(expected.buffer);
  });

  describe('prepareRecordBatch with compression returns its temp records buffer to the pool', () => {
    const records = [encodeRecord({ key: 'k', value: 'v'.repeat(256) })];
    const options = {
      recordCount: records.length,
      recordsBytes: records.reduce((size, record) => size + record.size(), 0),
      writeRecords: (encoder: Encoder) => void encoder.writeEncoderArray(records),
    };

    it('once the codec resolves', async () => {
      clearBufferPool();
      await prepareRecordBatch({ ...options, compression: COMPRESSION_TYPES.GZIP });

      const { acquireCount, releaseCount } = bufferPoolStats();
      expect(acquireCount).toBeGreaterThan(0);
      expect(releaseCount).toBe(acquireCount);
    });

    it('once the codec rejects', async () => {
      const original = CompressionCodecs[COMPRESSION_TYPES.GZIP] as CompressionCodecFactory;
      CompressionCodecs[COMPRESSION_TYPES.GZIP] = () => ({
        ...gzipCodec,
        compress: () => Promise.reject(new Error('compress failed')),
      });
      try {
        clearBufferPool();
        await expect(prepareRecordBatch({ ...options, compression: COMPRESSION_TYPES.GZIP })).rejects.toThrow(
          'compress failed',
        );

        const { acquireCount, releaseCount } = bufferPoolStats();
        expect(acquireCount).toBeGreaterThan(0);
        expect(releaseCount).toBe(acquireCount);
      } finally {
        CompressionCodecs[COMPRESSION_TYPES.GZIP] = original;
      }
    });

    it('when writing the records throws', async () => {
      clearBufferPool();
      const writeRecords = (): void => {
        throw new Error('write failed');
      };
      await expect(
        prepareRecordBatch({ ...options, compression: COMPRESSION_TYPES.GZIP, writeRecords }),
      ).rejects.toThrow('write failed');

      const { acquireCount, releaseCount } = bufferPoolStats();
      expect(acquireCount).toBeGreaterThan(0);
      expect(releaseCount).toBe(acquireCount);
    });
  });

  it('compressionLevel threads through to the codec: gzip level 1 vs 9 change the encoded size', async () => {
    const payload = Array.from({ length: 8000 }, (_, i) => `record-${i % 37}-value-${(i * 7) % 53}`).join(',');
    const records = [encodeRecord({ key: 'k', value: payload })];

    const fast = await encodeRecordBatch({ compression: COMPRESSION_TYPES.GZIP, compressionLevel: 1, records });
    const best = await encodeRecordBatch({ compression: COMPRESSION_TYPES.GZIP, compressionLevel: 9, records });

    expect(fast.buffer.length).toBeGreaterThan(best.buffer.length);

    const decodedFast = await decodeRecordBatch(new Decoder(fast.buffer));
    const decodedBest = await decodeRecordBatch(new Decoder(best.buffer));
    expect(decodedFast.records[0]?.value?.toString()).toBe(payload);
    expect(decodedBest.records[0]?.value?.toString()).toBe(payload);
  });

  describe('checkCrcs', () => {
    it('defaults to true and rejects a batch whose CRC does not match its bytes', async () => {
      const encoded = await encodeRecordBatch({ records: [encodeRecord({ key: 'k', value: 'v' })] });
      const corrupted = Buffer.from(encoded.buffer);
      // Flip the value byte `v` (the last byte is the header count), leaving the CRC field untouched.
      const flipIndex = corrupted.length - 2;
      corrupted[flipIndex] = (corrupted[flipIndex] as number) ^ 0xff;

      expect(() => decodeRecordBatch(new Decoder(corrupted))).toThrow(KafkaCorruptRecordError);
      expect(() => decodeRecordBatch(new Decoder(corrupted))).toThrow(/CRC mismatch/);
    });

    it('checkCrcs: false skips the check and decodes the corrupted batch anyway', async () => {
      const encoded = await encodeRecordBatch({ records: [encodeRecord({ key: 'k', value: 'v' })] });
      const corrupted = Buffer.from(encoded.buffer);
      const flipIndex = corrupted.length - 2;
      corrupted[flipIndex] = (corrupted[flipIndex] as number) ^ 0xff;

      const decoded = await decodeRecordBatch(new Decoder(corrupted), { checkCrcs: false });
      expect(decoded.records).toHaveLength(1);
      expect(decoded.records[0]?.value).toEqual(Buffer.from([0x76 ^ 0xff]));
    });

    it('checkCrcs: true (explicit) still accepts a valid batch', async () => {
      const encoded = await encodeRecordBatch({ records: [encodeRecord({ key: 'k', value: 'v' })] });
      const decoded = await decodeRecordBatch(new Decoder(encoded.buffer), { checkCrcs: true });
      expect(decoded.records).toHaveLength(1);
    });
  });
});
