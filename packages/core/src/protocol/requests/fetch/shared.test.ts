import { runInNewContext } from 'node:vm';
import { describe, expect, it } from 'vitest';
import { KafkaCorruptRecordError, KafkaOffsetOutOfRange, KafkaProtocolError } from '../../../errors';
import { bufferPoolStats, resetBufferPoolStats } from '../../buffer-pool';
import { COMPRESSION_TYPES, CompressionCodecs, type CompressionCodecFactory } from '../../compression/index';
import { gzipCodec } from '../../compression/gzip';
import { crc32c } from '../../crc32c';
import { Decoder } from '../../decoder';
import { Encoder } from '../../encoder';
import { encodeMessageSet } from '../../message-set/index';
import { encodeRecordBatch, RECORD_BATCH_OVERHEAD_BYTES } from '../../records/batch';
import { encodeRecord } from '../../records/record';
import { createRequest } from '../../request';
import {
  createFetchRequest,
  decodeCompactRecordSet,
  decodeRecordSet,
  fetchRequestHasUsableTopicIds,
  parseFetchResponse,
  readFetchPartitionTaggedFields,
  readFetchResponseNodeEndpoints,
  readTopicName,
  type FetchRequestOptions,
} from './shared';

function fetchOptions(overrides: Partial<FetchRequestOptions> = {}): FetchRequestOptions {
  return {
    replicaId: -1,
    maxWaitTime: 100,
    minBytes: 1,
    maxBytes: 1_048_576,
    topics: [],
    ...overrides,
  };
}

describe('protocol/requests/fetch/shared', () => {
  describe('createFetchRequest', () => {
    const topicIdA = Buffer.alloc(16, 1);
    const topicIdB = Buffer.alloc(16, 2);
    const forgottenId = Buffer.alloc(16, 3);

    it.each([13, 14, 15, 18])('encodes and frames Fetch v%d synchronously via encodeWithHeader', (version) => {
      const request = createFetchRequest(
        version,
        fetchOptions({
          replicaId: 7,
          sessionId: 42,
          sessionEpoch: 7,
          rackId: 'us-east-1a',
          topics: [
            {
              topic: 'orders',
              topicId: topicIdA,
              partitions: [
                { partition: 0, fetchOffset: 10n, maxBytes: 1_048_576 },
                { partition: 1, fetchOffset: 20n, maxBytes: 1_048_576, currentLeaderEpoch: 3, lastFetchedEpoch: 2 },
              ],
            },
            {
              topic: 'payments',
              topicId: topicIdB,
              partitions: [{ partition: 0, fetchOffset: 0n, maxBytes: 512_000, logStartOffset: 5n }],
            },
          ],
          forgottenTopics: [{ topic: 'archived', topicId: forgottenId, partitions: [0, 1, 2] }],
        }),
      );

      resetBufferPoolStats();
      const body = request.encode();
      expect(body).toBeInstanceOf(Encoder);
      if (body instanceof Promise) throw new Error('expected a synchronous encode');
      expect(bufferPoolStats().acquireCount).toBe(1);

      const frameOptions = { correlationId: 99, clientId: 'test-client' };
      const direct = createRequest({ ...frameOptions, request });
      expect(direct).toBeInstanceOf(Encoder);
      if (direct instanceof Promise) throw new Error('expected a synchronous createRequest');

      const viaEncode = createRequest({
        ...frameOptions,
        request: { apiKey: request.apiKey, apiVersion: request.apiVersion, encode: () => body },
      });
      expect(viaEncode).toBeInstanceOf(Encoder);
      if (viaEncode instanceof Promise) throw new Error('expected a synchronous createRequest');

      expect(direct.buffer).toEqual(viaEncode.buffer);
      direct.release();
      viaEncode.release();

      const stats = bufferPoolStats();
      expect(stats.acquireCount).toBeGreaterThan(0);
      expect(stats.releaseCount).toBe(stats.acquireCount);
    });

    it.each([
      [
        'topic missing topicId',
        fetchOptions({ topics: [{ topic: 'orders', partitions: [] }] }),
        /requires a 16-byte topicId for topic orders/,
      ],
      [
        'forgotten topic missing topicId',
        fetchOptions({
          topics: [{ topic: 'orders', topicId: topicIdA, partitions: [] }],
          forgottenTopics: [{ topic: 'archived', partitions: [0] }],
        }),
        /requires a 16-byte topicId for forgotten topic archived/,
      ],
    ])('releases the header buffer when %s throws during createRequest', (_label, options, pattern) => {
      const request = createFetchRequest(18, options);

      resetBufferPoolStats();
      expect(() => createRequest({ correlationId: 1, clientId: 'test-client', request })).toThrow(pattern);
      const stats = bufferPoolStats();
      expect(stats.acquireCount).toBeGreaterThan(0);
      expect(stats.releaseCount).toBe(stats.acquireCount);
    });
  });

  describe('fetchRequestHasUsableTopicIds', () => {
    const usable = Buffer.alloc(16, 1);
    const zero = Buffer.alloc(16);

    it('requires every topic and forgotten topic to carry a usable UUID', () => {
      expect(
        fetchRequestHasUsableTopicIds(fetchOptions({ topics: [{ topic: 'orders', topicId: usable, partitions: [] }] })),
      ).toBe(true);
      expect(fetchRequestHasUsableTopicIds(fetchOptions({ topics: [{ topic: 'orders', partitions: [] }] }))).toBe(
        false,
      );
      expect(
        fetchRequestHasUsableTopicIds(
          fetchOptions({
            topics: [{ topic: 'orders', topicId: usable, partitions: [] }],
            forgottenTopics: [{ topic: 'old', topicId: zero, partitions: [] }],
          }),
        ),
      ).toBe(false);
      expect(
        fetchRequestHasUsableTopicIds(
          fetchOptions({
            topics: [{ topic: 'orders', topicId: usable, partitions: [] }],
            forgottenTopics: [{ topic: 'old', topicId: Buffer.alloc(16, 2), partitions: [0] }],
          }),
        ),
      ).toBe(true);
    });
  });

  describe('readTopicName', () => {
    it('reads a non-null STRING', () => {
      const decoder = new Decoder(new Encoder().writeString('orders').buffer);
      expect(readTopicName(decoder)).toBe('orders');
    });

    it('throws when the broker encodes a null topic name', () => {
      const decoder = new Decoder(new Encoder().writeString(null).buffer);
      expect(() => readTopicName(decoder)).toThrow(RangeError);
    });
  });

  describe('readFetchPartitionTaggedFields', () => {
    it('returns null when there are no tagged fields', () => {
      const decoder = new Decoder(new Encoder().writeUVarInt(0).buffer);
      expect(readFetchPartitionTaggedFields(decoder)).toBeNull();
    });

    it('reads CurrentLeader from tag 1 and skips DivergingEpoch (tag 0)', () => {
      const decoder = new Decoder(
        new Encoder()
          .writeUVarInt(2)
          .writeUVarInt(0)
          .writeUVarInt(8)
          .writeInt32(1)
          .writeInt32(2)
          .writeUVarInt(1)
          .writeUVarInt(8)
          .writeInt32(5)
          .writeInt32(9).buffer,
      );
      expect(readFetchPartitionTaggedFields(decoder)).toEqual({ leaderId: 5, leaderEpoch: 9 });
    });
  });

  describe('readFetchResponseNodeEndpoints', () => {
    it('returns an empty list when there are no tagged fields', () => {
      const decoder = new Decoder(new Encoder().writeUVarInt(0).buffer);
      expect(readFetchResponseNodeEndpoints(decoder)).toEqual([]);
    });

    it('reads NodeEndpoints from tag 0', () => {
      const endpoints = new Encoder()
        .writeUVarInt(2)
        .writeInt32(4)
        .writeUVarIntString('broker-4')
        .writeInt32(9093)
        .writeUVarIntString('az-b')
        .writeUVarInt(0);
      const decoder = new Decoder(
        new Encoder().writeUVarInt(1).writeUVarInt(0).writeUVarInt(endpoints.size()).writeEncoder(endpoints).buffer,
      );
      expect(readFetchResponseNodeEndpoints(decoder)).toEqual([
        { nodeId: 4, host: 'broker-4', port: 9093, rack: 'az-b' },
      ]);
    });
  });

  describe('parseFetchResponse', () => {
    it('returns the body synchronously when every partition succeeded', () => {
      const data = {
        responses: [
          {
            topicName: 'orders',
            partitions: [
              { errorCode: 0, partition: 0 },
              { errorCode: 0, partition: 1 },
            ],
          },
          { topicName: 'payments', partitions: [{ errorCode: 0, partition: 0 }] },
        ],
      };
      const result = parseFetchResponse(data);
      expect(result).toBe(data);
      expect(result).not.toBeInstanceOf(Promise);
    });

    it('throws the session-level error before inspecting partitions', () => {
      let thrown: unknown;
      try {
        parseFetchResponse({
          errorCode: 70, // FETCH_SESSION_ID_NOT_FOUND
          responses: [{ topicName: 'orders', partitions: [{ errorCode: 1, partition: 0 }] }],
        });
      } catch (e) {
        thrown = e;
      }

      expect(thrown).toBeInstanceOf(KafkaProtocolError);
      expect((thrown as KafkaProtocolError).type).toBe('FETCH_SESSION_ID_NOT_FOUND');
    });

    it('throws KafkaOffsetOutOfRange with topic and partition extras', () => {
      let thrown: unknown;
      try {
        parseFetchResponse({
          responses: [{ topicName: 'orders', partitions: [{ errorCode: 1, partition: 3 }] }],
        });
      } catch (e) {
        thrown = e;
      }

      expect(thrown).toBeInstanceOf(KafkaOffsetOutOfRange);
      expect(thrown).toMatchObject({
        name: 'KafkaOffsetOutOfRange',
        topic: 'orders',
        partition: 3,
      });
    });

    it('throws the first failing partition error in wire order', () => {
      let thrown: unknown;
      try {
        parseFetchResponse({
          responses: [
            { topicName: 'orders', partitions: [{ errorCode: 0, partition: 0 }] },
            {
              topicName: 'payments',
              partitions: [
                { errorCode: 6, partition: 2 },
                { errorCode: 1, partition: 5 },
              ],
            },
          ],
        });
      } catch (e) {
        thrown = e;
      }

      expect(thrown).toBeInstanceOf(KafkaProtocolError);
      expect(thrown).toMatchObject({
        type: 'NOT_LEADER_OR_FOLLOWER',
        topic: 'payments',
        partition: 2,
      });
    });

    it('throws a protocol error with CurrentLeader extras for a stale-leader code', () => {
      const currentLeader = { leaderId: 2, leaderEpoch: 8 };
      const nodeEndpoints = [{ nodeId: 2, host: 'b2', port: 9092, rack: null }];
      let error: unknown;
      try {
        parseFetchResponse({
          responses: [{ topicName: 'orders', partitions: [{ errorCode: 6, partition: 0, currentLeader }] }],
          nodeEndpoints,
        });
      } catch (e) {
        error = e;
      }

      expect(error).toBeInstanceOf(KafkaProtocolError);
      expect((error as KafkaProtocolError).type).toBe('NOT_LEADER_OR_FOLLOWER');
      expect((error as KafkaProtocolError).currentLeader).toEqual(currentLeader);
      expect((error as KafkaProtocolError).nodeEndpoints).toEqual(nodeEndpoints);
    });
  });

  describe('decodeRecordSet', () => {
    it('returns an empty list for a zero, negative, or truncated size prefix', async () => {
      await expect(decodeRecordSet(new Decoder(new Encoder().writeInt32(0).buffer))).resolves.toEqual([]);
      await expect(decodeRecordSet(new Decoder(new Encoder().writeInt32(-1).buffer))).resolves.toEqual([]);
      await expect(decodeRecordSet(new Decoder(new Encoder().writeInt32(64).buffer))).resolves.toEqual([]);
    });

    it('returns an empty list when the payload is shorter than the magic-byte offset', async () => {
      const payload = Buffer.alloc(8);
      const decoder = new Decoder(new Encoder().writeInt32(payload.length).writeBuffer(payload).buffer);
      await expect(decodeRecordSet(decoder)).resolves.toEqual([]);
    });

    it('decodes a MessageSet payload (magic < 2)', async () => {
      const messageSet = encodeMessageSet({
        messageVersion: 0,
        entries: [{ key: 'k', value: 'v' }],
      });
      const decoder = new Decoder(new Encoder().writeInt32(messageSet.size()).writeEncoder(messageSet).buffer);
      const records = await decodeRecordSet(decoder);
      expect(records).toHaveLength(1);
      expect(records[0]?.key?.toString()).toBe('k');
      expect(records[0]?.value?.toString()).toBe('v');
    });

    it('decodes a RecordBatch with more records than a spread call can pass as arguments', async () => {
      const recordCount = 250_000; // `push(...records)` overflows the stack at this size on Node.js 26
      const batch = await encodeRecordBatch({
        recordCount,
        lastOffsetDelta: recordCount - 1,
        writeRecords: (encoder) => {
          for (let offsetDelta = 0; offsetDelta < recordCount; offsetDelta++) {
            encodeRecord({ offsetDelta }, encoder);
          }
        },
      });
      const decoder = new Decoder(new Encoder().writeInt32(batch.size()).writeEncoder(batch).buffer);

      const records = await decodeRecordSet(decoder);

      expect(records).toHaveLength(recordCount);
      expect(records.at(-1)?.offset).toBe(BigInt(recordCount - 1));
    });
  });

  describe('decodeCompactRecordSet', () => {
    it('keeps compressed batches in wire order and skips a trailing partial batch', async () => {
      const first = await encodeRecordBatch({
        compression: COMPRESSION_TYPES.GZIP,
        firstOffset: 10n,
        records: [encodeRecord({ value: Buffer.alloc(256 * 1024, 1) })],
      });
      const second = await encodeRecordBatch({
        compression: COMPRESSION_TYPES.ZSTD,
        firstOffset: 11n,
        records: [encodeRecord({ value: Buffer.from([2]) })],
      });
      const partial = first.buffer.subarray(0, first.size() - 1);
      const decoder = new Decoder(
        new Encoder()
          .writeUVarInt(first.size() + second.size() + partial.length + 1)
          .writeEncoder(first)
          .writeEncoder(second)
          .writeBuffer(partial).buffer,
      );
      const records = await decodeCompactRecordSet(decoder);
      expect(records.map(({ offset, value }) => [offset, value?.[0]])).toEqual([
        [10n, 1],
        [11n, 2],
      ]);
    });

    it('prioritizes the first decompression failure over a read-ahead CRC failure', async () => {
      const first = await encodeRecordBatch({ compression: COMPRESSION_TYPES.GZIP, records: [encodeRecord({})] });
      first.buffer[RECORD_BATCH_OVERHEAD_BYTES] = 0; // Invalidate the GZIP header, then repair the batch CRC.
      first.writeUInt32At(17, crc32c(first.buffer.subarray(21)));
      const second = await encodeRecordBatch({ compression: COMPRESSION_TYPES.GZIP, records: [encodeRecord({})] });
      second.writeUInt32At(17, 2);
      const decoder = new Decoder(
        new Encoder()
          .writeUVarInt(first.size() + second.size() + 1)
          .writeEncoder(first)
          .writeEncoder(second).buffer,
      );
      const result = decodeCompactRecordSet(decoder);
      await expect(result).rejects.toThrow();
      await expect(result).rejects.not.toBeInstanceOf(KafkaCorruptRecordError);
    });

    it('accepts a custom codec that returns a promise from another realm', async () => {
      const batch = await encodeRecordBatch({
        compression: COMPRESSION_TYPES.GZIP,
        records: [encodeRecord({ value: 'cross-realm' })],
      });
      const CrossRealmPromise = runInNewContext('Promise') as PromiseConstructor;
      const original = CompressionCodecs[COMPRESSION_TYPES.GZIP] as CompressionCodecFactory;
      CompressionCodecs[COMPRESSION_TYPES.GZIP] = () => ({
        ...gzipCodec,
        decompress: (buffer) => CrossRealmPromise.resolve(gzipCodec.decompress(buffer)),
      });
      try {
        const decoder = new Decoder(new Encoder().writeUVarInt(batch.size() + 1).writeEncoder(batch).buffer);
        const records = await decodeCompactRecordSet(decoder);
        expect(records[0]?.value?.toString()).toBe('cross-realm');
      } finally {
        CompressionCodecs[COMPRESSION_TYPES.GZIP] = original;
      }
    });
    it('returns an empty list for a null compact records field', async () => {
      const decoder = new Decoder(new Encoder().writeUVarInt(0).buffer);
      await expect(decodeCompactRecordSet(decoder)).resolves.toEqual([]);
    });

    it('decodes a compact MessageSet payload', async () => {
      const messageSet = encodeMessageSet({
        messageVersion: 0,
        entries: [{ key: 'k', value: 'v' }],
      });
      const decoder = new Decoder(new Encoder().writeUVarInt(messageSet.size() + 1).writeEncoder(messageSet).buffer);
      const records = await decodeCompactRecordSet(decoder);
      expect(records[0]?.value?.toString()).toBe('v');
    });
  });
});
