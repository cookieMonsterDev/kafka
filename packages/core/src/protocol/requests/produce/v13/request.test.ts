import { describe, expect, it } from 'vitest';
import { COMPRESSION_TYPES } from '../../../compression/index';
import { Decoder } from '../../../decoder';
import { produceRequestV12 } from '../v12/request';
import { produceRequestV13 } from './request';
import type { ProduceMessage, ProduceRequestOptions } from '../shared';
import v13RequestFixture from '../fixtures/v13-request.json' with { type: 'json' };

const topicId = Buffer.from('0123456789abcdef');

const args: ProduceRequestOptions = {
  acks: -1,
  timeout: 30000,
  transactionalId: null,
  producerId: -1n,
  producerEpoch: 0,
  compression: COMPRESSION_TYPES.None,
  topicData: [
    {
      topic: 'test-topic',
      topicId,
      partitions: [
        {
          partition: 0,
          firstSequence: 0,
          messages: [{ key: 'k', value: 'v', timestamp: 1509928155660 }],
        },
      ],
    },
  ],
};

const fixtureMessages: ProduceMessage[] = [
  { key: 'key-1', value: 'value-1', timestamp: 1509928155660, headers: { a: 'b', c: ['d', 'e'] } },
  { key: null, value: Buffer.from([0, 1, 2, 255]), timestamp: 1509928155000, headers: { empty: null } },
  { key: 'key-3', value: 'é'.repeat(70), timestamp: 1509928155999 },
];

/** Several topics and partitions, headers and multi-byte text; the fixture was captured before #314. */
const fixtureArgs: ProduceRequestOptions = {
  acks: -1,
  timeout: 30000,
  transactionalId: null,
  producerId: 42n,
  producerEpoch: 3,
  topicData: [
    {
      topic: 'orders',
      topicId: Buffer.alloc(16, 1),
      partitions: [
        { partition: 2, firstSequence: 5, messages: fixtureMessages },
        { partition: 0, firstSequence: 0, messages: fixtureMessages.slice(0, 1) },
      ],
    },
    {
      topic: 'payments',
      topicId: Buffer.alloc(16, 2),
      partitions: [{ partition: 1, firstSequence: 9, messages: fixtureMessages.slice(1) }],
    },
  ],
};

describe('protocol/requests/produce/v13/request', () => {
  it('sets expectResponse to false when acks=0', () => {
    expect(produceRequestV13({ ...args, acks: 0 }).expectResponse?.()).toBe(false);
  });

  it('encodes a topic UUID instead of a compact topic name', async () => {
    const v12 = await produceRequestV12(args).encode();
    const v13 = await produceRequestV13(args).encode();

    expect(produceRequestV13(args).apiVersion).toBe(13);
    expect(v13.buffer).not.toEqual(v12.buffer);

    const decoder = new Decoder(v13.buffer);
    expect(decoder.readUVarIntString()).toBeNull();
    expect(decoder.readInt16()).toBe(-1);
    expect(decoder.readInt32()).toBe(30000);
    expect(decoder.readUVarInt() - 1).toBe(1);
    expect(decoder.readBytes(16)).toEqual(topicId);
    expect(decoder.readUVarInt() - 1).toBe(1);
    expect(decoder.readInt32()).toBe(0);
    expect(decoder.readUVarIntBytes()).not.toBeNull();
    expect(decoder.readUVarInt()).toBe(0);
    expect(decoder.readUVarInt()).toBe(0);
    expect(decoder.readUVarInt()).toBe(0);
  });

  it('throws for a request that has no usable topicId', () => {
    const request = produceRequestV13({
      ...args,
      topicData: [{ topic: 'test-topic', partitions: [{ partition: 0, firstSequence: 0, messages: [] }] }],
    });
    expect(() => request.encode()).toThrow(/requires a 16-byte topicId/);
  });

  it('encodes a request matching a captured fixture', async () => {
    const encoder = await produceRequestV13(fixtureArgs).encode();
    expect(encoder.buffer).toEqual(Buffer.from(v13RequestFixture.data));
  });
});
