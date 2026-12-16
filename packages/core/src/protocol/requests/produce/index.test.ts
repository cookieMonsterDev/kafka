import { describe, expect, it } from 'vitest';
import { KafkaProtocolError } from '../../../errors';
import { Encoder } from '../../encoder';
import { Produce } from './index';

const topicId = Buffer.alloc(16, 9);

function singlePartitionProduceResponse(version: number, errorCode = 0): Buffer {
  const encoder = new Encoder();
  if (version >= 9) {
    encoder.writeUVarInt(2); // 1 topic
    if (version >= 13) {
      encoder.writeBuffer(topicId);
    } else {
      encoder.writeUVarIntString('orders');
    }
    encoder.writeUVarInt(2); // 1 partition
    encoder.writeInt32(0); // partition
    encoder.writeInt16(errorCode);
    encoder.writeInt64(42n); // base_offset
    encoder.writeInt64(-1n); // log_append_time
    encoder.writeInt64(0n); // log_start_offset
    encoder.writeUVarInt(1); // empty record_errors
    encoder.writeUVarIntString(null); // error_message
    encoder.writeUVarInt(0); // partition TAG_BUFFER
    encoder.writeUVarInt(0); // topic TAG_BUFFER
    encoder.writeInt32(15); // throttle_time_ms
    encoder.writeUVarInt(0); // response TAG_BUFFER
    return encoder.buffer;
  }

  encoder.writeInt32(1); // 1 topic
  encoder.writeString('orders');
  encoder.writeInt32(1); // 1 partition
  encoder.writeInt32(0); // partition
  encoder.writeInt16(errorCode);
  encoder.writeInt64(42n); // base_offset
  if (version >= 2) encoder.writeInt64(-1n); // log_append_time
  if (version >= 5) encoder.writeInt64(0n); // log_start_offset
  if (version >= 8) {
    encoder.writeInt32(0); // empty record_errors
    encoder.writeString(null); // error_message
  }
  if (version >= 1) encoder.writeInt32(15); // throttle_time_ms
  return encoder.buffer;
}

describe('protocol/requests/produce', () => {
  it('implements versions 0 through 13 (MessageSet v0-v2, RecordBatch v3-v13)', () => {
    expect(Produce.versions).toEqual([0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13]);
  });

  it.each(Produce.versions)('decodes and parses Produce v%d responses synchronously', (version) => {
    const { response } = Produce.protocol({ version })({
      acks: 1,
      timeout: 1000,
      topicData: [{ topic: 'orders', topicId, partitions: [] }],
    });

    const decoded = response.decode(singlePartitionProduceResponse(version));
    expect(decoded).not.toBeInstanceOf(Promise);
    expect(decoded).toMatchObject({
      topics: [{ topicName: 'orders', partitions: [expect.objectContaining({ partition: 0, baseOffset: 42n })] }],
    });

    const parsed = response.parse(decoded);
    expect(parsed).not.toBeInstanceOf(Promise);
    expect(parsed).toBe(decoded);

    const errored = response.decode(singlePartitionProduceResponse(version, 6));
    expect(errored).not.toBeInstanceOf(Promise);
    expect(() => response.parse(errored)).toThrow(KafkaProtocolError);
  });
});
