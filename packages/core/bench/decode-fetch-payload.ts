import { Decoder } from '../src/protocol/decoder';
import { Encoder } from '../src/protocol/encoder';
import { encodeRecord } from '../src/protocol/records/record';
import { decodeRecordBatch, encodeRecordBatch } from '../src/protocol/records/batch';
import { fetchResponseV4 } from '../src/protocol/requests/fetch/v4/response';
import { fetchResponseV13 } from '../src/protocol/requests/fetch/v13/response';
import { COMPRESSION_TYPES, type CompressionType } from '../src/protocol/compression/index';
import { measure, printStats, type BenchStats } from './measure';

const RECORD_COUNT = Number(process.env.BENCH_RECORDS ?? 10_000);
const ITERATIONS = Number(process.env.BENCH_ITERS ?? 20);
const VALUE = Buffer.from('0123456789abcdef0123456789abcdef');

async function buildFetchV13Payload(compression: CompressionType): Promise<{ payload: Buffer; count: number }> {
  const topicId = Buffer.alloc(16, 1);
  const batchCount = 4;
  const recordsPerBatch = 252;
  const records = Array.from({ length: recordsPerBatch }, (_, offsetDelta) => {
    const fragment = JSON.stringify({ id: offsetDelta, actor: `user-${offsetDelta * 7919}`, action: 'read' });
    return encodeRecord({ offsetDelta, key: Buffer.alloc(16, offsetDelta), value: Buffer.alloc(1024, fragment) });
  });
  const batches = await Promise.all(
    Array.from({ length: batchCount }, (_, index) =>
      encodeRecordBatch({
        compression,
        firstOffset: BigInt(index * recordsPerBatch),
        lastOffsetDelta: recordsPerBatch - 1,
        records,
      }),
    ),
  );
  const [first] = batches;
  if (!first) throw new Error('expected at least one batch');
  const tail = first.buffer.subarray(0, first.size() - 1);
  const encoder = new Encoder()
    .writeInt32(0)
    .writeInt16(0)
    .writeInt32(0)
    .writeUVarInt(2)
    .writeBuffer(topicId)
    .writeUVarInt(2)
    .writeInt32(0)
    .writeInt16(0)
    .writeInt64(BigInt(batchCount * recordsPerBatch))
    .writeInt64(0n)
    .writeInt64(0n)
    .writeUVarInt(1)
    .writeInt32(-1)
    .writeUVarInt(batches.reduce((total, batch) => total + batch.size(), tail.length + 1));
  for (const batch of batches) encoder.writeEncoder(batch);
  encoder.writeBuffer(tail).writeUVarInt(0).writeUVarInt(0).writeUVarInt(0);
  return { payload: encoder.buffer, count: batchCount * recordsPerBatch };
}

async function buildFetchV4Payload(): Promise<{ payload: Buffer; batch: Buffer }> {
  const records = new Array(RECORD_COUNT);
  for (let i = 0; i < RECORD_COUNT; i++) {
    records[i] = encodeRecord({ offsetDelta: i, key: `k-${i}`, value: VALUE });
  }
  const batch = await encodeRecordBatch({ lastOffsetDelta: RECORD_COUNT - 1, records });

  const partition = new Encoder()
    .writeInt32(0)
    .writeInt16(0)
    .writeInt64(BigInt(RECORD_COUNT))
    .writeInt64(0n)
    .writeArray([])
    .writeInt32(batch.size())
    .writeEncoder(batch);

  const topic = new Encoder().writeString('bench-topic').writeArray([partition], 'object');
  const payload = new Encoder().writeInt32(0).writeArray([topic], 'object').buffer;

  return { payload, batch: batch.buffer };
}

export async function benchDecodeFetchPayload(): Promise<BenchStats> {
  const { payload, batch } = await buildFetchV4Payload();

  const decodeBatch = await measure({
    name: `decode RecordBatch of ${RECORD_COUNT} records`,
    iterations: ITERATIONS,
    messagesPerIter: RECORD_COUNT,
    bytesPerIter: batch.length,
    run: async () => {
      const decoded = await decodeRecordBatch(new Decoder(batch));
      if (decoded.records.length !== RECORD_COUNT) {
        throw new Error(`expected ${RECORD_COUNT} records, got ${decoded.records.length}`);
      }
    },
  });
  printStats(decodeBatch);

  const decodeFetch = await measure({
    name: `decode Fetch v4 payload of ${RECORD_COUNT} records`,
    iterations: ITERATIONS,
    messagesPerIter: RECORD_COUNT,
    bytesPerIter: payload.length,
    run: async () => {
      const decoded = await fetchResponseV4().decode(payload);
      const count = decoded.responses[0]?.partitions[0]?.messages.length ?? 0;
      if (count !== RECORD_COUNT) {
        throw new Error(`expected ${RECORD_COUNT} fetch records, got ${count}`);
      }
    },
  });
  printStats(decodeFetch);

  for (const [label, compression] of [
    ['uncompressed', COMPRESSION_TYPES.None],
    ['gzip', COMPRESSION_TYPES.GZIP],
  ] as const) {
    const modern = await buildFetchV13Payload(compression);
    const response = fetchResponseV13();
    printStats(
      await measure({
        name: `decode Fetch v13, 4 × 256 KiB ${label} batches with a truncated tail`,
        iterations: ITERATIONS * 5,
        messagesPerIter: modern.count,
        bytesPerIter: modern.payload.length,
        run: async () => {
          const decoded = await response.decode(modern.payload);
          const count = decoded.responses[0]?.partitions[0]?.messages.length;
          if (count !== modern.count) throw new Error(`expected ${modern.count} records, got ${count}`);
        },
      }),
    );
  }

  return decodeFetch;
}
