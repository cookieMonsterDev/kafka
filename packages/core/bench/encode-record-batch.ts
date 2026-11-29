import { encodeRecord } from '../src/protocol/records/record';
import { encodeRecordBatch } from '../src/protocol/records/batch';
import { createProduceRequest } from '../src/protocol/requests/produce/shared';
import { createRequest } from '../src/protocol/request';
import { measure, printStats, type BenchStats } from './measure';

const RECORD_COUNT = Number(process.env.BENCH_RECORDS ?? 10_000);
const ITERATIONS = Number(process.env.BENCH_ITERS ?? 20);
const VALUE = Buffer.from('0123456789abcdef0123456789abcdef');

export async function benchEncodeRecordBatch(): Promise<BenchStats> {
  let lastBytes = 0;

  const stats = await measure({
    name: `encode ${RECORD_COUNT} records → RecordBatch (no network)`,
    iterations: ITERATIONS,
    messagesPerIter: RECORD_COUNT,
    bytesPerIter: 0,
    run: async () => {
      const records = new Array(RECORD_COUNT);
      for (let i = 0; i < RECORD_COUNT; i++) {
        records[i] = encodeRecord({
          offsetDelta: i,
          key: `k-${i}`,
          value: VALUE,
        });
      }
      const batch = await encodeRecordBatch({
        lastOffsetDelta: RECORD_COUNT - 1,
        records,
      });
      lastBytes = batch.size();
    },
  });

  stats.bytes = lastBytes * ITERATIONS;
  stats.mbPerSec = stats.elapsedMs > 0 ? stats.bytes / (stats.elapsedMs / 1000) / (1024 * 1024) : 0;
  printStats(stats);

  const value = Buffer.alloc(1024, 42);
  const headers = { source: Buffer.alloc(16, 1), trace: Buffer.alloc(16, 2) };
  const messages = Array.from({ length: 100 }, (_, index) => ({
    key: Buffer.alloc(16, index),
    value,
    headers,
    timestamp: 1_700_000_000_000 + index,
  }));
  const request = createProduceRequest(13, {
    acks: -1,
    timeout: 30_000,
    topicData: [{ topic: 'bench', topicId: Buffer.alloc(16, 1), partitions: [{ partition: 0, messages }] }],
  });
  for (const [name, encode] of [
    ['encode Produce v13 body', () => request.encode()],
    ['encode Produce v13 frame', () => createRequest({ correlationId: 1, clientId: 'bench', request })],
  ] as const) {
    printStats(
      await measure({
        name: `${name}, 100 messages with 1 KiB values and headers`,
        iterations: ITERATIONS * 50,
        messagesPerIter: messages.length,
        bytesPerIter: messages.length * value.length,
        run: () => {
          const encoded = encode();
          if (encoded instanceof Promise) throw new Error('expected synchronous Produce encode');
          encoded.release();
        },
      }),
    );
  }
  return stats;
}
