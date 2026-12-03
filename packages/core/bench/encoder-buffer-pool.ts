import { bufferPoolStats, clearBufferPool } from '../src/protocol/buffer-pool';
import { Encoder } from '../src/protocol/encoder';
import { createRequest } from '../src/protocol/request';
import { measure, printStats, type BenchStats } from './measure';

const REQUEST_COUNT = Number(process.env.BENCH_REQUESTS ?? 50_000);
const PRODUCE_REQUEST_COUNT = Number(process.env.BENCH_PRODUCE_REQUESTS ?? 2_000);

/** About the record bytes of a full 256-record Produce request. */
const PRODUCE_RECORD_BYTES = 272_000;
/** Room for the Produce body fields around the records, as `writeBody` in `produce/shared.ts` reserves. */
const PRODUCE_FRAMING_BYTES = 32;
const produceRecords = Buffer.alloc(PRODUCE_RECORD_BYTES);

/** A ~40-byte body, representative of a small RPC (Heartbeat, OffsetCommit, ...). */
function smallRequest() {
  return {
    apiKey: 0,
    apiVersion: 9,
    encode: async () =>
      new Encoder().writeString('bench-group').writeInt32(1).writeString('bench-member-0000000000000000000'),
  };
}

/** Sized and framed like Produce: one encoder holds the header and the record bytes. */
function produceSizedRequest() {
  return {
    apiKey: 0,
    apiVersion: 9,
    encode: () => new Encoder(PRODUCE_RECORD_BYTES).writeBuffer(produceRecords),
    encodeWithHeader: (header: Encoder) =>
      new Encoder(header.size() + PRODUCE_FRAMING_BYTES + PRODUCE_RECORD_BYTES)
        .writeEncoder(header, { release: true })
        .writeBuffer(produceRecords),
  };
}

/**
 * `createRequest` allocates a throwaway request-body encoder per RPC (via `encode()`); once its
 * bytes are copied into the header-wrapping encoder it's released back to the pool. The
 * connection layer releases the header-wrapping encoder only after `socket.write()` completes,
 * and this scenario never writes to a socket, so steady state should land near a 50% miss rate:
 * every body encoder is a pool hit, every header encoder is a fresh allocation.
 */
async function frameSmallRequests(): Promise<void> {
  for (let i = 0; i < REQUEST_COUNT; i++) {
    await createRequest({ correlationId: i, clientId: 'bench-client', request: smallRequest() });
  }
}

/**
 * Each frame rounds up to a 512 KiB buffer and is released as the connection does once
 * `socket.write()` completes, so steady state should land near a 0% miss rate.
 */
async function frameProduceSizedRequests(): Promise<void> {
  for (let i = 0; i < PRODUCE_REQUEST_COUNT; i++) {
    const frame = await createRequest({ correlationId: i, clientId: 'bench-client', request: produceSizedRequest() });
    frame.release();
  }
}

async function benchScenario(name: string, requestCount: number, run: () => Promise<void>): Promise<BenchStats> {
  clearBufferPool();

  const stats = await measure({
    name: `${name} (buffer pool)`,
    warmup: 1,
    iterations: 1,
    messagesPerIter: requestCount,
    bytesPerIter: 0,
    run,
  });
  printStats(stats);

  clearBufferPool(); // drop the warmup pass's stats, keep only the measured iteration's
  await run();

  const { acquireCount, allocCount, releaseCount } = bufferPoolStats();
  const missRate = ((allocCount / acquireCount) * 100).toFixed(2);
  console.log(
    `  buffer pool (steady state, ${requestCount} requests): ${acquireCount} acquires, ` +
      `${allocCount} allocUnsafe misses (${missRate}%), ${releaseCount} releases`,
  );

  return stats;
}

export async function benchEncoderBufferPool(): Promise<BenchStats[]> {
  return [
    await benchScenario(`createRequest × ${REQUEST_COUNT}`, REQUEST_COUNT, frameSmallRequests),
    await benchScenario(
      `createRequest × ${PRODUCE_REQUEST_COUNT}, ${PRODUCE_RECORD_BYTES}-byte Produce frames`,
      PRODUCE_REQUEST_COUNT,
      frameProduceSizedRequests,
    ),
  ];
}
