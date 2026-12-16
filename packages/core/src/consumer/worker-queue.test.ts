import { describe, expect, it, vi } from 'vitest';
import { TIMESTAMP_TYPES } from '../protocol/enums/timestamp-types';
import { Batch } from './batch';
import { seq } from '../utils/seq';
import { sleep } from '../utils/wait';
import type { KafkaMessage } from './types';
import { createWorker } from './worker';
import { createWorkerQueue, estimatePrefetchBytes } from './worker-queue';

const defaultBatchContext = {
  firstOffset: 0n,
  firstTimestamp: 0n,
  partitionLeaderEpoch: 0,
  inTransaction: false,
  isControlBatch: false,
  lastOffsetDelta: 0,
  producerId: -1n,
  producerEpoch: 0,
  firstSequence: 0,
  maxTimestamp: 0n,
  timestampType: TIMESTAMP_TYPES.CREATE_TIME,
  magicByte: 2,
};

function kafkaMessage(offset: bigint, valueSize = 0): KafkaMessage {
  return {
    magicByte: 2,
    attributes: 0,
    timestamp: 0n,
    offset,
    key: null,
    value: valueSize > 0 ? Buffer.alloc(valueSize) : Buffer.from('x'),
    headers: {},
    isControlRecord: false,
    batchContext: defaultBatchContext,
    byteSize: valueSize > 0 ? valueSize : 1,
  };
}

const createBatch = (partition: number, messages: KafkaMessage[] = []): Batch =>
  new Batch('test-topic', 0n, {
    partition,
    highWatermark: 100n,
    messages,
  });

describe('consumer/worker-queue prefetch', () => {
  it('resolves push before the handler finishes', async () => {
    let release: () => void = () => {};
    const gate = new Promise<void>((resolve) => {
      release = resolve;
    });
    const handler = vi.fn(async (_batch: Batch) => gate);
    const workers = seq(1, (workerId) => createWorker({ handler, workerId }));
    const workerQueue = createWorkerQueue<Batch>({ workers, maxBatchesPerNode: 8 });

    await workerQueue.push(createBatch(0, [kafkaMessage(0n)]));
    expect(handler).toHaveBeenCalledTimes(1);
    expect(workerQueue.buffered().batches).toBeGreaterThan(0);

    release();
    await workerQueue.idle();
    expect(workerQueue.buffered().batches).toBe(0);
  });

  it('pauses enqueue when the per-node batch cap is full', async () => {
    let release: () => void = () => {};
    const gate = new Promise<void>((resolve) => {
      release = resolve;
    });
    const handler = vi.fn(async (_batch: Batch) => gate);
    const workers = seq(1, (workerId) => createWorker({ handler, workerId }));
    const workerQueue = createWorkerQueue<Batch>({ workers, maxBatchesPerNode: 2, maxBytesPerNode: 1_000_000 });

    const first = workerQueue.pushForNode('1', [createBatch(0), createBatch(1)]);
    await first;
    expect(workerQueue.buffered().batches).toBe(2);

    let secondResolved = false;
    const second = workerQueue.pushForNode('1', [createBatch(2)]).then(() => {
      secondResolved = true;
    });
    await sleep(20);
    expect(secondResolved).toBe(false);

    release();
    await second;
    await workerQueue.idle();
    expect(handler).toHaveBeenCalledTimes(3);
  });

  it('discards queued prefetch on seek/stale without running the handler', async () => {
    const stale = new Set<number>([1]);
    const handler = vi.fn(async (_batch: Batch) => {
      await sleep(30);
    });
    const workers = seq(1, (workerId) => createWorker({ handler, workerId }));
    const workerQueue = createWorkerQueue<Batch>({
      workers,
      maxBatchesPerNode: 8,
      isStale: (batch) => stale.has(batch.partition),
    });

    await workerQueue.push(createBatch(0), createBatch(1), createBatch(2));
    const dropped = workerQueue.discardQueued((batch) => batch.partition === 1);
    expect(dropped).toBeGreaterThanOrEqual(0);
    await workerQueue.idle();

    const partitions = handler.mock.calls.map(([batch]) => batch.partition);
    expect(partitions).not.toContain(1);
    expect(partitions).toEqual(expect.arrayContaining([0, 2]));
  });

  it('drops stale batches at dequeue when seek lands after enqueue', async () => {
    let release: () => void = () => {};
    const gate = new Promise<void>((resolve) => {
      release = resolve;
    });
    const stale = new Set<number>();
    const handler = vi.fn(async (batch: Batch) => {
      if (batch.partition === 0) await gate;
    });
    const workers = seq(1, (workerId) => createWorker({ handler, workerId }));
    const workerQueue = createWorkerQueue<Batch>({
      workers,
      maxBatchesPerNode: 8,
      isStale: (batch) => stale.has(batch.partition),
    });

    await workerQueue.push(createBatch(0), createBatch(1));
    stale.add(1);
    release();
    await workerQueue.idle();

    const partitions = handler.mock.calls.map(([batch]) => batch.partition);
    expect(partitions).toEqual([0]);
  });

  it('preserves FIFO order past compaction and discards remaining queued batches cleanly', async () => {
    const releases = new Map<number, () => void>();
    const started = new Map<number, () => void>();
    const seen: number[] = [];
    const waitStarted = (partition: number): Promise<void> =>
      releases.has(partition)
        ? Promise.resolve()
        : new Promise<void>((resolve) => {
            started.set(partition, resolve);
          });

    const handler = vi.fn(async (batch: Batch) => {
      seen.push(batch.partition);
      await new Promise<void>((resolve) => {
        releases.set(batch.partition, resolve);
        started.get(batch.partition)?.();
      });
    });
    const workers = seq(1, (workerId) => createWorker({ handler, workerId }));
    const workerQueue = createWorkerQueue<Batch>({
      workers,
      maxBatchesPerNode: 200,
      maxBytesPerNode: 10_000_000,
    });

    const batches = Array.from({ length: 120 }, (_, i) => createBatch(i));
    await workerQueue.push(...batches);

    // Drain the first 80 batches one by one (crossing the compaction threshold).
    for (let i = 0; i < 80; i++) {
      await waitStarted(i);
      releases.get(i)!();
    }
    await waitStarted(80);

    // Batch 80 is now in flight; 81..119 remain queued. Discard even partitions >= 81.
    const dropped = workerQueue.discardQueued((batch) => batch.partition % 2 === 0);
    expect(dropped).toBe(19);

    // Release batch 80 and all remaining odd batches.
    releases.get(80)!();
    for (let i = 81; i < 120; i += 2) {
      await waitStarted(i);
      releases.get(i)!();
    }
    await workerQueue.idle();

    expect(workerQueue.buffered().batches).toBe(0);
    expect(seen.slice(0, 81)).toEqual(Array.from({ length: 81 }, (_, i) => i));
    expect(seen.slice(81)).toEqual(Array.from({ length: 20 }, (_, i) => 81 + i * 2));
  });

  it('settles every remaining discarded item and releases usage even if an onSettled callback throws', async () => {
    let releaseFirst: () => void = () => {};
    const firstGate = new Promise<void>((resolve) => {
      releaseFirst = resolve;
    });
    const handler = vi.fn(async (batch: Batch) => {
      if (batch.partition === 0) await firstGate;
    });
    const workers = seq(1, (workerId) => createWorker({ handler, workerId }));
    const workerQueue = createWorkerQueue<Batch>({
      workers,
      maxBatchesPerNode: 8,
      maxBytesPerNode: 1_000_000,
    });

    const settled: number[] = [];
    await workerQueue.pushForNode('1', [createBatch(0), createBatch(1), createBatch(2), createBatch(3)], {
      onSettled: (batch) => {
        settled.push(batch.partition);
        if (batch.partition === 1) throw new Error('onSettled boom');
      },
    });

    let idleResolved = false;
    const idlePromise = workerQueue.idle().then(() => {
      idleResolved = true;
    });

    expect(() => workerQueue.discardQueued()).toThrow('onSettled boom');
    // Batches 1, 2, 3 all ran onSettled and released usage even though batch 1 threw.
    expect(settled).toEqual([1, 2, 3]);
    expect(workerQueue.buffered().batches).toBe(1);
    expect(idleResolved).toBe(false);

    releaseFirst();
    await idlePromise;
    expect(workerQueue.buffered().batches).toBe(0);
    expect(idleResolved).toBe(true);
  });

  it('estimates prefetch bytes from each message byteSize plus its length prefix', () => {
    expect(estimatePrefetchBytes({ messages: [] })).toBe(1);
    expect(estimatePrefetchBytes({ messages: [{ byteSize: 10 }, { byteSize: 5 }] })).toBe(17);
    expect(estimatePrefetchBytes({ messages: [{ byteSize: 64 }] })).toBe(66);
  });

  it('adds one record batch header per distinct batchContext', () => {
    const first = { ...defaultBatchContext };
    const second = { ...defaultBatchContext };
    const messages = [
      { byteSize: 123, batchContext: first },
      { byteSize: 123, batchContext: first },
      { byteSize: 123, batchContext: second },
    ];

    expect(estimatePrefetchBytes({ messages })).toBe(3 * (123 + 2) + 2 * 61);
  });

  it('sizes a batch from its raw messages once and reuses the result', () => {
    const batch = new Batch('test-topic', 1n, {
      partition: 0,
      highWatermark: 100n,
      messages: [kafkaMessage(0n, 10), kafkaMessage(1n, 10)],
    });
    const expected = 2 * (10 + 1) + 61;

    expect(estimatePrefetchBytes(batch)).toBe(expected);
    batch.rawMessages.forEach((message) => {
      (message as { byteSize: number }).byteSize = 1_000;
    });
    expect(estimatePrefetchBytes(batch)).toBe(expected);
  });
});
