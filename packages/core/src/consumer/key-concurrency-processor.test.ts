import { describe, expect, it, vi } from 'vitest';
import { KafkaProtocolError } from '../errors';
import { createLogger, LOG_LEVELS } from '../loggers/index';
import { createErrorFromCode, ERROR_CODES } from '../protocol/error-codes';
import { TIMESTAMP_TYPES } from '../protocol/enums/timestamp-types';
import { Batch } from './batch';
import { processBatchWithKeyConcurrency, type KeyConcurrencyProcessorOptions } from './key-concurrency-processor';
import { PartitionPipeline, type PartitionState } from './partition-pipeline';
import type { KafkaMessage, OnConsumeEvent } from './types';

const silentLogger = createLogger({ level: LOG_LEVELS.NOTHING, logCreator: () => () => {} });
const topicName = 'topic-test';
const partition = 0;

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

function messageWithKey(offset: bigint, key: Buffer | string | null): KafkaMessage {
  return {
    magicByte: 2,
    attributes: 0,
    timestamp: 0n,
    offset,
    key: typeof key === 'string' ? Buffer.from(key) : key,
    value: Buffer.from(`v-${offset}`),
    headers: {},
    isControlRecord: false,
    batchContext: defaultBatchContext,
    byteSize: 0,
  };
}

interface Deferred<T = void> {
  promise: Promise<T>;
  resolve: (value: T) => void;
  reject: (reason?: unknown) => void;
}

function deferred<T = void>(): Deferred<T> {
  let resolve!: (value: T) => void;
  let reject!: (reason?: unknown) => void;
  const promise = new Promise<T>((res, rej) => {
    resolve = res;
    reject = rej;
  });
  return { promise, resolve, reject };
}

function flushMicrotasks(): Promise<void> {
  return new Promise((resolve) => setImmediate(resolve));
}

function assignedState(): { pipeline: PartitionPipeline; state: PartitionState } {
  const pipeline = new PartitionPipeline({ readPosition: () => 0n });
  pipeline.assign([{ topic: topicName, partitions: [partition] }]);
  const state = pipeline.state(topicName, partition);
  if (!state) throw new Error('expected assigned partition state');
  return { pipeline, state };
}

function baseOptions(
  batch: Batch,
  overrides: Partial<KeyConcurrencyProcessorOptions> = {},
): KeyConcurrencyProcessorOptions {
  return {
    batch,
    keyConcurrency: 4,
    maxRecords: 500,
    windowSize: 500,
    eachMessage: async () => undefined,
    logger: silentLogger,
    isRunning: () => true,
    resolveOffset: vi.fn(),
    pause: () => () => undefined,
    heartbeat: vi.fn(async () => undefined),
    heartbeatIfDue: vi.fn(() => undefined),
    isHeartbeatDue: () => false,
    commitBetweenSlices: vi.fn(() => undefined),
    autoCommitOnError: vi.fn(async () => undefined),
    ...overrides,
  };
}

describe('consumer/key-concurrency-processor', () => {
  it('runs distinct keys concurrently up to keyConcurrency while never exceeding the limit', async () => {
    const gates = new Map<bigint, Deferred>();
    const started: bigint[] = [];
    let currentInFlight = 0;
    let peakInFlight = 0;

    const batch = new Batch(topicName, 0n, {
      partition,
      highWatermark: 5n,
      messages: [messageWithKey(0n, 'a'), messageWithKey(1n, 'b'), messageWithKey(2n, 'c'), messageWithKey(3n, 'd')],
    });

    const resolved: bigint[] = [];
    const run = processBatchWithKeyConcurrency(
      baseOptions(batch, {
        keyConcurrency: 2,
        resolveOffset: (offset) => resolved.push(offset),
        eachMessage: async ({ message }) => {
          started.push(message.offset);
          currentInFlight += 1;
          peakInFlight = Math.max(peakInFlight, currentInFlight);
          const gate = deferred();
          gates.set(message.offset, gate);
          await gate.promise;
          currentInFlight -= 1;
        },
      }),
    );

    expect(started).toEqual([0n, 1n]);
    expect(peakInFlight).toBe(2);

    // Completing offset 1 first must NOT advance the offset watermark past 0.
    gates.get(1n)!.resolve();
    await flushMicrotasks();
    expect(resolved).toEqual([]);
    expect(started).toEqual([0n, 1n, 2n]);

    // Completing offset 0 advances the contiguous watermark across 0 and 1.
    gates.get(0n)!.resolve();
    await flushMicrotasks();
    expect(resolved).toEqual([1n]);
    expect(started).toEqual([0n, 1n, 2n, 3n]);

    gates.get(3n)!.resolve();
    await flushMicrotasks();
    expect(resolved).toEqual([1n]);

    gates.get(2n)!.resolve();
    await run;

    expect(resolved).toEqual([1n, 3n]);
    expect(peakInFlight).toBe(2);
  });

  it('orders messages with the same key while looking ahead to run other keys concurrently', async () => {
    const gates = new Map<bigint, Deferred>();
    const perKeyActive = new Map<string, number>();
    const perKeyOrder: Record<string, bigint[]> = {};
    const started: bigint[] = [];

    const batch = new Batch(topicName, 0n, {
      partition,
      highWatermark: 6n,
      messages: [
        messageWithKey(0n, 'a'),
        messageWithKey(1n, 'a'),
        messageWithKey(2n, 'a'),
        messageWithKey(3n, 'b'),
        messageWithKey(4n, 'b'),
      ],
    });

    const run = processBatchWithKeyConcurrency(
      baseOptions(batch, {
        keyConcurrency: 2,
        eachMessage: async ({ message }) => {
          const key = message.key!.toString('utf8');
          started.push(message.offset);
          const active = (perKeyActive.get(key) ?? 0) + 1;
          expect(active).toBe(1);
          perKeyActive.set(key, active);
          (perKeyOrder[key] ??= []).push(message.offset);
          const gate = deferred();
          gates.set(message.offset, gate);
          await gate.promise;
          perKeyActive.set(key, active - 1);
        },
      }),
    );

    // Must skip offsets 1 and 2 (key 'a' is active) to run offset 3 (key 'b') concurrently.
    expect(started).toEqual([0n, 3n]);

    gates.get(3n)!.resolve();
    await flushMicrotasks();
    expect(started).toEqual([0n, 3n, 4n]);

    gates.get(4n)!.resolve();
    await flushMicrotasks();
    expect(started).toEqual([0n, 3n, 4n]);

    gates.get(0n)!.resolve();
    await flushMicrotasks();
    expect(started).toEqual([0n, 3n, 4n, 1n]);

    gates.get(1n)!.resolve();
    await flushMicrotasks();
    expect(started).toEqual([0n, 3n, 4n, 1n, 2n]);

    gates.get(2n)!.resolve();
    await run;

    expect(perKeyOrder).toEqual({ a: [0n, 1n, 2n], b: [3n, 4n] });
  });

  it('serializes null-key messages with each other while running them concurrently with empty and non-null keys', async () => {
    const gates = new Map<bigint, Deferred>();
    const started: bigint[] = [];

    const batch = new Batch(topicName, 0n, {
      partition,
      highWatermark: 5n,
      messages: [
        messageWithKey(0n, null),
        messageWithKey(1n, null),
        messageWithKey(2n, Buffer.alloc(0)),
        messageWithKey(3n, 'x'),
      ],
    });

    const run = processBatchWithKeyConcurrency(
      baseOptions(batch, {
        keyConcurrency: 4,
        eachMessage: async ({ message }) => {
          started.push(message.offset);
          const gate = deferred();
          gates.set(message.offset, gate);
          await gate.promise;
        },
      }),
    );

    // Offset 0 (null), offset 2 (empty Buffer), and offset 3 ('x') all start concurrently;
    // offset 1 (null) waits behind offset 0.
    expect(started).toEqual([0n, 2n, 3n]);

    gates.get(2n)!.resolve();
    gates.get(3n)!.resolve();
    await flushMicrotasks();
    expect(started).toEqual([0n, 2n, 3n]);

    gates.get(0n)!.resolve();
    await flushMicrotasks();
    expect(started).toEqual([0n, 2n, 3n, 1n]);

    gates.get(1n)!.resolve();
    await run;
  });

  it('distinguishes arbitrary binary keys that would collide under UTF-8 decoding', async () => {
    const gates = new Map<bigint, Deferred>();
    const started: bigint[] = [];
    const key1 = Buffer.from([0x80, 0xff]);
    const key2 = Buffer.from([0x81, 0xff]);
    const key1Copy = Buffer.from([0x80, 0xff]);

    const batch = new Batch(topicName, 0n, {
      partition,
      highWatermark: 4n,
      messages: [messageWithKey(0n, key1), messageWithKey(1n, key1Copy), messageWithKey(2n, key2)],
    });

    const run = processBatchWithKeyConcurrency(
      baseOptions(batch, {
        keyConcurrency: 3,
        eachMessage: async ({ message }) => {
          started.push(message.offset);
          const gate = deferred();
          gates.set(message.offset, gate);
          await gate.promise;
        },
      }),
    );

    // key1 and key2 run concurrently; key1Copy waits behind key1.
    expect(started).toEqual([0n, 2n]);

    gates.get(0n)!.resolve();
    await flushMicrotasks();
    expect(started).toEqual([0n, 2n, 1n]);

    gates.get(2n)!.resolve();
    gates.get(1n)!.resolve();
    await run;
  });

  it('advances contiguous offsets cleanly across compacted offset gaps and trailing control records', async () => {
    const gates = new Map<bigint, Deferred>();
    const resolved: bigint[] = [];
    const controlRecord: KafkaMessage = { ...messageWithKey(25n, null), isControlRecord: true };

    const batch = new Batch(topicName, 0n, {
      partition,
      highWatermark: 26n,
      messages: [messageWithKey(10n, 'a'), messageWithKey(15n, 'b'), messageWithKey(20n, 'c'), controlRecord],
    });

    const run = processBatchWithKeyConcurrency(
      baseOptions(batch, {
        keyConcurrency: 3,
        resolveOffset: (offset) => resolved.push(offset),
        eachMessage: async ({ message }) => {
          const gate = deferred();
          gates.set(message.offset, gate);
          await gate.promise;
        },
      }),
    );

    gates.get(20n)!.resolve();
    await flushMicrotasks();
    expect(resolved).toEqual([]);

    gates.get(10n)!.resolve();
    await flushMicrotasks();
    expect(resolved).toEqual([10n]);

    gates.get(15n)!.resolve();
    await run;
    expect(resolved).toEqual([10n, 20n, 25n]);
  });

  it('waits for in-flight messages on pause, stops launching new ones, and resolves only the contiguous prefix', async () => {
    const { pipeline, state } = assignedState();
    const gates = new Map<bigint, Deferred>();
    const started: bigint[] = [];
    const resolved: bigint[] = [];
    const controlRecord: KafkaMessage = { ...messageWithKey(5n, null), isControlRecord: true };

    const batch = new Batch(
      topicName,
      0n,
      {
        partition,
        highWatermark: 6n,
        messages: [
          messageWithKey(0n, 'a'),
          messageWithKey(1n, 'a'),
          messageWithKey(2n, 'b'),
          messageWithKey(3n, 'c'),
          controlRecord,
        ],
      },
      state,
    );

    let finished = false;
    const run = processBatchWithKeyConcurrency(
      baseOptions(batch, {
        keyConcurrency: 2,
        resolveOffset: (offset) => resolved.push(offset),
        pause: () => {
          pipeline.pause([{ topic: topicName, partitions: [partition] }]);
          return () => pipeline.resume([{ topic: topicName, partitions: [partition] }]);
        },
        eachMessage: async ({ message, pause }) => {
          started.push(message.offset);
          const gate = deferred();
          gates.set(message.offset, gate);
          await gate.promise;
          if (message.offset === 0n) pause();
        },
      }),
    ).then(() => {
      finished = true;
    });

    expect(started).toEqual([0n, 2n]);

    // Offset 0 pauses the partition; offset 1 and offset 3 must NOT start, and run must wait for offset 2.
    gates.get(0n)!.resolve();
    await flushMicrotasks();
    expect(started).toEqual([0n, 2n]);
    expect(finished).toBe(false);

    // Offset 2 finishes, but offset 1 never ran, so resolved offset must stay at 0n (and NOT 2n or 5n).
    gates.get(2n)!.resolve();
    await run;

    expect(finished).toBe(true);
    expect(started).toEqual([0n, 2n]);
    expect(resolved).toEqual([0n]);
  });

  it('resolves trailing control records when paused and resumed while handlers are still in flight', async () => {
    const { pipeline, state } = assignedState();
    const gates = new Map<bigint, Deferred>();
    const resolved: bigint[] = [];
    const controlRecord: KafkaMessage = { ...messageWithKey(5n, null), isControlRecord: true };

    const batch = new Batch(
      topicName,
      0n,
      {
        partition,
        highWatermark: 6n,
        messages: [messageWithKey(0n, 'a'), messageWithKey(1n, 'b'), messageWithKey(2n, 'c'), controlRecord],
      },
      state,
    );

    const run = processBatchWithKeyConcurrency(
      baseOptions(batch, {
        keyConcurrency: 2,
        resolveOffset: (offset) => resolved.push(offset),
        eachMessage: async ({ message }) => {
          const gate = deferred();
          gates.set(message.offset, gate);
          await gate.promise;
        },
      }),
    );

    // Pause while offsets 0 and 1 are in flight, finish 0 (so dispatch sees isPaused), then resume before 1 finishes.
    pipeline.pause([{ topic: topicName, partitions: [partition] }]);
    gates.get(0n)!.resolve();
    await flushMicrotasks();
    expect(gates.has(2n)).toBe(false);

    pipeline.resume([{ topic: topicName, partitions: [partition] }]);
    gates.get(1n)!.resolve();
    await flushMicrotasks();
    expect(gates.has(2n)).toBe(true);

    gates.get(2n)!.resolve();
    await run;

    expect(resolved).toEqual([0n, 1n, 2n, 5n]);
  });

  it('waits for in-flight messages on seek and stops launching new ones', async () => {
    const { pipeline, state } = assignedState();
    const gates = new Map<bigint, Deferred>();
    const started: bigint[] = [];
    const resolved: bigint[] = [];

    const batch = new Batch(
      topicName,
      0n,
      {
        partition,
        highWatermark: 5n,
        messages: [messageWithKey(0n, 'a'), messageWithKey(1n, 'b'), messageWithKey(2n, 'c')],
      },
      state,
    );

    let finished = false;
    const run = processBatchWithKeyConcurrency(
      baseOptions(batch, {
        keyConcurrency: 2,
        resolveOffset: (offset) => resolved.push(offset),
        eachMessage: async ({ message }) => {
          started.push(message.offset);
          const gate = deferred();
          gates.set(message.offset, gate);
          await gate.promise;
        },
      }),
    ).then(() => {
      finished = true;
    });

    expect(started).toEqual([0n, 1n]);

    pipeline.seek({ topic: topicName, partition, offset: 0n });
    gates.get(0n)!.resolve();
    await flushMicrotasks();

    // Offset 2 must not start; run must wait for offset 1.
    expect(started).toEqual([0n, 1n]);
    expect(finished).toBe(false);

    gates.get(1n)!.resolve();
    await run;

    expect(finished).toBe(true);
    expect(resolved).toEqual([0n, 1n]);
  });

  it('tracks heartbeat waiters per handler, avoids deadlock on revoke, and does not resolve offsets after revocation', async () => {
    const { pipeline, state } = assignedState();
    const gates = new Map<bigint, Deferred>();
    const started: bigint[] = [];
    const resolved: bigint[] = [];
    const hbGate = deferred();
    let leakedHeartbeat: (() => Promise<void>) | undefined;

    const batch = new Batch(
      topicName,
      0n,
      {
        partition,
        highWatermark: 6n,
        messages: [messageWithKey(0n, 'a'), messageWithKey(1n, 'b'), messageWithKey(2n, 'c'), messageWithKey(3n, 'd')],
      },
      state,
    );

    const run = processBatchWithKeyConcurrency(
      baseOptions(batch, {
        keyConcurrency: 3,
        resolveOffset: (offset) => resolved.push(offset),
        heartbeat: () => hbGate.promise,
        registerActiveDrain: (waitUntilDrained) => pipeline.registerActiveDrain(state, waitUntilDrained),
        eachMessage: async ({ message, heartbeat }) => {
          started.push(message.offset);
          if (message.offset === 0n) {
            leakedHeartbeat = heartbeat;
            return;
          }
          if (message.offset === 1n) {
            // Two concurrent heartbeat calls from one handler must only count as ONE handler in heartbeat.
            await Promise.all([heartbeat(), heartbeat()]);
          }
          const gate = deferred();
          gates.set(message.offset, gate);
          await gate.promise;
        },
      }),
    );

    await flushMicrotasks();
    // Offset 0 finished synchronously/immediately -> offsets 1, 2, 3 are now in flight (1 in heartbeat, 2 and 3 active).
    expect(started).toEqual([0n, 1n, 2n, 3n]);

    // A fire-and-forget heartbeat from the already-settled offset 0 must not undercount offsets 2 and 3.
    const lateHb = leakedHeartbeat!();

    let drained = false;
    const drain = pipeline.drainRevoking([{ topic: topicName, partitions: [partition] }]).then((hadActive) => {
      drained = hadActive;
      return hadActive;
    });

    await flushMicrotasks();
    expect(drained).toBe(false);

    // Finishing only offset 2 still leaves offset 3 active, so drain must keep waiting despite offset 1 calling heartbeat twice.
    gates.get(2n)!.resolve();
    await flushMicrotasks();
    expect(drained).toBe(false);

    // Finishing offset 3 leaves only offset 1 (blocked in heartbeat), so drain completes cleanly.
    gates.get(3n)!.resolve();
    await expect(drain).resolves.toBe(true);
    expect(resolved).toEqual([0n]);

    // Simulate assignment install completing revocation (partition no longer assigned).
    pipeline.assign([]);

    // Unblocking heartbeat lets offset 1 finish, and it MUST NOT resolve offsets for the revoked partition.
    hbGate.resolve();
    await lateHb;
    await flushMicrotasks();
    gates.get(1n)!.resolve();
    await run;

    expect(resolved).toEqual([0n]);
  });

  it('drains in-flight messages on handler rejection, commits contiguous resolved offsets, and never advances past the failed offset', async () => {
    const gates = new Map<bigint, Deferred>();
    const started: bigint[] = [];
    const resolved: bigint[] = [];
    const autoCommitOnError = vi.fn(async () => undefined);
    const failure = new Error('handler boom');

    const batch = new Batch(topicName, 0n, {
      partition,
      highWatermark: 6n,
      messages: [messageWithKey(0n, 'a'), messageWithKey(1n, 'b'), messageWithKey(2n, 'c'), messageWithKey(3n, 'd')],
    });

    let settled = false;
    const run = processBatchWithKeyConcurrency(
      baseOptions(batch, {
        keyConcurrency: 3,
        resolveOffset: (offset) => resolved.push(offset),
        autoCommitOnError,
        eachMessage: async ({ message }) => {
          started.push(message.offset);
          const gate = deferred();
          gates.set(message.offset, gate);
          await gate.promise;
        },
      }),
    );
    const outcome = run.then(
      () => {
        settled = true;
        return null;
      },
      (err: unknown) => {
        settled = true;
        return err;
      },
    );

    expect(started).toEqual([0n, 1n, 2n]);

    // Offset 1 rejects while 0 and 2 are still running.
    gates.get(1n)!.reject(failure);
    await flushMicrotasks();
    expect(settled).toBe(false);
    expect(autoCommitOnError).not.toHaveBeenCalled();

    // Offset 2 succeeds, then offset 0 succeeds; offset 3 never starts.
    gates.get(2n)!.resolve();
    await flushMicrotasks();
    expect(settled).toBe(false);

    gates.get(0n)!.resolve();
    await expect(outcome).resolves.toBe(failure);

    expect(started).toEqual([0n, 1n, 2n]);
    expect(resolved).toEqual([0n]);
    expect(autoCommitOnError).toHaveBeenCalledTimes(1);
  });

  it('waits for in-flight async messages when a later message throws synchronously', async () => {
    const gate0 = deferred();
    const syncFailure = new Error('sync boom');
    const resolved: bigint[] = [];
    const autoCommitOnError = vi.fn(async () => undefined);

    const batch = new Batch(topicName, 0n, {
      partition,
      highWatermark: 4n,
      messages: [messageWithKey(0n, 'a'), messageWithKey(1n, 'b'), messageWithKey(2n, 'c')],
    });

    const started: bigint[] = [];
    let settled = false;
    const outcome = processBatchWithKeyConcurrency(
      baseOptions(batch, {
        keyConcurrency: 3,
        resolveOffset: (offset) => resolved.push(offset),
        autoCommitOnError,
        eachMessage: ({ message }) => {
          started.push(message.offset);
          if (message.offset === 0n) return gate0.promise;
          if (message.offset === 1n) throw syncFailure;
          return undefined;
        },
      }),
    ).then(
      () => {
        settled = true;
        return null;
      },
      (err: unknown) => {
        settled = true;
        return err;
      },
    );

    // Offset 2 must never start after offset 1 throws synchronously; offset 0 must finish first.
    expect(started).toEqual([0n, 1n]);
    await flushMicrotasks();
    expect(settled).toBe(false);

    gate0.resolve();
    await expect(outcome).resolves.toBe(syncFailure);
    expect(resolved).toEqual([0n]);
    expect(autoCommitOnError).toHaveBeenCalledTimes(1);
  });

  it('handles large batches of synchronous handlers iteratively without stack overflow', async () => {
    const messages = Array.from({ length: 5_000 }, (_, i) => messageWithKey(BigInt(i), `k-${i % 10}`));
    const batch = new Batch(topicName, 0n, { partition, highWatermark: 5_000n, messages });
    let count = 0;
    let lastResolved = -1n;

    await processBatchWithKeyConcurrency(
      baseOptions(batch, {
        keyConcurrency: 8,
        resolveOffset: (offset) => {
          lastResolved = offset;
        },
        eachMessage: () => {
          count += 1;
        },
      }),
    );

    expect(count).toBe(5_000);
    expect(lastResolved).toBe(4_999n);
  });

  it('runs onConsume hooks in per-key order before eachMessage', async () => {
    const order: string[] = [];
    const gates = new Map<bigint, Deferred>();
    const onConsume = vi.fn((event: OnConsumeEvent) => {
      order.push(`hook:${event.message?.offset}`);
    });

    const batch = new Batch(topicName, 0n, {
      partition,
      highWatermark: 4n,
      messages: [messageWithKey(0n, 'a'), messageWithKey(1n, 'a'), messageWithKey(2n, 'b')],
    });

    const run = processBatchWithKeyConcurrency(
      baseOptions(batch, {
        keyConcurrency: 2,
        hooks: { onConsume: [onConsume] },
        eachMessage: async ({ message }) => {
          order.push(`start:${message.offset}`);
          const gate = deferred();
          gates.set(message.offset, gate);
          await gate.promise;
          order.push(`end:${message.offset}`);
        },
      }),
    );

    await vi.waitFor(() => {
      expect(gates.has(0n)).toBe(true);
      expect(gates.has(2n)).toBe(true);
    });
    expect(gates.has(1n)).toBe(false);

    gates.get(2n)!.resolve();
    gates.get(0n)!.resolve();
    await vi.waitFor(() => expect(gates.has(1n)).toBe(true));

    gates.get(1n)!.resolve();
    await run;

    expect(order.indexOf('hook:0')).toBeLessThan(order.indexOf('start:0'));
    expect(order.indexOf('end:0')).toBeLessThan(order.indexOf('hook:1'));
    expect(order.indexOf('hook:1')).toBeLessThan(order.indexOf('start:1'));
    expect(order.indexOf('hook:2')).toBeLessThan(order.indexOf('start:2'));
  });

  it('bounds lookahead to windowSize and slides forward as the watermark advances', async () => {
    const gates = new Map<bigint, Deferred>();
    const started: bigint[] = [];

    const batch = new Batch(topicName, 0n, {
      partition,
      highWatermark: 6n,
      messages: [messageWithKey(0n, 'a'), messageWithKey(1n, 'a'), messageWithKey(2n, 'a'), messageWithKey(3n, 'b')],
    });

    const run = processBatchWithKeyConcurrency(
      baseOptions(batch, {
        keyConcurrency: 2,
        windowSize: 3,
        eachMessage: async ({ message }) => {
          started.push(message.offset);
          const gate = deferred();
          gates.set(message.offset, gate);
          await gate.promise;
        },
      }),
    );

    // Window [0..2] contains only key 'a'; offset 3 ('b') is outside the window until offset 0 finishes.
    expect(started).toEqual([0n]);

    gates.get(0n)!.resolve();
    await flushMicrotasks();
    // Watermark moved to 1, window is now [1..3]: offset 1 ('a') and offset 3 ('b') both run concurrently!
    expect(started).toEqual([0n, 1n, 3n]);

    gates.get(3n)!.resolve();
    gates.get(1n)!.resolve();
    await flushMicrotasks();
    expect(started).toEqual([0n, 1n, 3n, 2n]);

    gates.get(2n)!.resolve();
    await run;
  });

  it('commits contiguous offsets on REBALANCE_IN_PROGRESS heartbeat error but skips commit on UNKNOWN_MEMBER_ID', async () => {
    const rebalanceErr = new KafkaProtocolError(
      createErrorFromCode(ERROR_CODES.find((entry) => entry.type === 'REBALANCE_IN_PROGRESS')!.code),
    );
    const unknownMemberErr = createErrorFromCode(ERROR_CODES.find((entry) => entry.type === 'UNKNOWN_MEMBER_ID')!.code);

    for (const [error, expectCommit] of [
      [rebalanceErr, true],
      [unknownMemberErr, false],
    ] as const) {
      const gates = new Map<bigint, Deferred>();
      const hbGate = deferred();
      const autoCommitOnError = vi.fn(async () => undefined);
      const resolved: bigint[] = [];

      const batch = new Batch(topicName, 0n, {
        partition,
        highWatermark: 5n,
        messages: [messageWithKey(0n, 'a'), messageWithKey(1n, 'b'), messageWithKey(2n, 'c')],
      });

      let heartbeatCalled = false;
      const run = processBatchWithKeyConcurrency(
        baseOptions(batch, {
          keyConcurrency: 2,
          resolveOffset: (offset) => resolved.push(offset),
          autoCommitOnError,
          isHeartbeatDue: () => !heartbeatCalled,
          heartbeatIfDue: () => {
            heartbeatCalled = true;
            return hbGate.promise;
          },
          eachMessage: async ({ message }) => {
            const gate = deferred();
            gates.set(message.offset, gate);
            await gate.promise;
          },
        }),
      );

      hbGate.reject(error);
      await flushMicrotasks();

      gates.get(0n)!.resolve();
      gates.get(1n)!.resolve();

      await expect(run).rejects.toBe(error);
      expect(resolved).toEqual([0n, 1n]);
      expect(autoCommitOnError).toHaveBeenCalledTimes(expectCommit ? 1 : 0);
    }
  });
});
