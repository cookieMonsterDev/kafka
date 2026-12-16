import v8 from 'node:v8';
import vm from 'node:vm';
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';
import { KafkaDeliveryTimeoutError, KafkaNonRetriableError, KafkaTimeout } from '../errors';
import { COMPRESSION_TYPES } from '../protocol/compression/index';
import { createRecordAccumulator, type ProduceCall, type RecordAccumulatorOptions } from './record-accumulator';
import type { SendMessagesRequest } from './send-messages';
import type { RecordMetadata } from './types';

const topic = 'topic-name';

function metadataFor(request: SendMessagesRequest): RecordMetadata[] {
  return request.topicMessages.map(({ topic: topicName }) => ({
    topicName,
    partition: 0,
    errorCode: 0,
    baseOffset: 0n,
    logAppendTime: -1n,
    logStartOffset: 0n,
  }));
}

interface DispatchedRequest {
  request: SendMessagesRequest;
  resolve: () => void;
  reject: (error: unknown) => void;
}

/** A dispatch that records each request. It answers at once, or holds every request until settled by hand. */
function recordingDispatch({ hold = false }: { hold?: boolean } = {}) {
  const dispatched: DispatchedRequest[] = [];
  const dispatch = vi.fn(
    (request: SendMessagesRequest) =>
      new Promise<RecordMetadata[]>((resolve, reject) => {
        dispatched.push({ request, resolve: () => resolve(metadataFor(request)), reject });
        if (!hold) resolve(metadataFor(request));
      }),
  );
  const values = (index: number) =>
    dispatched[index]?.request.topicMessages.flatMap(({ messages }) => messages.map(({ value }) => value));
  return { dispatch, dispatched, values };
}

function call(value: string, overrides: Partial<ProduceCall> = {}): ProduceCall {
  return {
    topicMessages: [{ topic, messages: [{ value }] }],
    acks: -1,
    timeout: 30_000,
    bytes: Buffer.byteLength(value),
    ...overrides,
  };
}

function createAccumulator(dispatch: RecordAccumulatorOptions['dispatch'], options: Partial<RecordAccumulatorOptions>) {
  return createRecordAccumulator({
    dispatch,
    lingerMs: 50,
    batchSize: 0,
    bufferMemory: undefined,
    deliveryTimeoutMs: 0,
    maxRequestSize: 1_048_576,
    maxInFlightRequests: 5,
    mergeWhileInFlight: true,
    ...options,
  });
}

/**
 * A full garbage collection where the runtime lets a test force one: Node, but not Bun, where the
 * test using it is skipped. The flag is set at runtime instead of through Vitest's `execArgv` so
 * only this file asks for it; it only exposes `gc` to the new context.
 */
function forcedGarbageCollection(): (() => void) | undefined {
  try {
    v8.setFlagsFromString('--expose-gc');
    const gc: unknown = vm.runInNewContext('gc');
    return typeof gc === 'function' ? (gc as () => void) : undefined;
  } catch {
    return undefined;
  }
}

describe('producer/RecordAccumulator', () => {
  beforeEach(() => {
    vi.useFakeTimers();
  });

  afterEach(() => {
    // Restore spies before the fake timers, or restoring a spy would reinstall a fake setTimeout.
    vi.restoreAllMocks();
    vi.useRealTimers();
  });

  describe('with linger', () => {
    it('dispatches nothing until the linger timer fires', async () => {
      const { dispatch } = recordingDispatch();
      const accumulator = createAccumulator(dispatch, { lingerMs: 50 });

      const sent = accumulator.append(call('a'));
      await vi.advanceTimersByTimeAsync(49);
      expect(dispatch).not.toHaveBeenCalled();

      await vi.advanceTimersByTimeAsync(1);
      await expect(sent).resolves.toHaveLength(1);
      expect(dispatch).toHaveBeenCalledOnce();
    });

    it('merges calls in one linger window into one request, passing their counted bytes', async () => {
      const { dispatch, dispatched, values } = recordingDispatch();
      const accumulator = createAccumulator(dispatch, { lingerMs: 50 });

      const sends = [accumulator.append(call('a', { bytes: 3 })), accumulator.append(call('b', { bytes: 4 }))];
      await vi.advanceTimersByTimeAsync(50);
      await Promise.all(sends);

      expect(dispatch).toHaveBeenCalledOnce();
      expect(values(0)).toEqual(['a', 'b']);
      expect(dispatched[0]?.request).toMatchObject({ topicMessages: [{ topic }], bytes: 7 });
    });

    it('sends calls that differ in acks, compression or timeout as separate requests in parallel', async () => {
      const { dispatch, dispatched } = recordingDispatch({ hold: true });
      const accumulator = createAccumulator(dispatch, { lingerMs: 50 });

      void accumulator.append(call('a', { acks: 1 }));
      void accumulator.append(call('b', { compression: COMPRESSION_TYPES.GZIP }));
      void accumulator.append(call('c', { timeout: 1_000 }));
      void accumulator.append(call('d'));
      await vi.advanceTimersByTimeAsync(50);

      // None has settled, so all were dispatched together.
      expect(dispatched).toHaveLength(4);
    });

    it('groups interleaved settings in first-seen order, keeping call order in each request', async () => {
      const { dispatch, dispatched, values } = recordingDispatch();
      const accumulator = createAccumulator(dispatch, { lingerMs: 50 });

      const sends = [
        accumulator.append(call('a', { acks: 1 })),
        accumulator.append(call('b')),
        accumulator.append(call('c', { acks: 1 })),
        // No compression and explicit None share a request.
        accumulator.append(call('d', { compression: COMPRESSION_TYPES.None })),
      ];
      await vi.advanceTimersByTimeAsync(50);
      await Promise.all(sends);

      expect(dispatched.map(({ request }) => request.acks)).toEqual([1, -1]);
      expect([0, 1].map(values)).toEqual([
        ['a', 'c'],
        ['b', 'd'],
      ]);
    });

    it('merges calls topic by topic without changing their own message arrays', async () => {
      const { dispatch, dispatched } = recordingDispatch();
      const accumulator = createAccumulator(dispatch, { lingerMs: 50 });
      const first = call('a');
      first.topicMessages = [
        { topic, messages: [{ value: 'a' }] },
        { topic: 'other', messages: [{ value: 'x' }] },
      ];
      const second = call('b');
      second.topicMessages = [
        { topic: 'other', messages: [{ value: 'y' }] },
        { topic, messages: [{ value: 'b' }] },
      ];

      const sends = [accumulator.append(first), accumulator.append(second)];
      await vi.advanceTimersByTimeAsync(50);
      await Promise.all(sends);

      expect(dispatched[0]?.request.topicMessages).toEqual([
        { topic, messages: [{ value: 'a' }, { value: 'b' }] },
        { topic: 'other', messages: [{ value: 'x' }, { value: 'y' }] },
      ]);
      expect(first.topicMessages.map(({ messages }) => messages.length)).toEqual([1, 1]);
    });

    it('resolves each caller with the metadata for its own topics', async () => {
      const { dispatch } = recordingDispatch();
      const accumulator = createAccumulator(dispatch, { lingerMs: 50 });

      const first = accumulator.append(call('a'));
      const second = accumulator.append({
        ...call('b'),
        topicMessages: [{ topic: 'other', messages: [{ value: 'b' }] }],
      });
      await vi.advanceTimersByTimeAsync(50);

      expect(dispatch).toHaveBeenCalledOnce();
      expect((await first).map(({ topicName }) => topicName)).toEqual([topic]);
      expect((await second).map(({ topicName }) => topicName)).toEqual(['other']);
    });

    it('settles coalesced callers with separately mutable metadata arrays', async () => {
      const { dispatch } = recordingDispatch();
      const accumulator = createAccumulator(dispatch, {});
      const first = accumulator.append(call('a'));
      const second = accumulator.append(call('b'));
      await accumulator.flush();

      const firstMetadata = await first;
      firstMetadata.length = 0;
      await expect(second).resolves.toHaveLength(1);
      expect(dispatch).toHaveBeenCalledOnce();
    });

    it('rejects every caller in a request when it fails', async () => {
      const error = new KafkaNonRetriableError('produce failed');
      const dispatch = vi.fn(() => Promise.reject(error));
      const accumulator = createAccumulator(dispatch, { lingerMs: 50 });

      const sends = [accumulator.append(call('a')), accumulator.append(call('b'))];
      const results = Promise.allSettled(sends);
      await vi.advanceTimersByTimeAsync(50);

      expect(await results).toEqual([
        { status: 'rejected', reason: error },
        { status: 'rejected', reason: error },
      ]);
    });

    it('flushes once buffered bytes reach batchSize, without waiting out linger', async () => {
      const { dispatch } = recordingDispatch();
      const accumulator = createAccumulator(dispatch, { lingerMs: 10_000, batchSize: 4 });

      void accumulator.append(call('abc'));
      await vi.advanceTimersByTimeAsync(0);
      expect(dispatch).not.toHaveBeenCalled();

      await accumulator.append(call('d'));
      expect(dispatch).toHaveBeenCalledOnce();
    });

    it('flushes once the buffer holds maxRequestSize bytes, even with batchSize off', async () => {
      const { dispatch } = recordingDispatch();
      const accumulator = createAccumulator(dispatch, { lingerMs: 10_000, maxRequestSize: 4 });

      await accumulator.append(call('abcd'));
      expect(dispatch).toHaveBeenCalledOnce();
    });

    it('flush() sends buffered calls without waiting for the timer', async () => {
      const { dispatch } = recordingDispatch();
      const accumulator = createAccumulator(dispatch, { lingerMs: 10_000 });

      const sent = accumulator.append(call('a'));
      await vi.advanceTimersByTimeAsync(0);
      await accumulator.flush();

      await expect(sent).resolves.toHaveLength(1);
      expect(dispatch).toHaveBeenCalledOnce();
      await accumulator.flush();
      expect(dispatch).toHaveBeenCalledOnce();
    });

    it('sends the chunks of a flush over maxRequestSize one after another when maxInFlightRequests is 1', async () => {
      const { dispatch, dispatched, values } = recordingDispatch({ hold: true });
      const accumulator = createAccumulator(dispatch, { lingerMs: 50, maxRequestSize: 12, maxInFlightRequests: 1 });

      for (const value of ['abcde', 'fghij', 'klmno']) void accumulator.append(call(value));
      await vi.advanceTimersByTimeAsync(50);
      expect(values(0)).toEqual(['abcde', 'fghij']);
      expect(dispatched).toHaveLength(1);

      dispatched[0]?.resolve();
      await vi.advanceTimersByTimeAsync(0);
      expect(values(1)).toEqual(['klmno']);
    });

    it('pipelines separate linger windows in parallel up to maxInFlightRequests', async () => {
      const { dispatch, dispatched, values } = recordingDispatch({ hold: true });
      const accumulator = createAccumulator(dispatch, { lingerMs: 50, maxInFlightRequests: 3 });

      const first = accumulator.append(call('a'));
      await vi.advanceTimersByTimeAsync(50);
      const second = accumulator.append(call('b'));
      await vi.advanceTimersByTimeAsync(50);
      const third = accumulator.append(call('c'));
      await vi.advanceTimersByTimeAsync(50);

      expect(dispatched).toHaveLength(3);
      expect([0, 1, 2].map(values)).toEqual([['a'], ['b'], ['c']]);

      for (const item of dispatched) item.resolve();
      await Promise.all([first, second, third]);
    });

    it('caps concurrent flushes at maxInFlightRequests and flushes only forced entries when a slot opens', async () => {
      const { dispatch, dispatched, values } = recordingDispatch({ hold: true });
      const accumulator = createAccumulator(dispatch, {
        lingerMs: 50,
        maxRequestSize: 5,
        maxInFlightRequests: 2,
      });

      // Fill both in-flight slots.
      const first = accumulator.append(call('aaaaa'));
      const second = accumulator.append(call('bbbbb'));
      await vi.advanceTimersByTimeAsync(0);
      expect(dispatched).toHaveLength(2);

      // 'cccc' (4B < maxRequestSize 5) arrives and its linger window expires while both slots are busy.
      const forced = accumulator.append(call('cccc'));
      await vi.advanceTimersByTimeAsync(50);
      expect(dispatched).toHaveLength(2);

      // 'dd' arrives AFTER the linger expiry — it does not fit with 'cccc' and must not be forced.
      const fresh = accumulator.append(call('dd'));
      await vi.advanceTimersByTimeAsync(10);

      // Releasing slot 0 drains forced 'cccc' immediately; 'dd' stays pending for its own linger.
      dispatched[0]?.resolve();
      await vi.advanceTimersByTimeAsync(0);
      expect(dispatched).toHaveLength(3);
      expect(values(2)).toEqual(['cccc']);

      // Releasing slot 1 frees a slot, but 'dd' still lingers for its 50 ms window.
      dispatched[1]?.resolve();
      await vi.advanceTimersByTimeAsync(49);
      expect(dispatched).toHaveLength(3);

      await vi.advanceTimersByTimeAsync(1);
      expect(dispatched).toHaveLength(4);
      expect(values(3)).toEqual(['dd']);

      dispatched[2]?.resolve();
      dispatched[3]?.resolve();
      await Promise.all([first, second, forced, fresh]);
    });

    it('pipelines maxRequestSize chunks concurrently up to maxInFlightRequests', async () => {
      const { dispatch, dispatched, values } = recordingDispatch({ hold: true });
      const accumulator = createAccumulator(dispatch, {
        lingerMs: 50,
        batchSize: 4,
        maxRequestSize: 5,
        maxInFlightRequests: 5,
      });

      const sends = ['aaaaa', 'bbbbb', 'ccccc', 'ddddd', 'eeeee', 'fffff'].map((value) =>
        accumulator.append(call(value)),
      );
      await vi.advanceTimersByTimeAsync(0);

      // 5 full chunks dispatch concurrently; the 6th waits for a slot.
      expect(dispatched).toHaveLength(5);
      expect([0, 1, 2, 3, 4].map(values)).toEqual([['aaaaa'], ['bbbbb'], ['ccccc'], ['ddddd'], ['eeeee']]);

      dispatched[0]?.resolve();
      await vi.advanceTimersByTimeAsync(0);
      expect(dispatched).toHaveLength(6);
      expect(values(5)).toEqual(['fffff']);

      for (const item of dispatched.slice(1)) item.resolve();
      await Promise.all(sends);
    });

    it('allows unlimited concurrent flushes when maxInFlightRequests is null', async () => {
      const { dispatch, dispatched } = recordingDispatch({ hold: true });
      const accumulator = createAccumulator(dispatch, {
        lingerMs: 50,
        maxRequestSize: 4,
        maxInFlightRequests: null,
      });

      const sends = Array.from({ length: 8 }, (_, index) => accumulator.append(call(`msg${index}`)));
      await vi.advanceTimersByTimeAsync(0);

      expect(dispatched).toHaveLength(8);
      for (const item of dispatched) item.resolve();
      await Promise.all(sends);
    });

    it('coalesces synchronous calls in one turn before size-flushing, up to maxRequestSize', async () => {
      const { dispatch, dispatched, values } = recordingDispatch({ hold: true });
      const accumulator = createAccumulator(dispatch, {
        lingerMs: 50,
        batchSize: 4,
        maxRequestSize: 12,
        maxInFlightRequests: 5,
      });

      const sends = ['abcd', 'efgh', 'ijkl'].map((value) => accumulator.append(call(value)));
      await vi.advanceTimersByTimeAsync(0);

      expect(dispatched).toHaveLength(1);
      expect(values(0)).toEqual(['abcd', 'efgh', 'ijkl']);
      dispatched[0]?.resolve();
      await Promise.all(sends);
    });

    it('lets a sub-threshold remainder linger after a maxRequestSize chunk flushes', async () => {
      const { dispatch, dispatched, values } = recordingDispatch({ hold: true });
      const accumulator = createAccumulator(dispatch, {
        lingerMs: 50,
        batchSize: 0,
        maxRequestSize: 12,
        maxInFlightRequests: 5,
      });

      const sends = ['abcde', 'fghij', 'klmno'].map((value) => accumulator.append(call(value)));
      await vi.advanceTimersByTimeAsync(0);
      expect(dispatched).toHaveLength(1);
      expect(values(0)).toEqual(['abcde', 'fghij']);

      // The 5-byte remainder stays in pending until linger expires, then pipelines in parallel.
      await vi.advanceTimersByTimeAsync(49);
      expect(dispatched).toHaveLength(1);
      await vi.advanceTimersByTimeAsync(1);
      expect(dispatched).toHaveLength(2);
      expect(values(1)).toEqual(['klmno']);

      dispatched[0]?.resolve();
      dispatched[1]?.resolve();
      await Promise.all(sends);
    });

    it('counts only pending bytes against batchSize while an earlier flush is in flight', async () => {
      const { dispatch, dispatched, values } = recordingDispatch({ hold: true });
      const accumulator = createAccumulator(dispatch, {
        lingerMs: 50,
        batchSize: 4,
        maxInFlightRequests: 5,
      });

      const first = accumulator.append(call('abcd'));
      await vi.advanceTimersByTimeAsync(0);
      expect(dispatched).toHaveLength(1);

      // With 'abcd' (4 bytes) in flight, a 1-byte send must still linger until lingerMs or batchSize.
      const second = accumulator.append(call('x'));
      await vi.advanceTimersByTimeAsync(49);
      expect(dispatched).toHaveLength(1);

      await vi.advanceTimersByTimeAsync(1);
      expect(dispatched).toHaveLength(2);
      expect(values(1)).toEqual(['x']);

      dispatched[0]?.resolve();
      dispatched[1]?.resolve();
      await Promise.all([first, second]);
    });

    it('flush() drains pending records and waits for all pipelined flushes to settle', async () => {
      const { dispatch, dispatched, values } = recordingDispatch({ hold: true });
      const accumulator = createAccumulator(dispatch, {
        lingerMs: 10_000,
        maxRequestSize: 4,
        maxInFlightRequests: 2,
      });

      const sends = ['aaaa', 'bbbb', 'cccc'].map((value) => accumulator.append(call(value)));
      let flushed = false;
      const flushing = accumulator.flush().then(() => {
        flushed = true;
      });

      // Only 2 slots are available at first; 'cccc' waits in pending.
      expect(dispatched).toHaveLength(2);
      expect([0, 1].map(values)).toEqual([['aaaa'], ['bbbb']]);
      expect(flushed).toBe(false);

      // Resolving one slot lets flush() dispatch 'cccc' immediately without waiting out lingerMs.
      dispatched[0]?.resolve();
      await vi.advanceTimersByTimeAsync(0);
      expect(dispatched).toHaveLength(3);
      expect(values(2)).toEqual(['cccc']);
      expect(flushed).toBe(false);

      dispatched[1]?.resolve();
      await vi.advanceTimersByTimeAsync(0);
      expect(flushed).toBe(false);

      dispatched[2]?.resolve();
      await flushing;
      expect(flushed).toBe(true);
      await Promise.all(sends);
    });

    it('keeps one flush in flight when maxInFlightRequests is 1', async () => {
      const { dispatch, dispatched } = recordingDispatch({ hold: true });
      const accumulator = createAccumulator(dispatch, { lingerMs: 50, maxInFlightRequests: 1 });

      void accumulator.append(call('a'));
      await vi.advanceTimersByTimeAsync(50);
      void accumulator.append(call('b'));
      await vi.advanceTimersByTimeAsync(500);
      expect(dispatched).toHaveLength(1);

      dispatched[0]?.resolve();
      await vi.advanceTimersByTimeAsync(0);
      expect(dispatched).toHaveLength(2);
    });

    it.each([0, -1, Number.NaN])('clamps invalid maxInFlightRequests (%s) to 1 instead of deadlocking', async (cap) => {
      const { dispatch, dispatched } = recordingDispatch({ hold: true });
      const accumulator = createAccumulator(dispatch, {
        lingerMs: 50,
        maxRequestSize: 4,
        maxInFlightRequests: cap,
      });

      const first = accumulator.append(call('aaaa'));
      const second = accumulator.append(call('bbbb'));
      await vi.advanceTimersByTimeAsync(0);
      expect(dispatched).toHaveLength(1);

      dispatched[0]?.resolve();
      await vi.advanceTimersByTimeAsync(0);
      expect(dispatched).toHaveLength(2);

      dispatched[1]?.resolve();
      await Promise.all([first, second]);
    });

    it('releases the in-flight slot and bufferMemory when a pipelined flush rejects', async () => {
      const { dispatch, dispatched, values } = recordingDispatch({ hold: true });
      const accumulator = createAccumulator(dispatch, {
        lingerMs: 50,
        maxRequestSize: 4,
        bufferMemory: 8,
        maxInFlightRequests: 2,
      });
      const boom = new KafkaNonRetriableError('broker error');

      const first = accumulator.append(call('aaaa'));
      const second = accumulator.append(call('bbbb'));
      const third = accumulator.append(call('cccc'));
      await vi.advanceTimersByTimeAsync(0);
      expect(dispatched).toHaveLength(2);

      // eslint-disable-next-line vitest/valid-expect -- attach matcher before rejecting the held request
      const firstRejection = expect(first).rejects.toBe(boom);
      dispatched[0]?.reject(boom);
      await firstRejection;
      await vi.advanceTimersByTimeAsync(0);

      // The failed flush freed both its in-flight slot and its 4 bytes of bufferMemory.
      expect(dispatched).toHaveLength(3);
      expect(values(2)).toEqual(['cccc']);

      dispatched[1]?.resolve();
      dispatched[2]?.resolve();
      await Promise.all([second, third]);
    });

    it('sends mixed request settings within one pipelined chunk without blocking the next chunk', async () => {
      const { dispatch, dispatched, values } = recordingDispatch({ hold: true });
      const accumulator = createAccumulator(dispatch, {
        lingerMs: 50,
        maxRequestSize: 4,
        maxInFlightRequests: 2,
      });

      const sends = [
        accumulator.append(call('aa', { acks: 1 })),
        accumulator.append(call('bb', { acks: -1 })),
        accumulator.append(call('cccc', { acks: -1 })),
      ];
      await vi.advanceTimersByTimeAsync(0);

      // Chunk 0 holds ['aa', 'bb'] (2 settings groups in 1 slot); Chunk 1 holds ['cccc'] in slot 2.
      expect(dispatched).toHaveLength(3);
      expect([0, 1, 2].map(values)).toEqual([['aa'], ['bb'], ['cccc']]);

      for (const item of dispatched) item.resolve();
      await Promise.all(sends);
    });

    it('flush() drains immediately when a size-flush microtask is already scheduled', async () => {
      const { dispatch, dispatched, values } = recordingDispatch({ hold: true });
      const accumulator = createAccumulator(dispatch, {
        lingerMs: 10_000,
        batchSize: 4,
        maxInFlightRequests: 5,
      });

      const send = accumulator.append(call('abcd'));
      // sizeFlushScheduled is true now; flush() drains synchronously before the microtask runs.
      const flushing = accumulator.flush();
      expect(dispatched).toHaveLength(1);
      expect(values(0)).toEqual(['abcd']);

      // Let the queued runSizeFlush microtask run while pending is already empty.
      await vi.advanceTimersByTimeAsync(0);
      expect(dispatched).toHaveLength(1);

      dispatched[0]?.resolve();
      await flushing;
      await expect(send).resolves.toHaveLength(1);
    });

    it('handles re-entrant append during dispatch without double-sending entries', async () => {
      const dispatchedValues: unknown[][] = [];
      const resolvers: (() => void)[] = [];
      let reentered = false;
      const accumulator = createAccumulator(
        (request) => {
          dispatchedValues.push(request.topicMessages.flatMap(({ messages }) => messages.map(({ value }) => value)));
          if (!reentered) {
            reentered = true;
            void accumulator.append(call('cccc'));
          }
          return new Promise<RecordMetadata[]>((resolve) => {
            resolvers.push(() => resolve(metadataFor(request)));
          });
        },
        { lingerMs: 50, maxRequestSize: 4, maxInFlightRequests: 5 },
      );

      const first = accumulator.append(call('aaaa'));
      const second = accumulator.append(call('bbbb'));
      await vi.advanceTimersByTimeAsync(0);
      // 'aaaa' and 'bbbb' dispatched in the first drain; re-entrant 'cccc' dispatched once on its microtask.
      expect(dispatchedValues).toEqual([['aaaa'], ['bbbb'], ['cccc']]);

      for (const resolve of resolvers) resolve();
      await Promise.all([first, second]);
    });

    describe('bufferMemory', () => {
      it('rejects a call larger than bufferMemory without dispatching it', async () => {
        const { dispatch } = recordingDispatch();
        const accumulator = createAccumulator(dispatch, { bufferMemory: 4 });

        await expect(accumulator.append(call('abcde'))).rejects.toBeInstanceOf(KafkaNonRetriableError);
        expect(dispatch).not.toHaveBeenCalled();
      });

      it('admits a waiting call once the flush in flight releases its bytes', async () => {
        const { dispatch, dispatched } = recordingDispatch({ hold: true });
        const accumulator = createAccumulator(dispatch, { lingerMs: 50, bufferMemory: 4 });

        const first = accumulator.append(call('abcd'));
        const second = accumulator.append(call('x'));
        await vi.advanceTimersByTimeAsync(50);
        expect(dispatched).toHaveLength(1);

        dispatched[0]?.resolve();
        await expect(first).resolves.toHaveLength(1);
        await vi.advanceTimersByTimeAsync(50);
        dispatched[1]?.resolve();
        await expect(second).resolves.toHaveLength(1);
      });

      it('releases bufferMemory per completed pipelined flush rather than waiting for all in-flight flushes', async () => {
        const { dispatch, dispatched, values } = recordingDispatch({ hold: true });
        const accumulator = createAccumulator(dispatch, {
          lingerMs: 50,
          maxRequestSize: 4,
          bufferMemory: 8,
          maxInFlightRequests: 5,
        });

        const first = accumulator.append(call('aaaa'));
        const second = accumulator.append(call('bbbb'));
        const third = accumulator.append(call('cccc'));
        await vi.advanceTimersByTimeAsync(0);
        expect(dispatched).toHaveLength(2);

        // Resolving only the first flush frees 4 bytes, enough to admit and flush 'cccc'.
        dispatched[0]?.resolve();
        await expect(first).resolves.toHaveLength(1);
        await vi.advanceTimersByTimeAsync(0);
        expect(dispatched).toHaveLength(3);
        expect(values(2)).toEqual(['cccc']);

        dispatched[1]?.resolve();
        dispatched[2]?.resolve();
        await Promise.all([second, third]);
      });

      it('forces pending flush through bufferMemory waiters once a busy in-flight slot opens', async () => {
        const { dispatch, dispatched, values } = recordingDispatch({ hold: true });
        const accumulator = createAccumulator(dispatch, {
          lingerMs: 10_000,
          bufferMemory: 8,
          maxInFlightRequests: 1,
        });

        // Occupy the single in-flight slot with 4 bytes.
        const first = accumulator.append(call('aaaa'));
        const flushingFirst = accumulator.flush();
        expect(dispatched).toHaveLength(1);

        // Buffer 4 more bytes (fills bufferMemory=8), then block a waiter behind it.
        const second = accumulator.append(call('bbbb'));
        const third = accumulator.append(call('c'));
        await vi.advanceTimersByTimeAsync(0);
        expect(dispatched).toHaveLength(1);

        // Finishing 'aaaa' frees the slot so 'bbbb' flushes immediately despite 10s linger, and admits 'c'.
        dispatched[0]?.resolve();
        await expect(first).resolves.toHaveLength(1);
        await vi.advanceTimersByTimeAsync(0);
        expect(dispatched).toHaveLength(2);
        expect(values(1)).toEqual(['bbbb']);

        dispatched[1]?.resolve();
        await expect(second).resolves.toHaveLength(1);
        await vi.advanceTimersByTimeAsync(0);
        expect(dispatched).toHaveLength(3);
        expect(values(2)).toEqual(['c']);

        dispatched[2]?.resolve();
        await flushingFirst;
        await expect(third).resolves.toHaveLength(1);
      });

      it('rejects a call that waits for bufferMemory longer than its timeout', async () => {
        const { dispatch } = recordingDispatch({ hold: true });
        const accumulator = createAccumulator(dispatch, { lingerMs: 10_000, bufferMemory: 4 });

        void accumulator.append(call('abcd'));
        const second = accumulator.append(call('x', { timeout: 50 }));
        // eslint-disable-next-line vitest/valid-expect -- attach the matcher before the fake timer fires
        const assertion = expect(second).rejects.toBeInstanceOf(KafkaTimeout);
        await vi.advanceTimersByTimeAsync(50);
        await assertion;
      });
    });

    describe('delivery deadline', () => {
      it('rejects the caller at its deadline while the request is in flight', async () => {
        const { dispatch, dispatched } = recordingDispatch({ hold: true });
        const accumulator = createAccumulator(dispatch, { lingerMs: 50, deliveryTimeoutMs: 500 });

        const sent = accumulator.append(call('a'));
        // eslint-disable-next-line vitest/valid-expect -- attach the matcher before the fake timer fires
        const assertion = expect(sent).rejects.toBeInstanceOf(KafkaDeliveryTimeoutError);
        await vi.advanceTimersByTimeAsync(500);
        await assertion;
        expect(dispatched[0]?.request.deadline?.reason).toBeInstanceOf(KafkaDeliveryTimeoutError);
      });

      it('holds the next flush at the maxInFlightRequests cap until a timed-out request settles', async () => {
        const { dispatch, dispatched } = recordingDispatch({ hold: true });
        const accumulator = createAccumulator(dispatch, {
          lingerMs: 50,
          deliveryTimeoutMs: 500,
          maxInFlightRequests: 1,
        });

        void accumulator.append(call('a')).catch(() => {});
        await vi.advanceTimersByTimeAsync(450);
        const later = accumulator.append(call('b'));
        // The first caller's deadline passes, but its request is still in flight.
        await vi.advanceTimersByTimeAsync(100);
        expect(dispatched).toHaveLength(1);

        dispatched[0]?.reject(new KafkaDeliveryTimeoutError(500));
        await vi.advanceTimersByTimeAsync(0);
        expect(dispatched).toHaveLength(2);
        dispatched[1]?.resolve();
        await expect(later).resolves.toHaveLength(1);
      });

      it('drops expired pending entries, releases their bufferMemory, and still sends live entries behind them', async () => {
        const { dispatch, dispatched, values } = recordingDispatch({ hold: true });
        const accumulator = createAccumulator(dispatch, {
          lingerMs: 50,
          deliveryTimeoutMs: 500,
          bufferMemory: 12,
          maxInFlightRequests: 1,
        });

        // Occupy the single in-flight slot so later entries sit in pending.
        void accumulator.append(call('aaaa')).catch(() => {});
        await vi.advanceTimersByTimeAsync(50);
        expect(dispatched).toHaveLength(1);

        const expired = accumulator.append(call('bbbb'));
        // eslint-disable-next-line vitest/valid-expect -- attach matcher before deadline timer fires
        const expiredAssertion = expect(expired).rejects.toBeInstanceOf(KafkaDeliveryTimeoutError);
        await vi.advanceTimersByTimeAsync(400);
        const live = accumulator.append(call('cccc'));
        // 'bbbb' expires at t=550 while 'cccc' is still live until t=950.
        await vi.advanceTimersByTimeAsync(150);
        await expiredAssertion;

        dispatched[0]?.resolve();
        await vi.advanceTimersByTimeAsync(0);
        expect(dispatched).toHaveLength(2);
        expect(values(1)).toEqual(['cccc']);

        // Both 'aaaa' (4B) and expired 'bbbb' (4B) released their reserved bytes, so 8B more fits in bufferMemory=12.
        const admitted = accumulator.append(call('dddddddd'));
        dispatched[1]?.resolve();
        await expect(live).resolves.toHaveLength(1);
        await vi.advanceTimersByTimeAsync(50);
        expect(dispatched).toHaveLength(3);
        dispatched[2]?.resolve();
        await expect(admitted).resolves.toHaveLength(1);
      });

      it('immediately releases bufferMemory of expired pending entries even while all in-flight slots are full', async () => {
        const { dispatch, dispatched, values } = recordingDispatch({ hold: true });
        const accumulator = createAccumulator(dispatch, {
          lingerMs: 10_000,
          deliveryTimeoutMs: 500,
          bufferMemory: 8,
          maxInFlightRequests: 1,
        });

        // Occupy the single in-flight slot with 4 bytes.
        void accumulator.append(call('aaaa')).catch(() => {});
        const firstFlush = accumulator.flush();
        expect(dispatched).toHaveLength(1);

        // Fill the remaining 4 bytes of bufferMemory with 'bbbb' (expires at t=600).
        await vi.advanceTimersByTimeAsync(100);
        const expired = accumulator.append(call('bbbb'));
        // eslint-disable-next-line vitest/valid-expect -- attach matcher before deadline timer fires
        const expiredAssertion = expect(expired).rejects.toBeInstanceOf(KafkaDeliveryTimeoutError);

        // At t=400, queue waiter 'cccc' (delivery deadline at t=900, buffer timeout at t=650).
        await vi.advanceTimersByTimeAsync(300);
        const waiter = accumulator.append(call('cccc', { timeout: 250 }));

        // At t=600, 'bbbb' expires while 'aaaa' STILL occupies the single in-flight slot.
        // Its 4 bytes must be freed immediately so 'cccc' is admitted before its t=650 buffer timeout.
        await vi.advanceTimersByTimeAsync(260);
        await expiredAssertion;

        // Finish 'aaaa' and flush 'cccc' — 'cccc' did NOT time out waiting for bufferMemory.
        dispatched[0]?.resolve();
        await vi.advanceTimersByTimeAsync(0);
        const secondFlush = accumulator.flush();
        expect(dispatched).toHaveLength(2);
        expect(values(1)).toEqual(['cccc']);
        dispatched[1]?.resolve();
        await Promise.all([firstFlush, secondFlush]);
        await expect(waiter).resolves.toHaveLength(1);
      });

      it('flush() settles cleanly when all in-flight slots are full and pending entries have expired', async () => {
        const { dispatch, dispatched } = recordingDispatch({ hold: true });
        const accumulator = createAccumulator(dispatch, {
          lingerMs: 10_000,
          deliveryTimeoutMs: 500,
          maxInFlightRequests: 1,
        });

        void accumulator.append(call('aaaa')).catch(() => {});
        const firstFlush = accumulator.flush();
        expect(dispatched).toHaveLength(1);

        const expired = accumulator.append(call('bbbb'));
        // eslint-disable-next-line vitest/valid-expect -- attach matcher before deadline timer fires
        const expiredAssertion = expect(expired).rejects.toBeInstanceOf(KafkaDeliveryTimeoutError);
        await vi.advanceTimersByTimeAsync(500);
        await expiredAssertion;

        const secondFlush = accumulator.flush();
        dispatched[0]?.resolve();
        await Promise.all([firstFlush, secondFlush]);
        // Only 'aaaa' was ever dispatched; expired 'bbbb' was dropped without hanging flush().
        expect(dispatched).toHaveLength(1);
      });

      it('stops a merged request at its earliest caller deadline', async () => {
        const { dispatch, dispatched } = recordingDispatch({ hold: true });
        const accumulator = createAccumulator(dispatch, { lingerMs: 50, deliveryTimeoutMs: 500 });

        void accumulator.append(call('a')).catch(() => {});
        await vi.advanceTimersByTimeAsync(20);
        void accumulator.append(call('b')).catch(() => {});
        await vi.advanceTimersByTimeAsync(30);
        expect(dispatch).toHaveBeenCalledOnce();

        await vi.advanceTimersByTimeAsync(449);
        expect(dispatched[0]?.request.deadline?.reason).toBeUndefined();
        await vi.advanceTimersByTimeAsync(1);
        expect(dispatched[0]?.request.deadline?.reason).toBeInstanceOf(KafkaDeliveryTimeoutError);
      });

      it('does not dispatch a call whose deadline passed while it lingered', async () => {
        const { dispatch } = recordingDispatch();
        const accumulator = createAccumulator(dispatch, { lingerMs: 10_000, deliveryTimeoutMs: 500 });

        const sent = accumulator.append(call('a'));
        // eslint-disable-next-line vitest/valid-expect -- attach the matcher before the fake timer fires
        const assertion = expect(sent).rejects.toBeInstanceOf(KafkaDeliveryTimeoutError);
        await vi.advanceTimersByTimeAsync(10_000);
        await assertion;
        expect(dispatch).not.toHaveBeenCalled();
      });

      it('passes no deadline when deliveryTimeoutMs is not positive', async () => {
        const { dispatch, dispatched } = recordingDispatch();
        const accumulator = createAccumulator(dispatch, { lingerMs: 50, deliveryTimeoutMs: 0 });

        const sent = accumulator.append(call('a'));
        await vi.advanceTimersByTimeAsync(0);
        // Only the linger timer.
        expect(vi.getTimerCount()).toBe(1);
        await vi.advanceTimersByTimeAsync(50);
        await sent;
        expect(dispatched[0]?.request.deadline).toBeUndefined();
      });
    });
  });

  describe('with lingerMs 0', () => {
    it('dispatches a lone call as is on the next microtask, with no timer', async () => {
      const { dispatch, dispatched } = recordingDispatch();
      const accumulator = createAccumulator(dispatch, { lingerMs: 0 });

      const lone = call('a', { bytes: 9 });
      const sent = accumulator.append(lone);
      expect(dispatch).not.toHaveBeenCalled();
      expect(vi.getTimerCount()).toBe(0);

      await Promise.resolve();
      expect(dispatch).toHaveBeenCalledOnce();
      expect(dispatched[0]?.request.topicMessages).toBe(lone.topicMessages);
      expect(dispatched[0]?.request.bytes).toBe(9);
      await expect(sent).resolves.toHaveLength(1);
    });

    it('merges calls made in the same turn into one request', async () => {
      const { dispatch, values } = recordingDispatch();
      const accumulator = createAccumulator(dispatch, { lingerMs: 0 });

      await Promise.all([accumulator.append(call('a')), accumulator.append(call('b'))]);

      expect(dispatch).toHaveBeenCalledOnce();
      expect(values(0)).toEqual(['a', 'b']);
    });

    it('merges only consecutive calls that share request settings, keeping call order', async () => {
      const { dispatch, dispatched, values } = recordingDispatch();
      const accumulator = createAccumulator(dispatch, { lingerMs: 0 });

      await Promise.all([
        accumulator.append(call('a', { acks: 1 })),
        accumulator.append(call('b', { acks: 1 })),
        accumulator.append(call('c')),
        accumulator.append(call('d', { acks: 1 })),
      ]);

      expect(dispatched.map(({ request }) => request.acks)).toEqual([1, -1, 1]);
      expect([0, 1, 2].map(values)).toEqual([['a', 'b'], ['c'], ['d']]);
    });

    it('dispatches every request of a turn at once, none over maxRequestSize', async () => {
      const { dispatch, values } = recordingDispatch({ hold: true });
      const accumulator = createAccumulator(dispatch, { lingerMs: 0, maxRequestSize: 10 });

      for (const value of ['abcde', 'fghij', 'klmno']) void accumulator.append(call(value));
      await Promise.resolve();

      expect([0, 1].map(values)).toEqual([['abcde', 'fghij'], ['klmno']]);
    });

    it('without mergeWhileInFlight, dispatches calls from later turns while earlier requests are in flight', async () => {
      const { dispatch } = recordingDispatch({ hold: true });
      const accumulator = createAccumulator(dispatch, { lingerMs: 0, mergeWhileInFlight: false });

      void accumulator.append(call('a'));
      await Promise.resolve();
      void accumulator.append(call('b'));
      await Promise.resolve();

      expect(dispatch).toHaveBeenCalledTimes(2);
      expect(vi.getTimerCount()).toBe(0);
    });

    it('ignores bufferMemory', async () => {
      const { dispatch } = recordingDispatch();
      const accumulator = createAccumulator(dispatch, { lingerMs: 0, bufferMemory: 1 });

      await expect(accumulator.append(call('abcd'))).resolves.toHaveLength(1);
    });

    it('rejects every caller of a request at the deadline, on one timer', async () => {
      const setTimeoutSpy = vi.spyOn(globalThis, 'setTimeout');
      const { dispatch, dispatched } = recordingDispatch({ hold: true });
      const accumulator = createAccumulator(dispatch, { lingerMs: 0, deliveryTimeoutMs: 500 });

      const sends = [accumulator.append(call('a')), accumulator.append(call('b'))];
      // Attach the matchers before the fake timer fires.
      const assertions = sends.map((sent) => expect(sent).rejects.toBeInstanceOf(KafkaDeliveryTimeoutError));
      await vi.advanceTimersByTimeAsync(500);
      await Promise.all(assertions);

      expect(dispatched).toHaveLength(1);
      expect(dispatched[0]?.request.deadline?.reason).toBeInstanceOf(KafkaDeliveryTimeoutError);
      expect(setTimeoutSpy).toHaveBeenCalledOnce();
    });

    describe('while a request is in flight', () => {
      // These depend on event-loop phases, which fake timers don't model.
      beforeEach(() => {
        vi.useRealTimers();
      });

      /** Settles in the check phase, after the I/O and timer callbacks of this loop iteration. */
      const nextCheckPhase = () => new Promise<void>((resolve) => setImmediate(resolve));
      /**
       * Runs each callback as its own macrotask (with a microtask checkpoint after each) in one
       * event-loop turn, before any `setImmediate` queued by those callbacks runs. Uses
       * `setImmediate` rather than `setTimeout(cb, 0)` so a 1 ms clock tick between scheduling
       * calls cannot split them across separate timer turns and flush early.
       */
      const runAsSeparateCallbacks = async (callbacks: (() => void)[]) => {
        for (const callback of callbacks) setImmediate(callback);
        await new Promise<void>((resolve) => setImmediate(resolve));
      };

      it('sends sequential calls on a microtask when no request is in flight', async () => {
        const setImmediateSpy = vi.spyOn(globalThis, 'setImmediate');
        const { dispatch } = recordingDispatch();
        const accumulator = createAccumulator(dispatch, { lingerMs: 0 });

        for (const value of ['a', 'b', 'c']) await accumulator.append(call(value));

        expect(dispatch).toHaveBeenCalledTimes(3);
        expect(setImmediateSpy).not.toHaveBeenCalled();
      });

      it('merges calls from separate callbacks into one request, in call order', async () => {
        const { dispatch, dispatched, values } = recordingDispatch({ hold: true });
        const accumulator = createAccumulator(dispatch, { lingerMs: 0 });

        void accumulator.append(call('a'));
        await Promise.resolve();
        expect(dispatched).toHaveLength(1);

        await runAsSeparateCallbacks(['b', 'c', 'd'].map((value) => () => void accumulator.append(call(value))));
        expect(dispatched).toHaveLength(1);

        await nextCheckPhase();
        expect(dispatched).toHaveLength(2);
        expect(values(1)).toEqual(['b', 'c', 'd']);
      });

      it('lets a call made after the response, before the deferred send, join the deferred batch', async () => {
        const { dispatch, dispatched, values } = recordingDispatch({ hold: true });
        const accumulator = createAccumulator(dispatch, { lingerMs: 0 });

        const first = accumulator.append(call('a'));
        await Promise.resolve();
        void accumulator.append(call('b'));
        dispatched[0]?.resolve();
        await first;
        void accumulator.append(call('c'));
        expect(dispatched).toHaveLength(1);

        await nextCheckPhase();
        expect(dispatched).toHaveLength(2);
        expect(values(1)).toEqual(['b', 'c']);
      });

      it('keeps senders that resume on one response on the microtask path', async () => {
        const setImmediateSpy = vi.spyOn(globalThis, 'setImmediate');
        const { dispatch, dispatched, values } = recordingDispatch({ hold: true });
        const accumulator = createAccumulator(dispatch, { lingerMs: 0 });

        const resumed = ['a', 'b'].map((value) =>
          accumulator.append(call(value)).then(() => accumulator.append(call(`next-${value}`))),
        );
        await Promise.resolve();
        dispatched[0]?.resolve();
        await vi.waitFor(() => expect(dispatched).toHaveLength(2));

        expect(values(1)).toEqual(['next-a', 'next-b']);
        expect(setImmediateSpy).not.toHaveBeenCalled();
        dispatched[1]?.resolve();
        await Promise.all(resumed);
      });

      it('splits a deferred batch on request settings and maxRequestSize', async () => {
        const { dispatch, dispatched, values } = recordingDispatch({ hold: true });
        const accumulator = createAccumulator(dispatch, { lingerMs: 0, maxRequestSize: 10 });

        void accumulator.append(call('x'));
        await Promise.resolve();
        for (const value of ['abcde', 'fghij', 'klmno']) void accumulator.append(call(value, { acks: 1 }));
        void accumulator.append(call('p'));
        await nextCheckPhase();

        expect(dispatched.slice(1).map(({ request }) => request.acks)).toEqual([1, 1, -1]);
        expect([1, 2, 3].map(values)).toEqual([['abcde', 'fghij'], ['klmno'], ['p']]);
      });

      it('flush() sends a deferred batch at once and settles with its request', async () => {
        const { dispatch, dispatched, values } = recordingDispatch({ hold: true });
        const accumulator = createAccumulator(dispatch, { lingerMs: 0 });

        void accumulator.append(call('a'));
        await Promise.resolve();
        const deferred = accumulator.append(call('b'));

        let isFlushed = false;
        const flushing = accumulator.flush().then(() => {
          isFlushed = true;
        });
        expect(values(1)).toEqual(['b']);

        await nextCheckPhase();
        expect(dispatched).toHaveLength(2);
        expect(isFlushed).toBe(false);
        dispatched[1]?.resolve();
        await flushing;
        await expect(deferred).resolves.toHaveLength(1);
      });

      it('rejects a deferred call whose deadline passes before it is sent, without sending it', async () => {
        const { dispatch, dispatched } = recordingDispatch({ hold: true });
        const accumulator = createAccumulator(dispatch, { lingerMs: 0, deliveryTimeoutMs: 500 });

        void accumulator.append(call('a')).catch(() => {});
        await Promise.resolve();
        const deferred = accumulator.append(call('b'));
        const now = performance.now();
        vi.spyOn(performance, 'now').mockReturnValue(now + 500);

        await expect(deferred).rejects.toBeInstanceOf(KafkaDeliveryTimeoutError);
        expect(dispatched).toHaveLength(1);
        dispatched[0]?.resolve();
      });

      it('rejects only the expired calls of a deferred batch and sends the rest', async () => {
        const { dispatch, dispatched, values } = recordingDispatch({ hold: true });
        const accumulator = createAccumulator(dispatch, { lingerMs: 0, deliveryTimeoutMs: 500 });
        const start = performance.now();
        const clock = vi.spyOn(performance, 'now').mockReturnValue(start);

        void accumulator.append(call('a')).catch(() => {});
        await Promise.resolve();
        const expired = accumulator.append(call('b'));
        clock.mockReturnValue(start + 300);
        // A later turn reads the clock again.
        await Promise.resolve();
        const live = accumulator.append(call('c'));
        clock.mockReturnValue(start + 500);

        await expect(expired).rejects.toBeInstanceOf(KafkaDeliveryTimeoutError);
        expect(values(1)).toEqual(['c']);
        dispatched[1]?.resolve();
        await expect(live).resolves.toHaveLength(1);
        dispatched[0]?.resolve();
      });

      it('starts the deadlines of calls made in one turn from one clock read', async () => {
        const { dispatch, dispatched } = recordingDispatch({ hold: true });
        const accumulator = createAccumulator(dispatch, { lingerMs: 0, deliveryTimeoutMs: 500 });
        const start = performance.now();
        const clock = vi.spyOn(performance, 'now').mockReturnValue(start);

        void accumulator.append(call('a')).catch(() => {});
        await Promise.resolve();
        const first = accumulator.append(call('b'));
        clock.mockReturnValue(start + 300);
        const second = accumulator.append(call('c'));
        clock.mockReturnValue(start + 500);

        await expect(first).rejects.toBeInstanceOf(KafkaDeliveryTimeoutError);
        await expect(second).rejects.toBeInstanceOf(KafkaDeliveryTimeoutError);
        expect(dispatched).toHaveLength(1);
        dispatched[0]?.resolve();
      });

      it('flush() also sends a batch opened while it waits', async () => {
        const { dispatch, dispatched, values } = recordingDispatch({ hold: true });
        const accumulator = createAccumulator(dispatch, { lingerMs: 0 });

        void accumulator.append(call('a'));
        await Promise.resolve();
        void accumulator.append(call('b'));
        let isFlushed = false;
        const flushing = accumulator.flush().then(() => {
          isFlushed = true;
        });
        // Opened while flush() waits for 'b', with 'a' still in flight, so it is deferred.
        void accumulator.append(call('c'));
        dispatched[1]?.resolve();
        await vi.waitFor(() => expect(dispatched).toHaveLength(3));

        expect(values(2)).toEqual(['c']);
        expect(isFlushed).toBe(false);
        dispatched[2]?.resolve();
        await flushing;
        dispatched[0]?.resolve();
      });
    });
  });
});

describe('producer/RecordAccumulator once idle', () => {
  const collectGarbage = forcedGarbageCollection();

  it.skipIf(!collectGarbage)(
    'does not keep dispatch reachable through the deadline timer left armed after the last send',
    async () => {
      const dispatchRef = await (async () => {
        const { dispatch } = recordingDispatch();
        const accumulator = createAccumulator(dispatch, { lingerMs: 0, deliveryTimeoutMs: 120_000 });
        await accumulator.append(call('a'));
        return new WeakRef(dispatch);
      })();

      for (let attempt = 0; attempt < 5 && dispatchRef.deref(); attempt++) {
        await new Promise((resolve) => setImmediate(resolve));
        collectGarbage!();
      }
      expect(dispatchRef.deref()).toBeUndefined();
    },
  );
});
