import { afterEach, describe, expect, it, vi } from 'vitest';
import type { TopicOffsets, TopicPartition } from '../types';
import { CommitCoalescer, type PendingPartitionCommit } from './commit-coalescer';

describe('consumer/offset-manager/commit-coalescer', () => {
  afterEach(() => {
    vi.useRealTimers();
  });

  it('coalesces calls within lingerMs into one send with the highest offset per partition', async () => {
    vi.useFakeTimers();
    const sent: TopicOffsets[][] = [];
    const coalescer = new CommitCoalescer({
      lingerMs: 25,
      send: async (resolveTopics) => {
        sent.push(resolveTopics());
      },
    });

    const p1 = coalescer.enqueue({
      topics: [{ topic: 'orders', partitions: [{ partition: 0, offset: 5n, metadata: 'm5' }] }],
    });
    const p2 = coalescer.enqueue({
      topics: [
        { topic: 'orders', partitions: [{ partition: 0, offset: 12n, metadata: 'm12' }] },
        { topic: 'payments', partitions: [{ partition: 1, offset: 3n, metadata: null }] },
      ],
    });
    // Out-of-order lower offset for orders:0 must not overwrite the higher offset.
    const p3 = coalescer.enqueue({
      topics: [{ topic: 'orders', partitions: [{ partition: 0, offset: 8n, metadata: 'm8' }] }],
    });

    expect(sent).toHaveLength(0);
    await vi.advanceTimersByTimeAsync(24);
    expect(sent).toHaveLength(0);

    await vi.advanceTimersByTimeAsync(1);
    await Promise.all([p1, p2, p3]);

    expect(sent).toEqual([
      [
        { topic: 'orders', partitions: [{ partition: 0, offset: 12n, metadata: 'm12' }] },
        { topic: 'payments', partitions: [{ partition: 1, offset: 3n, metadata: null }] },
      ],
    ]);
  });

  it('updates metadata on equal offset and omits metadata when callers did not provide it', async () => {
    vi.useFakeTimers();
    const sent: TopicOffsets[][] = [];
    const coalescer = new CommitCoalescer({
      lingerMs: 10,
      send: async (resolveTopics) => {
        sent.push(resolveTopics());
      },
    });

    const p1 = coalescer.enqueue({
      topics: [
        { topic: 't1', partitions: [{ partition: 0, offset: 10n, metadata: 'first' }] },
        { topic: 't2', partitions: [{ partition: 0, offset: 4n }] },
      ],
    });
    const p2 = coalescer.enqueue({
      topics: [{ topic: 't1', partitions: [{ partition: 0, offset: 10n, metadata: 'second' }] }],
    });

    await vi.advanceTimersByTimeAsync(10);
    await Promise.all([p1, p2]);

    expect(sent).toEqual([
      [
        { topic: 't1', partitions: [{ partition: 0, offset: 10n, metadata: 'second' }] },
        { topic: 't2', partitions: [{ partition: 0, offset: 4n }] },
      ],
    ]);
  });

  it('rejects every caller in the batch with the same error when send fails', async () => {
    vi.useFakeTimers();
    const failure = new Error('coordinator down');
    const coalescer = new CommitCoalescer({
      lingerMs: 15,
      send: async () => {
        throw failure;
      },
    });

    const p1 = coalescer.enqueue({ topics: [{ topic: 't', partitions: [{ partition: 0, offset: 1n }] }] });
    const p2 = coalescer.enqueue({ topics: [{ topic: 't', partitions: [{ partition: 1, offset: 2n }] }] });

    const settled = Promise.allSettled([p1, p2]);
    await vi.advanceTimersByTimeAsync(15);

    expect(await settled).toEqual([
      { status: 'rejected', reason: failure },
      { status: 'rejected', reason: failure },
    ]);
  });

  it('serializes flushes and coalesces calls arriving while a flush is in flight', async () => {
    vi.useFakeTimers();
    const sent: TopicOffsets[][] = [];
    let releaseFirst!: () => void;
    const send = vi
      .fn<(resolveTopics: () => TopicOffsets[]) => Promise<void>>()
      .mockImplementationOnce(async (resolveTopics) => {
        sent.push(resolveTopics());
        await new Promise<void>((resolve) => {
          releaseFirst = resolve;
        });
      })
      .mockImplementationOnce(async (resolveTopics) => {
        sent.push(resolveTopics());
      });

    const coalescer = new CommitCoalescer({ lingerMs: 20, send });

    const first = coalescer.enqueue({ topics: [{ topic: 't', partitions: [{ partition: 0, offset: 1n }] }] });
    await vi.advanceTimersByTimeAsync(20);
    expect(send).toHaveBeenCalledTimes(1);

    // While batch 1 is in flight, enqueue two calls and let the linger timer expire before batch 1 settles.
    const second = coalescer.enqueue({ topics: [{ topic: 't', partitions: [{ partition: 0, offset: 2n }] }] });
    await vi.advanceTimersByTimeAsync(20);
    // Batch 2 must not overlap batch 1.
    expect(send).toHaveBeenCalledTimes(1);

    // Another call arriving before batch 1 completes merges into batch 2.
    const third = coalescer.enqueue({ topics: [{ topic: 't', partitions: [{ partition: 0, offset: 3n }] }] });

    releaseFirst();
    await Promise.all([first, second, third]);

    expect(send).toHaveBeenCalledTimes(2);
    expect(sent).toEqual([
      [{ topic: 't', partitions: [{ partition: 0, offset: 1n }] }],
      [{ topic: 't', partitions: [{ partition: 0, offset: 3n }] }],
    ]);
  });

  it('waits out the remaining linger window for batch 2 if batch 1 finishes early', async () => {
    vi.useFakeTimers();
    let releaseFirst!: () => void;
    const send = vi
      .fn<(resolveTopics: () => TopicOffsets[]) => Promise<void>>()
      .mockImplementationOnce(
        () =>
          new Promise<void>((resolve) => {
            releaseFirst = resolve;
          }),
      )
      .mockResolvedValueOnce(undefined);

    const coalescer = new CommitCoalescer({ lingerMs: 50, send });

    const first = coalescer.enqueue({ topics: [{ topic: 't', partitions: [{ partition: 0, offset: 1n }] }] });
    await vi.advanceTimersByTimeAsync(50);
    expect(send).toHaveBeenCalledTimes(1);

    const second = coalescer.enqueue({ topics: [{ topic: 't', partitions: [{ partition: 0, offset: 2n }] }] });
    await vi.advanceTimersByTimeAsync(10);
    releaseFirst();
    await first;

    // 40ms of batch 2's linger window still remain.
    expect(send).toHaveBeenCalledTimes(1);
    await vi.advanceTimersByTimeAsync(39);
    expect(send).toHaveBeenCalledTimes(1);

    await vi.advanceTimersByTimeAsync(1);
    await second;
    expect(send).toHaveBeenCalledTimes(2);
  });

  it('flush() sends pending commits immediately, drains queued work behind an in-flight flush, and never throws', async () => {
    vi.useFakeTimers();
    const failure = new Error('flush failed');
    let releaseFirst!: () => void;
    const send = vi
      .fn<(resolveTopics: () => TopicOffsets[]) => Promise<void>>()
      .mockImplementationOnce(
        () =>
          new Promise<void>((resolve) => {
            releaseFirst = resolve;
          }),
      )
      .mockRejectedValueOnce(failure);

    const coalescer = new CommitCoalescer({ lingerMs: 10_000, send });

    const first = coalescer.enqueue({ topics: [{ topic: 't', partitions: [{ partition: 0, offset: 1n }] }] });
    const firstFlush = coalescer.flush();
    expect(send).toHaveBeenCalledTimes(1);

    const second = coalescer.enqueue({ topics: [{ topic: 't', partitions: [{ partition: 0, offset: 2n }] }] });
    const secondError = second.catch((error: unknown) => error);
    const secondFlush = coalescer.flush();

    releaseFirst();
    await expect(first).resolves.toBeUndefined();
    await expect(firstFlush).resolves.toBeUndefined();
    await expect(secondFlush).resolves.toBeUndefined();
    expect(await secondError).toBe(failure);
    expect(send).toHaveBeenCalledTimes(2);
  });

  it('enqueue with immediate: true flushes right away without waiting for lingerMs', async () => {
    vi.useFakeTimers();
    const sent: TopicOffsets[][] = [];
    const coalescer = new CommitCoalescer({
      lingerMs: 10_000,
      send: async (resolveTopics) => {
        sent.push(resolveTopics());
      },
    });

    const p1 = coalescer.enqueue({ topics: [{ topic: 't', partitions: [{ partition: 0, offset: 1n }] }] });
    const p2 = coalescer.enqueue(
      { topics: [{ topic: 't', partitions: [{ partition: 0, offset: 2n }] }] },
      { immediate: true },
    );

    await Promise.all([p1, p2]);
    expect(sent).toEqual([[{ topic: 't', partitions: [{ partition: 0, offset: 2n }] }]]);
  });

  it('pruneRevoked() drops revoked partitions, keeps owned ones, and resolves immediately when none remain', async () => {
    vi.useFakeTimers();
    const owned = new Set(['t:0', 't:1']);
    const dropped: TopicPartition[][] = [];
    const sent: TopicOffsets[][] = [];
    const coalescer = new CommitCoalescer({
      lingerMs: 50,
      isOwned: (entry) => owned.has(`${entry.topic}:${entry.partition}`),
      onDrop: (partitions) => dropped.push([...partitions]),
      send: async (resolveTopics) => {
        sent.push(resolveTopics());
      },
    });

    const p0 = coalescer.enqueue({ topics: [{ topic: 't', partitions: [{ partition: 0, offset: 5n }] }] });
    const p1 = coalescer.enqueue({ topics: [{ topic: 't', partitions: [{ partition: 1, offset: 9n }] }] });

    owned.delete('t:0');
    coalescer.pruneRevoked();

    await vi.advanceTimersByTimeAsync(50);
    await Promise.all([p0, p1]);

    expect(dropped).toEqual([[{ topic: 't', partition: 0 }]]);
    expect(sent).toEqual([[{ topic: 't', partitions: [{ partition: 1, offset: 9n }] }]]);

    // When every pending partition is revoked/lost, resolve immediately without waiting for lingerMs or calling send.
    const pOnly = coalescer.enqueue({ topics: [{ topic: 't', partitions: [{ partition: 1, offset: 10n }] }] });
    owned.delete('t:1');
    coalescer.pruneRevoked();

    await expect(pOnly).resolves.toBeUndefined();
    expect(sent).toHaveLength(1);
    expect(dropped).toEqual([[{ topic: 't', partition: 0 }], [{ topic: 't', partition: 1 }]]);
    expect(vi.getTimerCount()).toBe(0);
  });

  it('drops stale pre-revocation offsets after a partition is revoked and re-assigned', async () => {
    vi.useFakeTimers();
    let seq = 1;
    const ownedTerm = new Map<string, number>([['t:0', 1]]);
    const sent: TopicOffsets[][] = [];
    const coalescer = new CommitCoalescer({
      lingerMs: 50,
      currentAssignmentSeq: () => seq,
      isOwned: (entry: PendingPartitionCommit) => {
        const term = ownedTerm.get(`${entry.topic}:${entry.partition}`);
        return term !== undefined && term <= entry.enqueuedSeq;
      },
      send: async (resolveTopics) => {
        sent.push(resolveTopics());
      },
    });

    // Enqueued during term 1 with offset 100.
    const stale = coalescer.enqueue({ topics: [{ topic: 't', partitions: [{ partition: 0, offset: 100n }] }] });

    // Revoked at seq 2, then re-assigned at seq 3.
    seq = 2;
    ownedTerm.delete('t:0');
    coalescer.pruneRevoked();
    await expect(stale).resolves.toBeUndefined();

    seq = 3;
    ownedTerm.set('t:0', 3);
    const fresh = coalescer.enqueue({ topics: [{ topic: 't', partitions: [{ partition: 0, offset: 40n }] }] });

    await vi.advanceTimersByTimeAsync(50);
    await fresh;

    expect(sent).toEqual([[{ topic: 't', partitions: [{ partition: 0, offset: 40n }] }]]);
  });

  it('re-filters revoked partitions across retries inside send without reporting duplicates to onDrop', async () => {
    vi.useFakeTimers();
    const owned = new Set(['t:0', 't:1']);
    const dropped: TopicPartition[][] = [];
    const attempts: TopicOffsets[][] = [];
    const coalescer = new CommitCoalescer({
      lingerMs: 10,
      isOwned: (entry) => owned.has(`${entry.topic}:${entry.partition}`),
      onDrop: (partitions) => dropped.push([...partitions]),
      send: async (resolveTopics) => {
        const first = resolveTopics();
        attempts.push(first);
        // Simulate t:0 being revoked before retry attempt 2.
        owned.delete('t:0');
        const second = resolveTopics();
        attempts.push(second);
      },
    });

    const p = coalescer.enqueue({
      topics: [
        {
          topic: 't',
          partitions: [
            { partition: 0, offset: 1n },
            { partition: 1, offset: 2n },
          ],
        },
      ],
    });

    await vi.advanceTimersByTimeAsync(10);
    await p;

    expect(attempts).toEqual([
      [
        {
          topic: 't',
          partitions: [
            { partition: 0, offset: 1n },
            { partition: 1, offset: 2n },
          ],
        },
      ],
      [{ topic: 't', partitions: [{ partition: 1, offset: 2n }] }],
    ]);
    expect(dropped).toEqual([[{ topic: 't', partition: 0 }]]);
  });

  it('resolves immediately for empty topics without scheduling a timer or calling send', async () => {
    vi.useFakeTimers();
    const send = vi.fn(async () => undefined);
    const coalescer = new CommitCoalescer({ lingerMs: 50, send });

    await expect(coalescer.enqueue({ topics: [] })).resolves.toBeUndefined();
    await expect(coalescer.enqueue({ topics: [{ topic: 't', partitions: [] }] })).resolves.toBeUndefined();
    expect(vi.getTimerCount()).toBe(0);
    expect(send).not.toHaveBeenCalled();
  });

  it('clamps lingerMs above INT_32_MAX_VALUE without firing immediately', async () => {
    vi.useFakeTimers();
    const send = vi.fn(async () => undefined);
    const coalescer = new CommitCoalescer({ lingerMs: 3_000_000_000, send });

    const p = coalescer.enqueue({ topics: [{ topic: 't', partitions: [{ partition: 0, offset: 1n }] }] });
    await vi.advanceTimersByTimeAsync(1_000);
    expect(send).not.toHaveBeenCalled();

    await coalescer.flush();
    await p;
    expect(send).toHaveBeenCalledTimes(1);
  });

  it('flush() acts as a barrier and does not wait for batches enqueued after flush() was called', async () => {
    vi.useFakeTimers();
    let releaseFirst!: () => void;
    let releaseSecond!: () => void;
    const send = vi
      .fn<(resolveTopics: () => TopicOffsets[]) => Promise<void>>()
      .mockImplementationOnce(
        () =>
          new Promise<void>((resolve) => {
            releaseFirst = resolve;
          }),
      )
      .mockImplementationOnce(
        () =>
          new Promise<void>((resolve) => {
            releaseSecond = resolve;
          }),
      );

    const coalescer = new CommitCoalescer({ lingerMs: 50, send });

    const first = coalescer.enqueue({ topics: [{ topic: 't', partitions: [{ partition: 0, offset: 1n }] }] });
    const flushPromise = coalescer.flush();
    expect(send).toHaveBeenCalledTimes(1);

    // Enqueued AFTER flush() was called; flushPromise must not wait for this later batch.
    const later = coalescer.enqueue({ topics: [{ topic: 't', partitions: [{ partition: 0, offset: 2n }] }] });

    releaseFirst();
    await first;
    await flushPromise;

    // The later batch is still waiting out its linger window.
    expect(send).toHaveBeenCalledTimes(1);
    await vi.advanceTimersByTimeAsync(50);
    expect(send).toHaveBeenCalledTimes(2);

    releaseSecond();
    await later;
  });

  it('rejects all waiters and keeps flush() non-throwing if isOwned throws synchronously', async () => {
    vi.useFakeTimers();
    const boom = new Error('ownership check failed');
    const coalescer = new CommitCoalescer({
      lingerMs: 10,
      isOwned: () => {
        throw boom;
      },
      send: vi.fn(async () => undefined),
    });

    const p1 = coalescer.enqueue({ topics: [{ topic: 't', partitions: [{ partition: 0, offset: 1n }] }] });
    const p2 = coalescer.enqueue({ topics: [{ topic: 't', partitions: [{ partition: 1, offset: 2n }] }] });
    const settled = Promise.allSettled([p1, p2]);

    await expect(coalescer.flush()).resolves.toBeUndefined();
    expect(await settled).toEqual([
      { status: 'rejected', reason: boom },
      { status: 'rejected', reason: boom },
    ]);
  });

  it('swallows a throwing onDrop callback during pruneRevoked and send', async () => {
    vi.useFakeTimers();
    const owned = new Set(['t:0', 't:1']);
    const sent: TopicOffsets[][] = [];
    const coalescer = new CommitCoalescer({
      lingerMs: 20,
      isOwned: (entry) => owned.has(`${entry.topic}:${entry.partition}`),
      onDrop: () => {
        throw new Error('logger boom');
      },
      send: async (resolveTopics) => {
        sent.push(resolveTopics());
      },
    });

    const p0 = coalescer.enqueue({ topics: [{ topic: 't', partitions: [{ partition: 0, offset: 1n }] }] });
    const p1 = coalescer.enqueue({ topics: [{ topic: 't', partitions: [{ partition: 1, offset: 2n }] }] });

    owned.delete('t:0');
    expect(() => coalescer.pruneRevoked()).not.toThrow();

    await vi.advanceTimersByTimeAsync(20);
    await Promise.all([p0, p1]);
    expect(sent).toEqual([[{ topic: 't', partitions: [{ partition: 1, offset: 2n }] }]]);
  });
});
