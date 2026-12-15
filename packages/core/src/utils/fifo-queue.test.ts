import { describe, expect, it } from 'vitest';
import { FifoQueue } from './fifo-queue';

describe('utils/fifo-queue', () => {
  it('returns undefined when shifting from an empty queue', () => {
    const queue = new FifoQueue<number>();
    expect(queue.length).toBe(0);
    expect(queue.shift()).toBeUndefined();
    expect([...queue]).toEqual([]);
  });

  it('preserves FIFO order and tracks length across push and shift', () => {
    const queue = new FifoQueue<string>();
    queue.push('a');
    queue.push('b');
    queue.push('c');
    expect(queue.length).toBe(3);

    expect(queue.shift()).toBe('a');
    expect(queue.length).toBe(2);
    expect([...queue]).toEqual(['b', 'c']);

    queue.push('d');
    expect(queue.length).toBe(3);
    expect(queue.shift()).toBe('b');
    expect(queue.shift()).toBe('c');
    expect(queue.shift()).toBe('d');
    expect(queue.shift()).toBeUndefined();
    expect(queue.length).toBe(0);
  });

  it('handles draining large bursts past the compaction threshold', () => {
    const queue = new FifoQueue<number>();
    const count = 2_000;
    for (let i = 0; i < count; i++) queue.push(i);
    expect(queue.length).toBe(count);

    for (let i = 0; i < count; i++) {
      expect(queue.shift()).toBe(i);
    }
    expect(queue.length).toBe(0);
    expect(queue.shift()).toBeUndefined();

    // Still usable after releasing a large backing array.
    queue.push(42);
    expect(queue.length).toBe(1);
    expect(queue.shift()).toBe(42);
  });

  it('compacts cleanly under steady-state sliding-window push/shift', () => {
    const queue = new FifoQueue<number>();
    for (let i = 0; i < 100; i++) queue.push(i);

    for (let i = 100; i < 600; i++) {
      expect(queue.shift()).toBe(i - 100);
      queue.push(i);
      expect(queue.length).toBe(100);
    }

    const remaining = [...queue];
    expect(remaining).toHaveLength(100);
    expect(remaining[0]).toBe(500);
    expect(remaining[99]).toBe(599);
  });

  it('clears small and large queues', () => {
    const queue = new FifoQueue<number>();
    for (let i = 0; i < 10; i++) queue.push(i);
    queue.shift();
    queue.clear();
    expect(queue.length).toBe(0);
    expect(queue.shift()).toBeUndefined();

    for (let i = 0; i < 200; i++) queue.push(i);
    queue.clear();
    expect(queue.length).toBe(0);
    expect([...queue]).toEqual([]);
  });

  it('extracts matching items in FIFO order and preserves non-matching items after partial shifts', () => {
    const queue = new FifoQueue<number>();
    for (let i = 0; i < 10; i++) queue.push(i);
    expect(queue.shift()).toBe(0);
    expect(queue.shift()).toBe(1);

    const evens = queue.extract((n) => n % 2 === 0);
    expect(evens).toEqual([2, 4, 6, 8]);
    expect(queue.length).toBe(4);
    expect([...queue]).toEqual([3, 5, 7, 9]);

    const rest = queue.extract();
    expect(rest).toEqual([3, 5, 7, 9]);
    expect(queue.length).toBe(0);
    expect(queue.extract()).toEqual([]);
  });

  it('handles extract with all-match, no-match, and subsequent push after head === 0 extract', () => {
    const queue = new FifoQueue<number>();
    queue.push(1);
    queue.push(2);
    queue.push(3);

    const all = queue.extract();
    expect(all).toEqual([1, 2, 3]);
    expect(queue.length).toBe(0);

    // Mutating the queue after a zero-copy head === 0 extract must not mutate the returned array.
    queue.push(4);
    queue.push(5);
    expect(all).toEqual([1, 2, 3]);
    expect(queue.extract(() => false)).toEqual([]);
    expect([...queue]).toEqual([4, 5]);
    expect(queue.extract(() => true)).toEqual([4, 5]);
    expect(queue.length).toBe(0);
  });

  it('preserves order right across the 63/64/65 compaction boundary', () => {
    const queue = new FifoQueue<number>();
    for (let i = 0; i < 128; i++) queue.push(i);

    for (let i = 0; i < 63; i++) expect(queue.shift()).toBe(i);
    expect(queue.length).toBe(65);
    // 64th shift hits head === 64 with length === 128 (head * 2 >= length -> compacts).
    expect(queue.shift()).toBe(63);
    expect(queue.length).toBe(64);
    expect(queue.shift()).toBe(64);
    expect(queue.length).toBe(63);
    expect([...queue][0]).toBe(65);
    expect([...queue][62]).toBe(127);
  });
});
