import { beforeEach, describe, expect, it } from 'vitest';
import { acquireBuffer, bufferPoolStats, clearBufferPool, releaseBuffer } from './buffer-pool';

describe('protocol/buffer-pool', () => {
  beforeEach(() => {
    clearBufferPool();
  });

  it('allocates on a cold pool', () => {
    acquireBuffer(512);
    expect(bufferPoolStats()).toEqual({ acquireCount: 1, allocCount: 1, releaseCount: 0 });
  });

  // 512 KiB is the frame size of a full Produce request; 1 MiB is the largest pooled size.
  it.each([
    ['512 B', 512],
    ['512 KiB', 1 << 19],
    ['1 MiB', 1 << 20],
  ])('reuses a released %s buffer instead of allocating again', (_label, size) => {
    const first = acquireBuffer(size);
    releaseBuffer(first);
    const second = acquireBuffer(size);

    expect(second).toBe(first);
    expect(bufferPoolStats()).toEqual({ acquireCount: 2, allocCount: 1, releaseCount: 1 });
  });

  it('keeps size classes separate', () => {
    const small = acquireBuffer(512);
    releaseBuffer(small);
    acquireBuffer(1024);

    expect(bufferPoolStats()).toEqual({ acquireCount: 2, allocCount: 2, releaseCount: 1 });
  });

  it('does not pool buffers larger than the max pooled size', () => {
    const huge = acquireBuffer(1 << 21);
    releaseBuffer(huge);
    acquireBuffer(1 << 21);

    expect(bufferPoolStats()).toEqual({ acquireCount: 2, allocCount: 2, releaseCount: 1 });
  });

  it.each([
    ['256 B', 256, 32, 16],
    ['256 KiB', 1 << 18, 16, 16],
    ['512 KiB', 1 << 19, 8, 4],
    ['1 MiB', 1 << 20, 8, 4],
  ])('caps how many free %s buffers the pool retains', (_label, size, count, kept) => {
    const released: Buffer[] = [];
    for (let i = 0; i < count; i++) {
      released.push(acquireBuffer(size));
    }
    for (const buffer of released) {
      releaseBuffer(buffer);
    }

    // Only `kept` of the released buffers can have been retained, so the rest of the next
    // `count` acquisitions must fall back to a fresh allocation.
    for (let i = 0; i < count; i++) {
      acquireBuffer(size);
    }

    expect(bufferPoolStats().allocCount).toBe(count + (count - kept));
  });

  it('ignores a zero-length buffer on release', () => {
    releaseBuffer(Buffer.alloc(0));
    acquireBuffer(0);
    expect(bufferPoolStats()).toEqual({ acquireCount: 1, allocCount: 1, releaseCount: 1 });
  });
});
