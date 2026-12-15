import { execFile } from 'node:child_process';
import { dirname, join } from 'node:path';
import { fileURLToPath } from 'node:url';
import { inspect } from 'node:util';
import { describe, expect, it } from 'vitest';
import { CODEC_WORKER_MIN_BYTES, runCodecOp } from './off-thread';

const DRIVER = join(dirname(fileURLToPath(import.meta.url)), '../../../test/helpers/run-codec-ops.mjs');
const EXIT_TIMEOUT_MS = 10_000;

interface DriverRun {
  timedOut: boolean;
  code: number | null;
  stdout: string;
}

/**
 * Runs codec ops in a fresh process of the current runtime (`node` or `bun`) that never stops the
 * pool, and reports whether it exited on its own before {@link EXIT_TIMEOUT_MS}.
 */
function runDriver(scenario: string): Promise<DriverRun> {
  return new Promise((resolve) => {
    execFile(
      process.execPath,
      [DRIVER, scenario],
      { encoding: 'utf8', timeout: EXIT_TIMEOUT_MS, killSignal: 'SIGKILL' },
      (error, stdout) => {
        resolve({
          timedOut: error?.killed === true,
          code: error == null ? 0 : typeof error.code === 'number' ? error.code : null,
          stdout,
        });
      },
    );
  });
}

describe('protocol/compression/off-thread', () => {
  it('compresses and decompresses payloads below threshold inline without spawning workers', async () => {
    let workersSpawned = 0;
    const onWorker = (): void => {
      workersSpawned += 1;
    };
    process.on('worker', onWorker);
    try {
      const snappyInput = Buffer.from('small snappy payload');
      const snappyCompressed = await runCodecOp('snappy-compress', snappyInput);
      expect(await runCodecOp('snappy-decompress', snappyCompressed)).toEqual(snappyInput);

      const lz4Input = Buffer.from('small lz4 payload');
      const lz4Compressed = await runCodecOp('lz4-compress', lz4Input);
      expect(await runCodecOp('lz4-decompress', lz4Compressed)).toEqual(lz4Input);

      // Exact boundary: CODEC_WORKER_MIN_BYTES - 1 stays inline and settles synchronously once loaded.
      const boundaryInput = Buffer.alloc(CODEC_WORKER_MIN_BYTES - 1, 'b');
      const inlinePending = runCodecOp('snappy-compress', boundaryInput);
      expect(inspect(inlinePending)).not.toContain('pending');
      const boundaryCompressed = await inlinePending;
      expect(await runCodecOp('snappy-decompress', boundaryCompressed)).toEqual(boundaryInput);

      expect(workersSpawned).toBe(0);
    } finally {
      process.off('worker', onWorker);
    }
  });

  it('spawns workers for payloads >= threshold and does not retain an oversized slab on the main thread', async () => {
    let workersSpawned = 0;
    const onWorker = (): void => {
      workersSpawned += 1;
    };
    process.on('worker', onWorker);
    try {
      const input = Buffer.alloc(CODEC_WORKER_MIN_BYTES, 's');
      const pending = runCodecOp('snappy-compress', input);
      expect(inspect(pending)).toContain('pending');
      const compressed = await pending;
      expect(workersSpawned).toBeGreaterThan(0);
      // Compressed output is much smaller than Node's 64 KiB Buffer slab; ensure no slab is pinned.
      expect(compressed.length).toBeLessThan(1024);
      expect(compressed.buffer.byteLength).toBe(compressed.byteLength);

      // Even though `compressed` is < 8 KiB on the wire, its declared Snappy length is 8 KiB -> off-thread.
      const decompressPending = runCodecOp('snappy-decompress', compressed);
      expect(inspect(decompressPending)).toContain('pending');
      expect(await decompressPending).toEqual(input);
    } finally {
      process.off('worker', onWorker);
    }
  });

  it('compresses and decompresses lz4 payloads >= threshold off the calling tick', async () => {
    // Deterministic high-entropy payload so the compressed LZ4 frame stays >= 2 KiB and decompresses off-thread too.
    const input = Buffer.allocUnsafe(CODEC_WORKER_MIN_BYTES);
    let state = 0x12345678;
    for (let i = 0; i < input.length; i++) {
      state = (Math.imul(state, 1_664_525) + 1_013_904_223) >>> 0;
      input[i] = state >>> 24;
    }
    const pending = runCodecOp('lz4-compress', input);
    expect(inspect(pending)).toContain('pending');
    const compressed = await pending;
    expect(compressed.buffer.byteLength).toBe(compressed.byteLength);
    const decompressPending = runCodecOp('lz4-decompress', compressed);
    expect(inspect(decompressPending)).toContain('pending');
    const roundTrip = await decompressPending;
    expect(roundTrip).toEqual(input);
  });

  it('offloads LZ4 frames with a declared Content Size >= threshold even when compressed input is small', async () => {
    // Construct a minimal LZ4 Frame header with FLG C.Size bit set (0x08) declaring 16 KiB output.
    const lz4WithLargeContentSize = Buffer.alloc(19);
    lz4WithLargeContentSize.set([0x04, 0x22, 0x4d, 0x18, 0x68, 0x40], 0);
    lz4WithLargeContentSize.writeBigUInt64LE(16_384n, 6);
    const pending = runCodecOp('lz4-decompress', lz4WithLargeContentSize, 1024);
    expect(inspect(pending)).toContain('pending');
    await expect(pending).rejects.toThrow(/exceeds 1024 bytes/);
  });

  it('preserves payload isolation when concurrent worker jobs queue past the compaction threshold', async () => {
    const inputs = Array.from({ length: 80 }, (_, i) => Buffer.alloc(CODEC_WORKER_MIN_BYTES + i, 33 + (i % 90)));
    const compressed = await Promise.all(
      inputs.map((input, i) => runCodecOp(i % 2 === 0 ? 'snappy-compress' : 'lz4-compress', input)),
    );
    const roundTripped = await Promise.all(
      compressed.map((buf, i) => runCodecOp(i % 2 === 0 ? 'snappy-decompress' : 'lz4-decompress', buf)),
    );
    expect(roundTripped).toEqual(inputs);
  });

  it.each(['single', 'round-trip', 'concurrent', 'rejected'])(
    'lets the process exit while workers are idle (%s)',
    async (scenario) => {
      const run = await runDriver(scenario);

      expect(run.timedOut).toBe(false);
      expect(run.code).toBe(0);
      expect(JSON.parse(run.stdout)).toEqual({ ok: true, scenario });
    },
    EXIT_TIMEOUT_MS + 5_000,
  );
});
