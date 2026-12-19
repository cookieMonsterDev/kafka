import { randomBytes } from 'node:crypto';
import { deflateSync, gzipSync } from 'node:zlib';
import { describe, expect, it } from 'vitest';
import { KafkaNonRetriableError } from '../../errors';
import { Encoder } from '../encoder';
import { gzipCodec, decompressGzip, gzipUncompressedSizeHint } from './gzip';

/** Half random, half repeated: compresses about 2:1, so ISIZE is under the 4x compressed-length chunk. */
function batchLikeBytes(length: number): Buffer {
  return Buffer.concat([randomBytes(length / 2), Buffer.alloc(length / 2, 'k')]);
}

describe('protocol/compression/gzip', () => {
  it('round-trips arbitrary bytes', async () => {
    const encoder = new Encoder().writeString('hello kafka').writeInt32(42);
    const compressed = await gzipCodec.compress(encoder);
    const decompressed = await gzipCodec.decompress(compressed);
    expect(decompressed).toEqual(encoder.buffer);
  });

  it('actually compresses (output looks like gzip, not raw passthrough)', async () => {
    const encoder = new Encoder().writeBuffer(Buffer.alloc(1024, 'a'));
    const compressed = await gzipCodec.compress(encoder);
    expect(compressed[0]).toBe(0x1f);
    expect(compressed[1]).toBe(0x8b);
  });

  it('rejects decompressed output that exceeds the size cap', async () => {
    const encoder = new Encoder().writeBuffer(Buffer.alloc(64, 'a'));
    const compressed = await gzipCodec.compress(encoder);
    await expect(decompressGzip(compressed, 1)).rejects.toBeInstanceOf(KafkaNonRetriableError);
  });

  it('does not retain a full zlib chunk for a small output', async () => {
    const encoder = new Encoder().writeBuffer(Buffer.alloc(1024, 'a'));
    const output = await gzipCodec.decompress(await gzipCodec.compress(encoder));
    expect(output).toEqual(encoder.buffer);
    expect(output.buffer.byteLength).toBeLessThanOrEqual(output.length * 2);
  });

  it('propagates zlib errors that are not a size-cap violation', async () => {
    await expect(decompressGzip(Buffer.from('not gzip'))).rejects.toThrow();
    await expect(decompressGzip(Buffer.from('not gzip'))).rejects.not.toBeInstanceOf(KafkaNonRetriableError);
  });

  it('honors compressionLevel: level 1 produces a larger output than level 9 for compressible data', async () => {
    // A single repeated token compresses to the same minimal size at every level on newer DEFLATE
    // encoders (such as Bun 1.5's), so use structured data with recurring-but-varied matches.
    const payload = Array.from({ length: 8000 }, (_, i) => `record-${i % 37}-value-${(i * 7) % 53}`).join(',');
    const encoder = new Encoder().writeBuffer(Buffer.from(payload));
    const fast = await gzipCodec.compress(encoder, 1);
    const best = await gzipCodec.compress(encoder, 9);

    expect(fast.length).toBeGreaterThan(best.length);
    expect(await gzipCodec.decompress(fast)).toEqual(encoder.buffer);
    expect(await gzipCodec.decompress(best)).toEqual(encoder.buffer);
  });

  it('omits the level option entirely when compressionLevel is not set', async () => {
    const encoder = new Encoder().writeString('hello kafka');
    // No level passed - falls back to zlib's own default, still round-trips correctly.
    const compressed = await gzipCodec.compress(encoder, undefined);
    expect(await gzipCodec.decompress(compressed)).toEqual(encoder.buffer);
  });

  describe('output sizing', () => {
    it('reads ISIZE from the gzip trailer', () => {
      expect(gzipUncompressedSizeHint(gzipSync(Buffer.alloc(260_504)))).toBe(260_504);
    });

    it('returns no hint for zlib-wrapped, short or non-gzip input', () => {
      expect(gzipUncompressedSizeHint(deflateSync(Buffer.alloc(1024)))).toBeUndefined();
      expect(gzipUncompressedSizeHint(Buffer.from([0x1f, 0x8b, 0x08]))).toBeUndefined();
      expect(gzipUncompressedSizeHint(Buffer.alloc(32))).toBeUndefined();
    });

    it('decompresses into one chunk sized from ISIZE, with no compaction copy', async () => {
      const raw = batchLikeBytes(260_504);
      const output = await decompressGzip(gzipSync(raw));
      expect(output).toEqual(raw);
      // The compressed-length estimate alone allocates about 520 KB and then copies.
      // Node and Bun 1.4 keep the one-byte spare (`raw.length + 1`); Bun 1.5 returns exact `raw.length`.
      expect(output.buffer.byteLength).toBeGreaterThanOrEqual(raw.length);
      expect(output.buffer.byteLength).toBeLessThanOrEqual(raw.length + 1);
    });

    it('decompresses concatenated members whose last member is small', async () => {
      const head = batchLikeBytes(300_000);
      const tail = Buffer.from('tail');
      const compressed = Buffer.concat([gzipSync(head), gzipSync(tail)]);
      expect(gzipUncompressedSizeHint(compressed)).toBe(tail.length);
      expect(await decompressGzip(compressed)).toEqual(Buffer.concat([head, tail]));
    });

    it('decompresses zlib-wrapped input', async () => {
      const raw = batchLikeBytes(100_000);
      expect(await decompressGzip(deflateSync(raw))).toEqual(raw);
    });

    it('rejects a stream whose ISIZE does not match its content', async () => {
      const compressed = gzipSync(batchLikeBytes(100_000));
      compressed.writeUInt32LE(0xffff_ffff, compressed.length - 4);
      await expect(decompressGzip(compressed)).rejects.toThrow();
      await expect(decompressGzip(compressed)).rejects.not.toBeInstanceOf(KafkaNonRetriableError);
    });

    it('rejects a truncated stream', async () => {
      const compressed = gzipSync(batchLikeBytes(100_000));
      const truncated = compressed.subarray(0, compressed.length - 1000);
      await expect(decompressGzip(truncated)).rejects.toThrow();
      await expect(decompressGzip(truncated)).rejects.not.toBeInstanceOf(KafkaNonRetriableError);
    });

    it('accepts output exactly at the size cap and rejects it one byte under', async () => {
      const raw = batchLikeBytes(200_000);
      const compressed = gzipSync(raw);
      expect(await decompressGzip(compressed, raw.length)).toEqual(raw);
      await expect(decompressGzip(compressed, raw.length - 1)).rejects.toBeInstanceOf(KafkaNonRetriableError);
    });
  });
});
