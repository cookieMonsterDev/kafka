import { describe, expect, it } from 'vitest';
import { decompressionChunkSize } from './zlib-output';

const KIB = 1024;
const MIB = 1024 * KIB;

describe('protocol/compression/zlib-output', () => {
  describe('decompressionChunkSize', () => {
    it('sizes the chunk at four times the compressed length within 64 KiB to 1 MiB', () => {
      expect(decompressionChunkSize(100)).toBe(64 * KIB);
      expect(decompressionChunkSize(100 * KIB)).toBe(400 * KIB);
      expect(decompressionChunkSize(10 * MIB)).toBe(MIB);
    });

    it('shrinks the chunk to one byte past the expected output', () => {
      expect(decompressionChunkSize(187_639, 260_504)).toBe(260_505);
    });

    it('never grows the chunk past the compressed-length estimate', () => {
      expect(decompressionChunkSize(100 * KIB, 500 * KIB)).toBe(400 * KIB);
      expect(decompressionChunkSize(100 * KIB, 0xffff_ffff)).toBe(400 * KIB);
    });

    it('keeps the 64 KiB floor for a small expected output', () => {
      expect(decompressionChunkSize(100 * KIB, 0)).toBe(64 * KIB);
      expect(decompressionChunkSize(100 * KIB, 64 * KIB - 1)).toBe(64 * KIB);
      expect(decompressionChunkSize(100 * KIB, 64 * KIB)).toBe(64 * KIB + 1);
    });
  });
});
