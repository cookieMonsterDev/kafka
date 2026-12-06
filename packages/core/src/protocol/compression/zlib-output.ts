const MIN_CHUNK_BYTES = 64 * 1024;
const MAX_CHUNK_BYTES = 1024 * 1024;

/**
 * Fit typical record batches in one output chunk while bounding each zlib allocation.
 *
 * `expectedOutputBytes`, when the payload declares it, can only shrink the chunk: a wrong
 * declaration costs extra chunks, never a larger allocation. One spare byte keeps zlib from
 * allocating a second chunk when the output fills the first exactly.
 */
export function decompressionChunkSize(compressedBytes: number, expectedOutputBytes?: number): number {
  const chunkSize = Math.min(MAX_CHUNK_BYTES, Math.max(MIN_CHUNK_BYTES, compressedBytes * 4));
  if (expectedOutputBytes == null) return chunkSize;
  return Math.min(chunkSize, Math.max(MIN_CHUNK_BYTES, expectedOutputBytes + 1));
}

/** Record values are views and can otherwise pin an almost empty zlib output chunk. */
export function compactZlibOutput(output: Buffer): Buffer {
  if (output.buffer.byteLength <= output.length * 2) return output;
  const compact = Buffer.allocUnsafeSlow(output.length);
  output.copy(compact);
  return compact;
}
