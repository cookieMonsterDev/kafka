const MIN_CHUNK_BYTES = 64 * 1024;
const MAX_CHUNK_BYTES = 1024 * 1024;

/** Fit typical record batches in one output chunk while bounding each zlib allocation. */
export function decompressionChunkSize(compressedBytes: number): number {
  return Math.min(MAX_CHUNK_BYTES, Math.max(MIN_CHUNK_BYTES, compressedBytes * 4));
}

/** Record values are views and can otherwise pin an almost empty zlib output chunk. */
export function compactZlibOutput(output: Buffer): Buffer {
  if (output.buffer.byteLength <= output.length * 2) return output;
  const compact = Buffer.allocUnsafeSlow(output.length);
  output.copy(compact);
  return compact;
}
