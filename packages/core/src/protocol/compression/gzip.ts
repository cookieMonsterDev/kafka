import { KafkaNonRetriableError } from '../../errors';
import type { CompressionCodec } from './index';
import { MAX_DECOMPRESSED_SIZE } from './limits';
import { compactZlibOutput, decompressionChunkSize } from './zlib-output';

/** Loaded on first GZIP use, so importing the client loads neither `node:zlib` nor `node:util`. */
async function importGzip() {
  const [zlib, { promisify }] = await Promise.all([import('node:zlib'), import('node:util')]);
  return { gzip: promisify(zlib.gzip), unzip: promisify(zlib.unzip) };
}

/** RFC 1952: a 10-byte header and an 8-byte trailer ending in ISIZE. */
const GZIP_MIN_MEMBER_BYTES = 18;

/**
 * ISIZE from the gzip trailer: the uncompressed size, modulo 2^32, of the last member only.
 * Concatenated members, truncation or corruption make it wrong, so callers use it as a hint.
 * Returns `undefined` for input that does not start like gzip, such as a zlib stream.
 */
export function gzipUncompressedSizeHint(buffer: Buffer): number | undefined {
  if (buffer.length < GZIP_MIN_MEMBER_BYTES || buffer[0] !== 0x1f || buffer[1] !== 0x8b) return undefined;
  return buffer.readUInt32LE(buffer.length - 4);
}

let gzipFunctions: ReturnType<typeof importGzip> | undefined;

function loadGzip(): ReturnType<typeof importGzip> {
  gzipFunctions ??= importGzip();
  return gzipFunctions;
}

export async function decompressGzip(buffer: Buffer, maxOutputLength = MAX_DECOMPRESSED_SIZE): Promise<Buffer> {
  const { unzip } = await loadGzip();
  try {
    const chunkSize = decompressionChunkSize(buffer.length, gzipUncompressedSizeHint(buffer));
    const output = await unzip(buffer, { maxOutputLength, chunkSize });
    return compactZlibOutput(output);
  } catch (e) {
    const error = e as NodeJS.ErrnoException;
    if (error.code === 'ERR_BUFFER_TOO_LARGE') {
      throw new KafkaNonRetriableError(`GZIP decompressed output exceeds ${maxOutputLength} bytes`, {
        cause: error,
      });
    }
    throw error;
  }
}

export const gzipCodec: CompressionCodec = {
  async compress(encoder, level) {
    const { gzip } = await loadGzip();
    return level == null ? gzip(encoder.buffer) : gzip(encoder.buffer, { level });
  },
  async decompress(buffer) {
    return decompressGzip(buffer);
  },
};
