import { acquireBuffer, releaseBuffer } from './buffer-pool';

const INT8_SIZE = 1;
const INT16_SIZE = 2;
const INT32_SIZE = 4;
const INT64_SIZE = 8;
const DOUBLE_SIZE = 8;
const SET_COPY_MIN_BYTES = 32;
// Kafka frame and field sizes are int32, so no encoded request can hold more bytes than this.
const MAX_ENCODED_BYTES = 0x7fffffff;

const MOST_SIGNIFICANT_BIT = 0x80; // 128
const OTHER_BITS = 0x7f; // 127
const UNSIGNED_INT32_MAX_NUMBER = 0xffffff80;
const UNSIGNED_INT64_MAX_NUMBER = 0xffffffffffffff80n;

export type ArrayElementType = 'int32' | 'number' | 'string' | 'object';
export type EncodableArrayValue = number | string | Encoder;

function encodeZigZag(value: number): number {
  return (value << 1) ^ (value >> 31);
}

/** Zigzag-encodes a 64-bit value. Always non-negative, so later 7-bit shifts need no sign handling. */
function encodeZigZag64(value: bigint): bigint {
  return (value << 1n) ^ (value >> 63n);
}

/**
 * Wire-format writer for the Kafka protocol: fixed-width ints, length-prefixed and compact
 * strings/bytes, varint/varlong, and arrays. The backing buffer doubles as it grows.
 *
 * @see https://kafka.apache.org/44/design/protocol/
 */
export class Encoder {
  static encodeZigZag = encodeZigZag;
  static encodeZigZag64 = encodeZigZag64;

  static sizeOfVarInt(value: number): number {
    let encodedValue = encodeZigZag(value);
    let bytes = 1;

    while ((encodedValue & UNSIGNED_INT32_MAX_NUMBER) !== 0) {
      bytes += 1;
      encodedValue >>>= 7;
    }

    return bytes;
  }

  static sizeOfVarLong(value: bigint): number {
    let longValue = encodeZigZag64(value);
    let bytes = 1;

    while ((longValue & UNSIGNED_INT64_MAX_NUMBER) !== 0n) {
      bytes += 1;
      longValue >>= 7n;
    }

    return bytes;
  }

  static sizeOfVarIntBytes(value: Buffer | string | null | undefined): number {
    if (value == null) {
      return Encoder.sizeOfVarInt(-1);
    }

    const size =
      typeof value === 'string'
        ? Buffer.byteLength(value)
        : ArrayBuffer.isView(value)
          ? value.byteLength
          : Buffer.byteLength(value);
    return Encoder.sizeOfVarInt(size) + size;
  }

  /**
   * Returns the smallest power of two greater than `value`, used as the backing buffer capacity.
   *
   * @throws RangeError when `value` exceeds the int32 maximum that Kafka sizes allow.
   */
  static nextPowerOfTwo(value: number): number {
    if (value > MAX_ENCODED_BYTES) {
      throw new RangeError(`Encoder size ${value} exceeds the maximum of ${MAX_ENCODED_BYTES} bytes`);
    }
    // Exponentiation, not a shift: `1 << 31` is negative in int32.
    return 2 ** (32 - Math.clz32(value));
  }

  #buf: Buffer;
  #offset: number;
  #released = false;

  constructor(initialSize = 511) {
    this.#buf = acquireBuffer(Encoder.nextPowerOfTwo(initialSize));
    this.#offset = 0;
  }

  #assertNotReleased(): void {
    if (this.#released) {
      throw new Error('Encoder used after its buffer was released');
    }
  }

  #writeBufferInternal(buffer: Uint8Array): void {
    const bufferLength = buffer.length;
    this.#ensureAvailable(bufferLength);
    const target = this.#buf;
    const offset = this.#offset;
    // Record keys and header fields are mostly short, and a byte loop beats a native call there.
    // Longer copies use `set`, which skips the per-call overhead `Buffer#copy` has on Node.js 26.
    // Re-measure the threshold on Node.js 24, 26 and Bun before changing it (see issue #307).
    if (bufferLength < SET_COPY_MIN_BYTES) {
      for (let index = 0; index < bufferLength; index++) {
        target[offset + index] = buffer[index] as number;
      }
    } else {
      target.set(buffer, offset);
    }
    this.#offset = offset + bufferLength;
  }

  #writeUtf8String(value: string, byteLength: number): void {
    this.#ensureAvailable(byteLength);
    const target = this.#buf;
    const offset = this.#offset;
    // A string's UTF-8 byte length equals its UTF-16 length iff every code unit is 7-bit ASCII,
    // where latin1 and UTF-8 bytes are identical. Short ASCII strings avoid a native call, matching
    // `#writeBufferInternal`; longer ASCII strings use latin1, which measured faster than utf8 on
    // Node.js 26 and Bun 1.4.
    if (byteLength === value.length) {
      if (byteLength < SET_COPY_MIN_BYTES) {
        for (let index = 0; index < byteLength; index++) {
          target[offset + index] = value.charCodeAt(index);
        }
      } else {
        target.write(value, offset, byteLength, 'latin1');
      }
    } else {
      target.write(value, offset, byteLength, 'utf8');
    }
    this.#offset = offset + byteLength;
  }

  #ensureAvailable(length: number): void {
    this.#assertNotReleased();
    if (this.#offset + length > this.#buf.length) {
      const newLength = Encoder.nextPowerOfTwo(this.#offset + length);
      const newBuffer = acquireBuffer(newLength);
      this.#buf.copy(newBuffer, 0, 0, this.#offset);
      releaseBuffer(this.#buf);
      this.#buf = newBuffer;
    }
  }

  get buffer(): Buffer {
    this.#assertNotReleased();
    return this.#buf.subarray(0, this.#offset);
  }

  /**
   * Returns the backing buffer to the pool. Call only once every byte has been read out (e.g.
   * after `writeEncoder`/`writeEncoderArray` copy it into another Encoder, or after handing
   * `.buffer` to something that consumes it synchronously) — any further use throws.
   */
  release(): void {
    if (this.#released) {
      return;
    }
    releaseBuffer(this.#buf);
    this.#released = true;
  }

  writeInt8(value: number): this {
    this.#ensureAvailable(INT8_SIZE);
    this.#buf.writeInt8(value, this.#offset);
    this.#offset += INT8_SIZE;
    return this;
  }

  writeInt16(value: number): this {
    this.#ensureAvailable(INT16_SIZE);
    this.#buf.writeInt16BE(value, this.#offset);
    this.#offset += INT16_SIZE;
    return this;
  }

  writeUInt16(value: number): this {
    this.#ensureAvailable(INT16_SIZE);
    this.#buf.writeUInt16BE(value, this.#offset);
    this.#offset += INT16_SIZE;
    return this;
  }

  writeInt32(value: number): this {
    this.#ensureAvailable(INT32_SIZE);
    this.#buf.writeInt32BE(value, this.#offset);
    this.#offset += INT32_SIZE;
    return this;
  }

  /** Overwrite a previously reserved int32 slot without moving the write cursor. */
  writeInt32At(offset: number, value: number): this {
    this.#assertNotReleased();
    this.#buf.writeInt32BE(value, offset);
    return this;
  }

  writeUInt32(value: number): this {
    this.#ensureAvailable(INT32_SIZE);
    this.#buf.writeUInt32BE(value, this.#offset);
    this.#offset += INT32_SIZE;
    return this;
  }

  /** Overwrite a previously reserved uint32 slot without moving the write cursor. */
  writeUInt32At(offset: number, value: number): this {
    this.#assertNotReleased();
    this.#buf.writeUInt32BE(value, offset);
    return this;
  }

  /** Accepts a `number` for convenience (e.g. `Date.now()` timestamps); offsets/ids pass `bigint`. */
  writeInt64(value: bigint | number): this {
    this.#ensureAvailable(INT64_SIZE);
    this.#buf.writeBigInt64BE(typeof value === 'bigint' ? value : BigInt(value), this.#offset);
    this.#offset += INT64_SIZE;
    return this;
  }

  writeDouble(value: number): this {
    this.#ensureAvailable(DOUBLE_SIZE);
    this.#buf.writeDoubleBE(value, this.#offset);
    this.#offset += DOUBLE_SIZE;
    return this;
  }

  writeBoolean(value: boolean): this {
    return this.writeInt8(value ? 1 : 0);
  }

  writeString(value: string | null | undefined): this {
    if (value == null) {
      return this.writeInt16(-1);
    }

    const byteLength = Buffer.byteLength(value, 'utf8');
    this.#ensureAvailable(INT16_SIZE + byteLength);
    this.writeInt16(byteLength);
    this.#writeUtf8String(value, byteLength);
    return this;
  }

  writeVarIntString(value: string | null | undefined): this {
    if (value == null) {
      return this.writeVarInt(-1);
    }

    const byteLength = Buffer.byteLength(value, 'utf8');
    this.writeVarInt(byteLength);
    this.#writeUtf8String(value, byteLength);
    return this;
  }

  writeUVarIntString(value: string | null | undefined): this {
    if (value == null) {
      return this.writeUVarInt(0);
    }

    const byteLength = Buffer.byteLength(value, 'utf8');
    this.writeUVarInt(byteLength + 1);
    this.#writeUtf8String(value, byteLength);
    return this;
  }

  writeBytes(value: Buffer | string | null | undefined): this {
    if (value == null) {
      return this.writeInt32(-1);
    }

    if (typeof value === 'string') {
      const byteLength = Buffer.byteLength(value, 'utf8');
      this.#ensureAvailable(INT32_SIZE + byteLength);
      this.writeInt32(byteLength);
      this.#writeUtf8String(value, byteLength);
    } else if (value instanceof Uint8Array) {
      this.#ensureAvailable(INT32_SIZE + value.length);
      this.writeInt32(value.length);
      this.#writeBufferInternal(value);
    } else {
      // Throw the standard Node/Bun TypeError for malformed untyped inputs.
      Buffer.byteLength(value, 'utf8');
    }

    return this;
  }

  /**
   * Writes a varint-length-prefixed byte field (`-1` for `null`/`undefined`). When `value` is a
   * string and the caller already computed its UTF-8 `byteLength` during a sizing pass, passing it
   * avoids a second UTF-8 scan; passing a wrong length produces corrupt output.
   */
  writeVarIntBytes(value: Buffer | string | null | undefined, byteLength?: number): this {
    if (value == null) {
      return this.writeVarInt(-1);
    }

    if (typeof value === 'string') {
      const length = byteLength ?? Buffer.byteLength(value, 'utf8');
      this.writeVarInt(length);
      this.#writeUtf8String(value, length);
    } else if (value instanceof Uint8Array) {
      this.writeVarInt(value.length);
      this.#writeBufferInternal(value);
    } else {
      // Throw the standard Node/Bun TypeError for malformed untyped inputs.
      Buffer.byteLength(value, 'utf8');
    }

    return this;
  }

  writeUVarIntBytes(value: Buffer | string | null | undefined): this {
    if (value == null) {
      return this.writeVarInt(0);
    }

    if (typeof value === 'string') {
      const byteLength = Buffer.byteLength(value, 'utf8');
      this.writeUVarInt(byteLength + 1);
      this.#writeUtf8String(value, byteLength);
    } else if (value instanceof Uint8Array) {
      this.writeUVarInt(value.length + 1);
      this.#writeBufferInternal(value);
    } else {
      // Throw the standard Node/Bun TypeError for malformed untyped inputs.
      Buffer.byteLength(value, 'utf8');
    }

    return this;
  }

  /**
   * Copies `value`'s bytes in. Pass `release: true` only when the caller is certain `value`
   * has no further use — its buffer goes back to the pool and any later access throws.
   */
  writeEncoder(value: Encoder, { release = false }: { release?: boolean } = {}): this {
    this.#writeBufferInternal(value.buffer);
    if (release) value.release();
    return this;
  }

  /** Same trade-off as `writeEncoder`, applied to every element of `value`. */
  writeEncoderArray(value: readonly Encoder[], { release = false }: { release?: boolean } = {}): this {
    for (const v of value) {
      this.#writeBufferInternal(v.buffer);
      if (release) v.release();
    }
    return this;
  }

  writeBuffer(value: Buffer): this {
    this.#writeBufferInternal(value);
    return this;
  }

  /** A null value is encoded as length -1 with no following bytes; empty array and null are equivalent here. */
  writeNullableArray(array: readonly EncodableArrayValue[], type?: ArrayElementType): this {
    const length = array.length !== 0 ? array.length : -1;
    return this.writeArray(array, type, length);
  }

  writeArray(array: readonly EncodableArrayValue[], type?: ArrayElementType, length?: number): this {
    const arrayLength = length == null ? array.length : length;
    this.writeInt32(arrayLength);

    if (type !== undefined) {
      switch (type) {
        case 'int32':
        case 'number':
          for (const value of array) this.writeInt32(value as number);
          break;
        case 'string':
          for (const value of array) this.writeString(value as string);
          break;
        case 'object':
          this.writeEncoderArray(array as readonly Encoder[]);
          break;
      }
    } else {
      for (const value of array) {
        switch (typeof value) {
          case 'number':
            this.writeInt32(value);
            break;
          case 'string':
            this.writeString(value);
            break;
          case 'object':
            this.writeEncoder(value);
            break;
        }
      }
    }

    return this;
  }

  writeVarIntArray(array: readonly EncodableArrayValue[], type?: ArrayElementType): this {
    if (type === 'object') {
      this.writeVarInt(array.length);
      this.writeEncoderArray(array as readonly Encoder[]);
    } else {
      const objectArray = array.filter((v): v is Encoder => typeof v === 'object');
      this.writeVarInt(objectArray.length);
      this.writeEncoderArray(objectArray);
    }
    return this;
  }

  writeUVarIntArray(array: readonly EncodableArrayValue[] | null, type?: ArrayElementType): this {
    if (type === 'object' && array !== null) {
      this.writeUVarInt(array.length + 1);
      this.writeEncoderArray(array as readonly Encoder[]);
    } else if (array === null) {
      this.writeUVarInt(0);
    } else {
      const objectArray = array.filter((v): v is Encoder => typeof v === 'object');
      this.writeUVarInt(objectArray.length + 1);
      this.writeEncoderArray(objectArray);
    }
    return this;
  }

  // Based on: https://en.wikipedia.org/wiki/LEB128 (using LEB128 format similar to VLQ), and
  // https://github.com/addthis/stream-lib/blob/master/src/main/java/com/clearspring/analytics/util/Varint.java#L106
  writeVarInt(value: number): this {
    return this.writeUVarInt(encodeZigZag(value));
  }

  writeUVarInt(value: number): this {
    this.#ensureAvailable(10);
    while ((value & UNSIGNED_INT32_MAX_NUMBER) !== 0) {
      this.#buf[this.#offset++] = (value & OTHER_BITS) | MOST_SIGNIFICANT_BIT;
      value >>>= 7;
    }
    this.#buf[this.#offset++] = value & OTHER_BITS;
    return this;
  }

  writeVarLong(value: bigint): this {
    this.#ensureAvailable(10);
    let longValue = encodeZigZag64(value);

    while ((longValue & UNSIGNED_INT64_MAX_NUMBER) !== 0n) {
      this.#buf[this.#offset++] = Number(longValue & 0x7fn) | MOST_SIGNIFICANT_BIT;
      longValue >>= 7n;
    }

    this.#buf[this.#offset++] = Number(longValue);
    return this;
  }

  // We can use the offset directly: the buffer is never re-encoded once written.
  size(): number {
    return this.#offset;
  }

  toJSON(): ReturnType<Buffer['toJSON']> {
    return this.buffer.toJSON();
  }
}
