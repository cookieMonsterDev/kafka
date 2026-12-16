import { describe, expect, expectTypeOf, it } from 'vitest';
import { Decoder } from './decoder';
import { Encoder } from './encoder';
import {
  array,
  boolean,
  compactArray,
  compactBytes,
  compactNullableArray,
  compactNullableBytes,
  compactNullableString,
  compactSizedBytes,
  compactString,
  defineRequest,
  defineResponse,
  field,
  flexibleObject,
  float64,
  nullableFlexibleObject,
  int16,
  int32,
  int64,
  uint16,
  nullableArray,
  nullPreservingArray,
  nullableString,
  nullableStruct,
  object,
  ownedEncoderBytes,
  sizedBytes,
  string,
  taggedFields,
  uuid,
} from './schema';

describe('protocol/schema', () => {
  it('round-trips a flat object', () => {
    const shape = object([field('a', int16), field('b', boolean), field('c', string)]);
    const encoder = new Encoder();
    shape.write(encoder, { a: 7, b: true, c: 'hello' });

    expectTypeOf<ReturnType<typeof shape.read>>().toEqualTypeOf<{ a: number; b: boolean; c: string }>();

    const decoded = shape.read(new Decoder(encoder.buffer));
    expect(decoded).toEqual({ a: 7, b: true, c: 'hello' });
  });

  it('round-trips uint16', () => {
    const shape = object([field('port', uint16)]);
    const encoder = new Encoder();
    shape.write(encoder, { port: 9093 });
    expect(shape.read(new Decoder(encoder.buffer))).toEqual({ port: 9093 });
  });

  it('round-trips nested objects and arrays of objects, in field order', () => {
    const partition = object([field('partitionId', int32), field('leader', int32)]);
    const topic = object([
      field('topic', string),
      field('rack', nullableString),
      field('partitions', array(partition)),
    ]);

    const value = {
      topic: 'my-topic',
      rack: null,
      partitions: [
        { partitionId: 0, leader: 1 },
        { partitionId: 1, leader: 2 },
      ],
    };

    const encoder = new Encoder();
    topic.write(encoder, value);
    const decoded = topic.read(new Decoder(encoder.buffer));
    expect(decoded).toEqual(value);
  });

  it('round-trips an empty array and a bigint field', () => {
    const shape = object([field('offsets', array(int64)), field('count', int32)]);
    const encoder = new Encoder();
    shape.write(encoder, { offsets: [], count: 0 });
    expect(shape.read(new Decoder(encoder.buffer))).toEqual({ offsets: [], count: 0 });

    const withValues = { offsets: [1n, -2n, 9007199254740993n], count: 3 };
    const encoder2 = new Encoder();
    shape.write(encoder2, withValues);
    expect(shape.read(new Decoder(encoder2.buffer))).toEqual(withValues);
  });

  it('nullableArray writes an empty input array as wire length -1', () => {
    const empty = new Encoder();
    nullableArray(string).write(empty, []);
    expect(empty.buffer).toEqual(new Encoder().writeInt32(-1).buffer);
    expect(nullableArray(string).read(new Decoder(empty.buffer))).toEqual([]);

    const withValues = new Encoder();
    nullableArray(string).write(withValues, ['a', 'b']);
    expect(nullableArray(string).read(new Decoder(withValues.buffer))).toEqual(['a', 'b']);
  });

  it('nullPreservingArray keeps null and empty distinct', () => {
    const codec = nullPreservingArray(string);

    const nullArray = new Encoder();
    codec.write(nullArray, null);
    expect(nullArray.buffer).toEqual(new Encoder().writeInt32(-1).buffer);
    expect(codec.read(new Decoder(nullArray.buffer))).toBeNull();

    const emptyArray = new Encoder();
    codec.write(emptyArray, []);
    expect(emptyArray.buffer).toEqual(new Encoder().writeInt32(0).buffer);
    expect(codec.read(new Decoder(emptyArray.buffer))).toEqual([]);
  });

  it('throws when a non-nullable string field is null on the wire', () => {
    const encoder = new Encoder().writeString(null);
    expect(() => string.read(new Decoder(encoder.buffer))).toThrow(RangeError);
  });

  it('round-trips compact strings, including empty and null', () => {
    const hello = new Encoder();
    compactString.write(hello, 'hello');
    expect(compactString.read(new Decoder(hello.buffer))).toBe('hello');

    const empty = new Encoder();
    compactString.write(empty, '');
    expect(compactString.read(new Decoder(empty.buffer))).toBe('');

    const nullable = new Encoder();
    compactNullableString.write(nullable, null);
    expect(compactNullableString.read(new Decoder(nullable.buffer))).toBeNull();
    expect(nullable.buffer).toEqual(new Encoder().writeUVarInt(0).buffer);

    expect(() => compactString.read(new Decoder(new Encoder().writeUVarIntString(null).buffer))).toThrow(RangeError);
  });

  it('round-trips compact bytes, including empty and null', () => {
    const payload = Buffer.from([1, 2, 3]);
    const encoded = new Encoder();
    compactBytes.write(encoded, payload);
    encoded.writeInt32(42);
    const decoder = new Decoder(encoded.buffer);
    expect(compactBytes.read(decoder)).toEqual(payload);
    expect(decoder.readInt32()).toBe(42);

    const empty = new Encoder();
    compactBytes.write(empty, Buffer.alloc(0));
    expect(compactBytes.read(new Decoder(empty.buffer))).toEqual(Buffer.alloc(0));

    const nullable = new Encoder();
    compactNullableBytes.write(nullable, null);
    expect(compactNullableBytes.read(new Decoder(nullable.buffer))).toBeNull();

    expect(() => compactBytes.read(new Decoder(new Encoder().writeUVarIntBytes(null).buffer))).toThrow(RangeError);
  });

  it('ownedEncoderBytes writes the same wire bytes as a Buffer and releases the source encoder', () => {
    const payload = Buffer.from([1, 2, 3]);
    const source = new Encoder().writeBuffer(payload);
    const encoded = new Encoder();
    ownedEncoderBytes.write(encoded, source);

    expect(encoded.buffer).toEqual(new Encoder().writeBytes(payload).buffer);
    expect(() => source.buffer).toThrow(/released/);
    expect(ownedEncoderBytes.read(new Decoder(encoded.buffer)).buffer).toEqual(payload);
  });

  it.each([
    ['sizedBytes', sizedBytes, (e: Encoder, v: Buffer) => e.writeBytes(v)],
    ['compactSizedBytes', compactSizedBytes, (e: Encoder, v: Buffer) => e.writeUVarIntBytes(v)],
  ] as const)('%s writes the same wire bytes as a Buffer, in place', (_, fieldCodec, writeBytes) => {
    const payload = Buffer.from([1, 2, 3]);
    const encoded = new Encoder();
    fieldCodec.write(encoded, { size: payload.length, write: (encoder) => void encoder.writeBuffer(payload) });

    expect(encoded.buffer).toEqual(writeBytes(new Encoder(), payload).buffer);
    const read = fieldCodec.read(new Decoder(encoded.buffer));
    expect(read.size).toBe(payload.length);
    const copy = new Encoder();
    read.write(copy);
    expect(copy.buffer).toEqual(payload);
  });

  it.each([
    ['sizedBytes', sizedBytes],
    ['compactSizedBytes', compactSizedBytes],
  ] as const)('%s throws when the writer writes a different size than it declared', (_, fieldCodec) => {
    const writer = { size: 2, write: (encoder: Encoder) => void encoder.writeBuffer(Buffer.from([1, 2, 3])) };
    expect(() => fieldCodec.write(new Encoder(), writer)).toThrow(/wrote 3 bytes for a 2-byte field/);
  });

  it('round-trips compact arrays and maps a null compact array to []', () => {
    const withValues = new Encoder();
    compactArray(int32).write(withValues, [7, 8]);
    expect(compactArray(int32).read(new Decoder(withValues.buffer))).toEqual([7, 8]);

    const empty = new Encoder();
    compactArray(compactString).write(empty, []);
    expect(empty.buffer).toEqual(new Encoder().writeUVarInt(1).buffer);
    expect(compactArray(compactString).read(new Decoder(empty.buffer))).toEqual([]);

    const nullOnWire = new Encoder().writeUVarInt(0);
    expect(compactArray(int32).read(new Decoder(nullOnWire.buffer))).toEqual([]);
  });

  it('compactNullableArray preserves wire null', () => {
    const nullable = new Encoder();
    compactNullableArray(int32).write(nullable, null);
    expect(nullable.buffer).toEqual(new Encoder().writeUVarInt(0).buffer);
    expect(compactNullableArray(int32).read(new Decoder(nullable.buffer))).toBeNull();

    const empty = new Encoder();
    compactNullableArray(int32).write(empty, []);
    expect(compactNullableArray(int32).read(new Decoder(empty.buffer))).toEqual([]);
  });

  it('round-trips float64 (IEEE 754 binary64)', () => {
    for (const value of [0, -1, 1048576, 50.5]) {
      const encoded = new Encoder();
      float64.write(encoded, value);
      expect(encoded.buffer).toEqual(new Encoder().writeDouble(value).buffer);
      expect(float64.read(new Decoder(encoded.buffer))).toBe(value);
    }
  });

  it('nullableStruct encodes null as INT8 -1 and present as INT8 1 plus the body', () => {
    const shape = nullableStruct(flexibleObject([field('count', int32)]));
    const nullEncoder = new Encoder();
    shape.write(nullEncoder, null);
    expect(nullEncoder.buffer).toEqual(new Encoder().writeInt8(-1).buffer);
    expect(shape.read(new Decoder(nullEncoder.buffer))).toBeNull();

    const present = new Encoder();
    shape.write(present, { count: 3 });
    expect(present.buffer).toEqual(new Encoder().writeInt8(1).writeInt32(3).writeUVarInt(0).buffer);
    expect(shape.read(new Decoder(present.buffer))).toEqual({ count: 3 });
  });

  it('round-trips an empty tagged-fields buffer', () => {
    const encoder = new Encoder();
    taggedFields.write(encoder, null);
    expect(encoder.buffer).toEqual(Buffer.from([0]));
    expect(taggedFields.read(new Decoder(encoder.buffer))).toBeNull();
  });

  it('flexibleObject appends and skips a trailing TAG_BUFFER', () => {
    const shape = flexibleObject([field('name', compactString), field('count', int32)]);
    const encoder = new Encoder();
    shape.write(encoder, { name: 'topic', count: 2 });

    const expected = new Encoder().writeUVarIntString('topic').writeInt32(2).writeUVarInt(0);
    expect(encoder.buffer).toEqual(expected.buffer);
    expect(shape.read(new Decoder(encoder.buffer))).toEqual({ name: 'topic', count: 2 });
  });

  it('round-trips a nullable flexible struct, including null', () => {
    const cursor = nullableFlexibleObject([field('topic', compactString), field('partitionIndex', int32)]);
    const present = { topic: 'orders', partitionIndex: 3 };

    const encoded = new Encoder();
    cursor.write(encoded, present);
    expect(encoded.buffer).toEqual(
      new Encoder().writeInt8(1).writeUVarIntString('orders').writeInt32(3).writeUVarInt(0).buffer,
    );
    expect(cursor.read(new Decoder(encoded.buffer))).toEqual(present);

    const nullable = new Encoder();
    cursor.write(nullable, null);
    expect(nullable.buffer).toEqual(new Encoder().writeInt8(-1).buffer);
    expect(cursor.read(new Decoder(nullable.buffer))).toBeNull();
  });

  it('round-trips a 16-byte UUID', () => {
    const id = Buffer.from('0123456789abcdef');
    const encoded = new Encoder();
    uuid.write(encoded, id);
    expect(uuid.read(new Decoder(encoded.buffer))).toEqual(id);
    expect(() => uuid.write(new Encoder(), Buffer.from([1, 2, 3]))).toThrow(RangeError);
  });

  describe('defineRequest / defineResponse', () => {
    it('encodes synchronously without wrapping the Encoder in a Promise', () => {
      const makeRequest = defineRequest({
        apiKey: 12,
        apiVersion: 4,
        apiName: 'Heartbeat',
        schema: object([field('topicId', uuid), field('count', int32)]),
      });
      const id = Buffer.from('0123456789abcdef');

      const encoded = makeRequest({ topicId: id, count: 5 }).encode();
      expect(encoded).toBeInstanceOf(Encoder);
      if (encoded instanceof Promise) throw new Error('expected a synchronous encode');
      expect(encoded.buffer).toEqual(new Encoder().writeBuffer(id).writeInt32(5).buffer);
      encoded.release();

      expect(() => makeRequest({ topicId: Buffer.from([1, 2, 3]), count: 5 }).encode()).toThrow(RangeError);
    });

    it('decodes and defaults parse synchronously without allocating Promises', async () => {
      const schema = object([field('name', string), field('count', int32)]);
      const response = defineResponse({ schema });
      const raw = new Encoder().writeString('orders').writeInt32(3).buffer;

      const decoded = response.decode(raw);
      expect(decoded).not.toBeInstanceOf(Promise);
      if (decoded instanceof Promise) throw new Error('expected a synchronous decode');
      expect(decoded).toEqual({ name: 'orders', count: 3 });

      const parsed = response.parse(decoded);
      expect(parsed).not.toBeInstanceOf(Promise);
      expect(parsed).toBe(decoded);

      const nullName = new Encoder().writeString(null).writeInt32(3).buffer;
      expect(() => response.decode(nullName)).toThrow(RangeError);

      const syncErrorResponse = defineResponse({
        schema,
        parse: (data) => {
          if (data.count > 0) throw new RangeError('bad count');
          return data;
        },
      });
      expect(() => syncErrorResponse.parse(decoded)).toThrow('bad count');

      const asyncParseResponse = defineResponse({
        schema,
        parse: async (data) => ({ ...data, count: data.count + 1 }),
      });
      const asyncParsed = asyncParseResponse.parse(decoded);
      expect(asyncParsed).toBeInstanceOf(Promise);
      await expect(asyncParsed).resolves.toEqual({ name: 'orders', count: 4 });
    });
  });
});
