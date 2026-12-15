import { describe, expect, it, vi } from 'vitest';
import { Decoder } from '../decoder';
import { Encoder } from '../encoder';
import { TIMESTAMP_TYPES } from '../enums/timestamp-types';
import {
  createRecordDecodeCache,
  decodeRecord,
  encodeRecord,
  sizeOfRecordHeaders,
  type HeaderValue,
  type RecordBatchContext,
  type RecordHeaders,
} from './record';

// Record with a key, a value, and two headers (one single-valued, one repeated).
const V0_RECORD_FIXTURE = Buffer.from([
  0, 0, 0, 10, 107, 101, 121, 45, 48, 24, 115, 111, 109, 101, 45, 118, 97, 108, 117, 101, 45, 48, 6, 24, 104, 101, 97,
  100, 101, 114, 45, 107, 101, 121, 45, 48, 28, 104, 101, 97, 100, 101, 114, 45, 118, 97, 108, 117, 101, 45, 48, 24,
  104, 101, 97, 100, 101, 114, 45, 107, 101, 121, 45, 49, 28, 104, 101, 97, 100, 101, 114, 45, 118, 97, 108, 117, 101,
  45, 49, 24, 104, 101, 97, 100, 101, 114, 45, 107, 101, 121, 45, 49, 28, 104, 101, 97, 100, 101, 114, 45, 118, 97, 108,
  117, 101, 45, 50,
]);

// `encodeRecord()` writes its own varint length prefix (mirroring how a RecordBatch stores each
// record); `decodeRecord()` expects to be handed just the body, the way `decodeOneRecord` in
// batch.ts unwraps it via `readVarIntBytes()` before delegating.
function unwrapRecordBody(encoded: Buffer): Buffer {
  const body = new Decoder(encoded).readVarIntBytes();
  if (body === null) throw new Error('expected a non-null record body');
  return body;
}

// Reference headers array: `Object.entries` order, one entry per array element, holes skipped.
function encodeHeadersWithFlatten(headers: RecordHeaders): Buffer {
  const entries = Object.entries(headers).flatMap(([key, value]) =>
    Array.isArray(value) ? value.map((item) => ({ key, value: item })) : [{ key, value }],
  );
  const encoder = new Encoder().writeVarInt(entries.length);
  for (const entry of entries) encoder.writeVarIntString(entry.key).writeVarIntBytes(entry.value);
  return encoder.buffer;
}

function encodeReferenceRecord(headers: RecordHeaders): Buffer {
  const body = new Encoder()
    .writeInt8(0)
    .writeVarLong(0n)
    .writeVarInt(0)
    .writeVarIntBytes('k')
    .writeVarIntBytes('v')
    .writeBuffer(encodeHeadersWithFlatten(headers));
  return new Encoder().writeVarIntBytes(body.buffer).buffer;
}

function baseBatchContext(overrides: Partial<RecordBatchContext> = {}): RecordBatchContext {
  return {
    firstOffset: 0n,
    firstTimestamp: 1509827900073n,
    partitionLeaderEpoch: 0,
    inTransaction: false,
    isControlBatch: false,
    lastOffsetDelta: 0,
    producerId: -1n,
    producerEpoch: 0,
    firstSequence: 0,
    maxTimestamp: 1509827900073n,
    timestampType: TIMESTAMP_TYPES.CREATE_TIME,
    magicByte: 2,
    ...overrides,
  };
}

describe('protocol/records/record', () => {
  it('decodes a known-good fixture, including multi-value headers', () => {
    const batchContext = baseBatchContext();
    const decoded = decodeRecord(new Decoder(V0_RECORD_FIXTURE), batchContext);

    expect(decoded).toEqual({
      offset: 0n,
      magicByte: 2,
      attributes: 0,
      batchContext,
      timestamp: 1509827900073n,
      headers: {
        'header-key-0': Buffer.from('header-value-0'),
        'header-key-1': [Buffer.from('header-value-1'), Buffer.from('header-value-2')],
      },
      key: Buffer.from('key-0'),
      value: Buffer.from('some-value-0'),
      isControlRecord: false,
      byteSize: V0_RECORD_FIXTURE.length,
    });
  });

  it('uses the batch maxTimestamp when the topic uses LOG_APPEND_TIME', () => {
    const batchContext = baseBatchContext({
      maxTimestamp: 1597425188809n,
      timestampType: TIMESTAMP_TYPES.LOG_APPEND_TIME,
    });

    const decoded = decodeRecord(new Decoder(V0_RECORD_FIXTURE), batchContext);

    expect(decoded.batchContext).toEqual(batchContext);
    expect(decoded.timestamp).toEqual(batchContext.maxTimestamp);
  });

  it('propagates isControlBatch as isControlRecord', () => {
    const batchContext = baseBatchContext({ isControlBatch: true });
    const decoded = decodeRecord(new Decoder(V0_RECORD_FIXTURE), batchContext);
    expect(decoded.isControlRecord).toBe(true);
  });

  it('round-trips offsetDelta/timestampDelta, key, value and headers', () => {
    const encoded = encodeRecord({
      offsetDelta: 3,
      timestampDelta: 500n,
      key: Buffer.from('my-key'),
      value: Buffer.from('my-value'),
      headers: {
        single: 'one-value',
        repeated: ['first', 'second'],
      },
    }).buffer;

    const batchContext = baseBatchContext();
    const decoded = decodeRecord(new Decoder(unwrapRecordBody(encoded)), batchContext);

    expect(decoded.offset).toBe(0n + 3n);
    expect(decoded.timestamp).toBe(1509827900073n + 500n);
    expect(decoded.key).toEqual(Buffer.from('my-key'));
    expect(decoded.value).toEqual(Buffer.from('my-value'));
    expect(decoded.headers).toEqual({
      single: Buffer.from('one-value'),
      repeated: [Buffer.from('first'), Buffer.from('second')],
    });
  });

  it('round-trips a record with null key/value and no headers', () => {
    const encoded = encodeRecord({}).buffer;
    const decoded = decodeRecord(new Decoder(unwrapRecordBody(encoded)), baseBatchContext());

    expect(decoded.key).toBeNull();
    expect(decoded.value).toBeNull();
    expect(decoded.headers).toEqual({});
  });

  it('sizes the record body exactly (no leftover bytes after decoding)', () => {
    const encoder = encodeRecord({ key: 'k', value: 'v' });
    const decoder = new Decoder(encoder.buffer);
    const length = decoder.readVarInt();
    expect(decoder.buffer.length - decoder.offset).toBe(length);
  });

  it('appends into a provided encoder instead of allocating a new one', () => {
    const encoder = new Encoder().writeInt8(7);
    const returned = encodeRecord({ key: 'k', value: 'v' }, encoder);
    expect(returned).toBe(encoder);
    expect(encoder.buffer[0]).toBe(7);

    const body = unwrapRecordBody(encoder.buffer.subarray(1));
    const decoded = decodeRecord(new Decoder(body), baseBatchContext());
    expect(decoded.key).toEqual(Buffer.from('k'));
    expect(decoded.value).toEqual(Buffer.from('v'));
  });

  describe('timestamp and offset', () => {
    it('computes a timestamp whose delta needs more than 7 varlong bytes', () => {
      const timestampDelta = 2n ** 53n + 1n;
      const encoded = encodeRecord({ offsetDelta: 7, timestampDelta }).buffer;
      const decoded = decodeRecord(new Decoder(unwrapRecordBody(encoded)), baseBatchContext({ firstOffset: 10n }));

      expect(decoded.timestamp).toBe(1509827900073n + timestampDelta);
      expect(decoded.offset).toBe(17n);
    });

    it('computes a negative timestamp delta exactly', () => {
      const encoded = encodeRecord({ timestampDelta: -1000n }).buffer;
      const decoded = decodeRecord(new Decoder(unwrapRecordBody(encoded)), baseBatchContext());

      expect(decoded.timestamp).toBe(1509827900073n - 1000n);
    });
  });

  describe('object shape', () => {
    const ALL_FIELDS = [
      'magicByte',
      'attributes',
      'timestamp',
      'offset',
      'key',
      'value',
      'headers',
      'isControlRecord',
      'batchContext',
      'byteSize',
    ];

    function decodeSample() {
      const encoded = encodeRecord({ offsetDelta: 3, key: 'k', value: 'v', headers: { h: 'hv' } }).buffer;
      return decodeRecord(new Decoder(unwrapRecordBody(encoded)), baseBatchContext());
    }

    it('exposes every field as an own enumerable data property', () => {
      const decoded = decodeSample();

      expect(Object.keys(decoded)).toEqual(ALL_FIELDS);
      for (const field of ALL_FIELDS) {
        expect(Object.getOwnPropertyDescriptor(decoded, field)).toHaveProperty('writable', true);
      }
    });

    it('keeps every field in object spread and structuredClone', () => {
      const decoded = decodeSample();
      const spread = { ...decoded, value: decoded.value?.toString() };
      const cloned = structuredClone(decoded);

      expect(spread).toMatchObject({ offset: 3n, timestamp: 1509827900073n, value: 'v' });
      expect(spread.headers).toEqual({ h: Buffer.from('hv') });
      expect(Object.keys(cloned)).toEqual(ALL_FIELDS);
      expect(cloned.offset).toBe(3n);
      expect(Buffer.from(cloned.value ?? [])).toEqual(Buffer.from('v'));
    });

    it('gives every record its own headers object, even with no headers', () => {
      const body = unwrapRecordBody(encodeRecord({}).buffer);
      const first = decodeRecord(new Decoder(body), baseBatchContext());
      const second = decodeRecord(new Decoder(body), baseBatchContext());

      expect(first.headers).toEqual({});
      expect(first.headers).not.toBe(second.headers);
      first.headers.added = 'x';
      expect(second.headers).toEqual({});
    });
  });

  describe('header key reuse within a batch', () => {
    // Index of the first header key's length varint: after attributes, both deltas, key 'k',
    // value 'v' and the header count.
    const FIRST_HEADER_KEY_LENGTH_INDEX = 1 + 1 + 1 + 2 + 2 + 1;

    function encodeBody(headers: RecordHeaders): Buffer {
      return unwrapRecordBody(encodeRecord({ key: 'k', value: 'v', headers }).buffer);
    }

    // Decodes consecutive record bodies from one buffer with one shared cache, as a batch does.
    function decodeHeadersWithSharedCache(bodies: Buffer[]) {
      const decoder = new Decoder(Buffer.concat(bodies));
      const cache = createRecordDecodeCache(0n);
      let recordEnd = 0;
      return bodies.map((body) => {
        recordEnd += body.length;
        return decodeRecord(decoder, baseBatchContext(), recordEnd, cache).headers;
      });
    }

    function toBuffers(headers: RecordHeaders): Record<string, HeaderValue | HeaderValue[]> {
      const toBuffer = (value: HeaderValue) => (value === null ? null : Buffer.from(value));
      return Object.fromEntries(
        Object.entries(headers).map(([key, value]) => [
          key,
          Array.isArray(value) ? value.map(toBuffer) : toBuffer(value),
        ]),
      );
    }

    const longKey = 'k'.repeat(40); // longer than the cached key size
    const manyHeaders = Object.fromEntries(Array.from({ length: 12 }, (_, index) => [`key-${index}`, String(index)]));
    // Enough different keys at one position to stop probing for the rest of the batch.
    const changingKeys = Array.from({ length: 20 }, (_, index) => ({ [`key-${String(index).padStart(2, '0')}`]: 'v' }));

    const batches: [string, RecordHeaders[]][] = [
      [
        'repeated keys with each record its own values',
        [
          { 'trace-id': 't0', source: 'a' },
          { 'trace-id': 't1', source: 'b' },
          { 'trace-id': 't2', source: 'c' },
        ],
      ],
      ['different keys of equal length at one position', [{ abc: '1' }, { abd: '2' }, { xbc: '3' }, { abc: '4' }]],
      ['multi-byte UTF-8 keys of equal byte length', [{ ключ: '1' }, { клюк: '2' }, { ключ: '3' }, { '🚀': '4' }]],
      [
        'duplicate keys as arrays in wire order',
        [
          { h: ['a', 'b'], x: 'c' },
          { h: ['d', 'e', 'f'], x: 'g' },
          { x: 'h', h: ['i', 'j'] },
        ],
      ],
      ['null values', [{ h: null }, { h: [null, 'v'] }, { h: 'v', n: null }]],
      [
        'keys whose order changes between records',
        [
          { a: '1', b: '2' },
          { b: '3', a: '4' },
          { a: '5', b: '6' },
        ],
      ],
      [
        'long keys and keys past the cached positions',
        [
          { [longKey]: '1', ...manyHeaders },
          { [longKey]: '2', ...manyHeaders },
          { ...manyHeaders, [longKey]: '3' },
        ],
      ],
      ['keys after probing stops', [...changingKeys, { 'key-00': 'again' }, { 'key-00': 'and again' }]],
    ];

    it.each(batches)('decodes %s', (_, headersPerRecord) => {
      const decoded = decodeHeadersWithSharedCache(headersPerRecord.map(encodeBody));

      // Entries keep insertion order, so this also checks the decoded key order.
      expect(decoded.map((headers) => Object.entries(headers))).toEqual(
        headersPerRecord.map((headers) => Object.entries(toBuffers(headers))),
      );
    });

    it('decodes a null key as the string "null" and keeps reusing cached keys', () => {
      const nullKey = new Encoder()
        .writeInt8(0)
        .writeVarLong(0n)
        .writeVarInt(0)
        .writeVarIntBytes('k')
        .writeVarIntBytes('v')
        .writeVarInt(1)
        .writeVarInt(-1)
        .writeVarIntBytes('x').buffer;

      const decoded = decodeHeadersWithSharedCache([encodeBody({ h: '1' }), nullKey, encodeBody({ h: '2' })]);

      expect(decoded).toEqual([{ h: Buffer.from('1') }, { null: Buffer.from('x') }, { h: Buffer.from('2') }]);
    });

    it('throws when a header key runs past the record into the next one', () => {
      const first = encodeBody({ h: 'hv' });
      const corrupted = Buffer.concat([first, encodeBody({ h: 'hv' })]);
      corrupted[FIRST_HEADER_KEY_LENGTH_INDEX] = 0x14; // zigzag 10, longer than the rest of the record

      expect(() =>
        decodeRecord(new Decoder(corrupted), baseBatchContext(), first.length, createRecordDecodeCache(0n)),
      ).toThrow(RangeError);
    });

    it('throws when a header key runs past the end of the buffer', () => {
      const truncated = Buffer.from(encodeBody({ h: 'hv' }));
      truncated[FIRST_HEADER_KEY_LENGTH_INDEX] = 0x28; // zigzag 20

      expect(() =>
        decodeRecord(new Decoder(truncated), baseBatchContext(), truncated.length, createRecordDecodeCache(0n)),
      ).toThrow(RangeError);
    });

    it('gives every record its own headers object and arrays', () => {
      const [first, second] = decodeHeadersWithSharedCache([
        encodeBody({ h: ['a', 'b'] }),
        encodeBody({ h: ['a', 'b'] }),
      ]);
      if (first === undefined || second === undefined) throw new Error('expected two records');

      (first.h as HeaderValue[]).push('c');
      first.added = 'x';

      expect(second).toEqual({ h: [Buffer.from('a'), Buffer.from('b')] });
    });
  });

  describe('in-place decoding', () => {
    it('decodes consecutive records from one shared decoder and stops at each record end', () => {
      const first = unwrapRecordBody(encodeRecord({ offsetDelta: 0, key: 'k0', value: 'v0' }).buffer);
      const second = unwrapRecordBody(encodeRecord({ offsetDelta: 1, key: 'k1', value: 'v1' }).buffer);
      const decoder = new Decoder(Buffer.concat([first, second]));

      const firstRecord = decodeRecord(decoder, baseBatchContext(), first.length);
      expect(decoder.offset).toBe(first.length);
      const secondRecord = decodeRecord(decoder, baseBatchContext(), first.length + second.length);

      expect(firstRecord.byteSize).toBe(first.length);
      expect(secondRecord.byteSize).toBe(second.length);
      expect(firstRecord.value).toEqual(Buffer.from('v0'));
      expect(secondRecord.key).toEqual(Buffer.from('k1'));
      expect(secondRecord.value).toEqual(Buffer.from('v1'));
    });

    it('throws instead of reading the next record when the key overruns the record length', () => {
      const body = unwrapRecordBody(encodeRecord({ key: 'key', value: 'value' }).buffer);
      const keyEnd = 1 + 1 + 1 + 1 + 'key'.length; // attributes, deltas, key length, key bytes

      expect(() => decodeRecord(new Decoder(body), baseBatchContext(), keyEnd - 1)).toThrow(RangeError);
    });

    it('throws when the value overruns the record length, without reading the next record', () => {
      const body = unwrapRecordBody(encodeRecord({ key: 'key', value: 'value' }).buffer);

      expect(() => decodeRecord(new Decoder(body), baseBatchContext(), body.length - 2)).toThrow(RangeError);
    });

    it('rejects a negative key length instead of re-reading bytes of the previous record', () => {
      const first = unwrapRecordBody(encodeRecord({ key: 'k0', value: 'v0' }).buffer);
      const second = Buffer.from(unwrapRecordBody(encodeRecord({ key: 'k1', value: 'v1' }).buffer));
      const keyLengthIndex = 1 + 1 + 1; // after attributes and both deltas
      second[keyLengthIndex] = 0x09; // zigzag -5
      const decoder = new Decoder(Buffer.concat([first, second]));

      decodeRecord(decoder, baseBatchContext(), first.length);

      expect(() => decodeRecord(decoder, baseBatchContext(), first.length + second.length)).toThrow(RangeError);
    });

    it('stops at the record end when a corrupt header count runs into the next record', () => {
      const first = unwrapRecordBody(encodeRecord({ key: 'k', value: 'v', headers: { h: 'hv' } }).buffer);
      const second = unwrapRecordBody(encodeRecord({ key: 'k', value: 'v', headers: { h: 'hv' } }).buffer);
      const corrupted = Buffer.concat([first, second]);
      const headerCountIndex = 1 + 1 + 1 + 2 + 2; // after attributes, both deltas, key and value
      corrupted[headerCountIndex] = 0x7e; // zigzag 63 headers

      expect(() => decodeRecord(new Decoder(corrupted), baseBatchContext(), first.length)).toThrow(RangeError);
    });
  });

  describe('truncated records', () => {
    it('throws when the body ends right after the key', () => {
      const encoded = encodeRecord({ key: 'k', value: 'v', headers: { h: 'hv' } }).buffer;
      const body = unwrapRecordBody(encoded);

      const probe = new Decoder(body);
      probe.readInt8(); // attributes
      probe.readVarLong(); // timestampDelta
      probe.readVarInt(); // offsetDelta
      probe.readVarIntBytes(); // key
      const truncatedBody = body.subarray(0, probe.offset);

      expect(() => decodeRecord(new Decoder(truncatedBody), baseBatchContext())).toThrow(RangeError);
    });
  });

  describe('header encoding', () => {
    const headerShapes: [string, RecordHeaders][] = [
      ['no headers', {}],
      ['a single header', { 'trace-id': 'abc' }],
      ['multiple headers', { a: '1', b: '2', c: '3' }],
      ['array values', { repeated: ['x', 'y', 'z'], single: 'v' }],
      ['an empty array value', { empty: [], after: 'v' }],
      ['null values', { nil: null, list: [null, 'v'] }],
      ['Buffer values', { bin: Buffer.from([0, 1, 255]), list: [Buffer.alloc(0), Buffer.from('b')] }],
      ['empty strings', { '': '', k: '' }],
      ['multi-byte UTF-8', { ключ: 'значення 🚀' }],
      ['integer-like keys', { b: '1', 2: 'x', a: '2', 1: 'y' }],
      ['a value needing a two-byte length', { big: 'x'.repeat(200) }],
      ['a count needing a two-byte varint', { many: Array.from({ length: 70 }, (_, index) => String(index)) }],
    ];

    it.each(headerShapes)('encodes %s byte-for-byte like the reference encoding', (_, headers) => {
      const expected = encodeReferenceRecord(headers);

      expect(encodeRecord({ key: 'k', value: 'v', headers }).buffer).toEqual(expected);
      expect(encodeRecord({ key: 'k', value: 'v', headers }, new Encoder(1)).buffer).toEqual(expected);
      expect(sizeOfRecordHeaders(headers)).toBe(encodeHeadersWithFlatten(headers).length);
    });

    it('skips the holes of a sparse array value', () => {
      const sparse: HeaderValue[] = [];
      sparse[0] = 'a';
      sparse[2] = 'b';
      const headers: RecordHeaders = { sparse };

      expect(encodeRecord({ key: 'k', value: 'v', headers }).buffer).toEqual(encodeReferenceRecord(headers));
      expect(sizeOfRecordHeaders(headers)).toBe(encodeHeadersWithFlatten(headers).length);
    });

    it('skips inherited enumerable properties, like Object.entries', () => {
      const headers = Object.create({ inherited: 'x' }) as RecordHeaders;
      headers.own = 'v';

      expect(encodeRecord({ key: 'k', value: 'v', headers }).buffer).toEqual(encodeReferenceRecord({ own: 'v' }));
      expect(sizeOfRecordHeaders(headers)).toBe(encodeHeadersWithFlatten({ own: 'v' }).length);
    });

    it('encodes headers on a null-prototype object', () => {
      const headers = Object.assign(Object.create(null) as RecordHeaders, { a: '1', b: ['2', '3'] });

      expect(encodeRecord({ key: 'k', value: 'v', headers }).buffer).toEqual(
        encodeReferenceRecord({ a: '1', b: ['2', '3'] }),
      );
    });

    it('still rejects an undefined header value from an untyped caller', () => {
      const headers = { h: undefined } as unknown as RecordHeaders;

      expect(() => encodeRecord({ key: 'k', value: 'v', headers })).toThrow(TypeError);
    });

    it('measures each string key, value, and header value only once during encodeRecord', () => {
      const spy = vi.spyOn(Buffer, 'byteLength');
      try {
        const encoded = encodeRecord({
          offsetDelta: 1,
          timestampDelta: 10n,
          key: 'short-key',
          value: `${'a'.repeat(40)}é`,
          headers: {
            str: 'header-str',
            buf: Buffer.from('header-buf'),
            list: ['one', null, Buffer.from('two'), 'café'],
          },
        });
        // One Buffer.byteLength call per string field: key + value + 3 string header values.
        expect(spy).toHaveBeenCalledTimes(5);

        const decoded = decodeRecord(new Decoder(unwrapRecordBody(encoded.buffer)), baseBatchContext());
        expect(decoded.key?.toString('utf8')).toBe('short-key');
        expect(decoded.value?.toString('utf8')).toBe(`${'a'.repeat(40)}é`);
        expect(decoded.headers).toEqual({
          str: Buffer.from('header-str'),
          buf: Buffer.from('header-buf'),
          list: [Buffer.from('one'), null, Buffer.from('two'), Buffer.from('café')],
        });
      } finally {
        spy.mockRestore();
      }
    });
  });
});
