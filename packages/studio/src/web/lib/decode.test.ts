import { describe, expect, it } from 'vitest';
import { decodeMessageField, formatJsonPayload } from './decode';

function toBase64(text: string): string {
  return btoa(text);
}

describe('decodeMessageField', () => {
  it('renders null as the literal text "null", regardless of decoder', () => {
    expect(decodeMessageField(null, 'utf8')).toEqual({ text: 'null' });
    expect(decodeMessageField(null, 'json')).toEqual({ text: 'null' });
    expect(decodeMessageField(null, 'hex')).toEqual({ text: 'null' });
    expect(decodeMessageField(null, 'base64')).toEqual({ text: 'null' });
  });

  it('decodes utf8', () => {
    expect(decodeMessageField(toBase64('hello'), 'utf8')).toEqual({ text: 'hello' });
  });

  it('pretty-prints valid json', () => {
    const result = decodeMessageField(toBase64('{"a":1}'), 'json');
    expect(result.error).toBeUndefined();
    expect(result.text).toBe(JSON.stringify({ a: 1 }, null, 2));
  });

  it('falls back to the raw text with an error when json is invalid', () => {
    const result = decodeMessageField(toBase64('not json'), 'json');
    expect(result.error).toBe('not valid JSON');
    expect(result.text).toBe('not json');
  });

  it('renders hex', () => {
    expect(decodeMessageField(toBase64('AB'), 'hex')).toEqual({ text: '4142' });
  });

  it('returns the base64 unchanged for the base64 decoder', () => {
    const encoded = toBase64('hello');
    expect(decodeMessageField(encoded, 'base64')).toEqual({ text: encoded });
  });

  it('reports invalid base64 rather than throwing', () => {
    const result = decodeMessageField('not-base64!!', 'utf8');
    expect(result.error).toBe('not valid base64');
  });
});

describe('formatJsonPayload', () => {
  it('indents a minified object the way JSON.stringify does', () => {
    const value = { customerId: 'c-1', items: [{ sku: 'A', qty: 2 }], tags: [], meta: {}, note: 'a, b: {c}' };
    expect(formatJsonPayload(JSON.stringify(value))).toBe(JSON.stringify(value, null, 2));
  });

  it('keeps every digit of numbers JSON.parse would round', () => {
    expect(formatJsonPayload('{"id":9007199254740993,"price":1.10}')).toBe(
      '{\n  "id": 9007199254740993,\n  "price": 1.10\n}',
    );
  });

  it('keeps escaped quotes and backslashes inside strings', () => {
    const text = String.raw`{"path":"C:\\tmp","quote":"say \"hi\", ok"}`;
    expect(JSON.parse(formatJsonPayload(text) ?? '')).toEqual(JSON.parse(text));
  });

  it('returns null for scalars, invalid JSON, and text that is already indented', () => {
    for (const text of ['42', '"text"', 'null', 'plain text', '{"a":', JSON.stringify({ a: 1 }, null, 2)]) {
      expect(formatJsonPayload(text)).toBeNull();
    }
  });
});
