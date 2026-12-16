import { describe, expect, it } from 'vitest';
import type { MessageRecord } from '../../../shared/contracts/message';
import { toJsonl } from './export';

function record(overrides: Partial<MessageRecord> = {}): MessageRecord {
  return {
    partition: 0,
    offset: '0',
    timestamp: '1700000000000',
    key: null,
    value: null,
    headers: {},
    size: 0,
    ...overrides,
  };
}

function toBase64(text: string): string {
  return btoa(text);
}

describe('toJsonl', () => {
  it('renders one JSON line per message, decoding key/value/headers', async () => {
    const message = record({
      key: toBase64('k1'),
      value: toBase64('{"a":1}'),
      headers: { 'content-type': toBase64('json') },
    });

    const lines = (await toJsonl([message], 'utf8')).split('\n');
    expect(lines).toHaveLength(1);
    expect(JSON.parse(lines[0] ?? '{}')).toEqual({
      partition: 0,
      offset: '0',
      timestamp: '1700000000000',
      key: 'k1',
      value: '{"a":1}',
      headers: { 'content-type': 'json' },
    });
  });

  it('keeps a null key/value as null rather than decoding it', async () => {
    const lines = (await toJsonl([record()], 'utf8')).split('\n');
    expect(JSON.parse(lines[0] ?? '{}')).toMatchObject({ key: null, value: null });
  });

  it('joins multiple messages with one line each', async () => {
    const lines = (await toJsonl([record({ offset: '1' }), record({ offset: '2' })], 'utf8')).split('\n');
    expect(lines).toHaveLength(2);
  });

  it('returns an empty string for no messages', async () => {
    expect(await toJsonl([], 'utf8')).toBe('');
  });

  it('exports a header without a value as the text null', async () => {
    const lines = (await toJsonl([record({ headers: { trace: null } })], 'utf8')).split('\n');
    expect(JSON.parse(lines[0] ?? '{}')).toMatchObject({ headers: { trace: 'null' } });
  });

  it('keeps every message in order across yields', async () => {
    const messages = Array.from({ length: 120 }, (_, index) => record({ offset: String(index) }));
    const lines = (await toJsonl(messages, 'utf8')).split('\n');
    expect(lines.map((line) => (JSON.parse(line) as { offset: string }).offset)).toEqual(
      messages.map((message) => message.offset),
    );
  });
});
