import { describe, expect, it } from 'vitest';
import type { MessageRecord } from '../../shared/contracts/message';
import { decodeMessage, matchesSearch } from './decoded-message';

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

describe('decodeMessage', () => {
  it('decodes the key, value and headers with the chosen decoder', () => {
    const message = record({ key: btoa('k1'), value: btoa('AB'), headers: { trace: btoa('t1'), empty: null } });

    expect(decodeMessage(message, 'utf8')).toMatchObject({
      key: 'k1',
      value: 'AB',
      headers: { trace: 't1', empty: null },
    });
    expect(decodeMessage(message, 'hex').value).toBe('4142');
  });

  it('keeps a header named __proto__ as an ordinary header', () => {
    const message = record({ headers: JSON.parse(`{"__proto__":"${btoa('p1')}"}`) as MessageRecord['headers'] });

    expect(Object.entries(decodeMessage(message, 'utf8').headers)).toEqual([['__proto__', 'p1']]);
  });

  it('keeps a null key and value as null', () => {
    expect(decodeMessage(record(), 'utf8')).toMatchObject({ key: null, value: null });
  });

  it('returns the same result for the same message and decoder', () => {
    const message = record({ value: btoa('hello') });

    expect(decodeMessage(message, 'utf8')).toBe(decodeMessage(message, 'utf8'));
    expect(decodeMessage(message, 'hex')).not.toBe(decodeMessage(message, 'utf8'));
  });
});

describe('matchesSearch', () => {
  const message = record({
    key: btoa('Order-42'),
    value: btoa('{"status":"Shipped"}'),
    headers: { 'Content-Type': btoa('application/json'), trace: null },
  });

  it('matches every message when the search is blank', () => {
    expect(matchesSearch(record(), '   ', 'utf8')).toBe(true);
  });

  it('matches the key, value, header names and header values, ignoring case and outer spaces', () => {
    expect(matchesSearch(message, ' order-42 ', 'utf8')).toBe(true);
    expect(matchesSearch(message, 'shipped', 'utf8')).toBe(true);
    expect(matchesSearch(message, 'content-type', 'utf8')).toBe(true);
    expect(matchesSearch(message, 'APPLICATION/JSON', 'utf8')).toBe(true);
    expect(matchesSearch(message, 'trace', 'utf8')).toBe(true);
  });

  it('does not match text the decoded fields lack', () => {
    expect(matchesSearch(message, 'pending', 'utf8')).toBe(false);
    expect(matchesSearch(message, 'null', 'utf8')).toBe(false);
  });

  it('searches the text of the chosen decoder', () => {
    const bytes = record({ value: btoa('AB') });

    expect(matchesSearch(bytes, '4142', 'hex')).toBe(true);
    expect(matchesSearch(bytes, '4142', 'utf8')).toBe(false);
  });
});
