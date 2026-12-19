import { describe, expect, it } from 'vitest';
import {
  MESSAGES_SEARCH_STORAGE_KEY,
  readStoredMessagesSearch,
  storeMessagesSearch,
  validateMessagesSearch,
} from './messages';

// `toEqual` treats a key set to `undefined` like a missing key, so `{}` stands for "every field dropped".
function memoryStorage(initial: Record<string, string> = {}): Pick<Storage, 'getItem' | 'setItem'> {
  const items = new Map(Object.entries(initial));
  return {
    getItem: (key) => items.get(key) ?? null,
    setItem: (key, value) => {
      items.set(key, value);
    },
  };
}

describe('validateMessagesSearch', () => {
  it('accepts topic and valid history/live modes', () => {
    expect(validateMessagesSearch({ topic: 'orders', mode: 'live' })).toEqual({
      topic: 'orders',
      mode: 'live',
    });
    expect(validateMessagesSearch({ topic: 'orders', mode: 'history' })).toEqual({
      topic: 'orders',
      mode: 'history',
    });
  });

  it('drops invalid modes and non-string topics', () => {
    expect(validateMessagesSearch({ topic: 42, mode: 'tail' })).toEqual({});
    expect(validateMessagesSearch({})).toEqual({});
  });

  it('accepts the partition, read position, filter text, and decoder', () => {
    expect(validateMessagesSearch({ partition: 2, from: 'earliest', q: 'order-1', decoder: 'hex' })).toEqual({
      partition: 2,
      from: 'earliest',
      q: 'order-1',
      decoder: 'hex',
    });
  });

  it('drops a negative or fractional partition, unknown values, and empty filter text', () => {
    expect(validateMessagesSearch({ partition: -1, from: 'now', q: '', decoder: 'avro' })).toEqual({});
    expect(validateMessagesSearch({ partition: 1.5, q: 7 })).toEqual({});
  });
});

describe('stored Messages search', () => {
  it('round-trips a search that names a topic', () => {
    const storage = memoryStorage();
    storeMessagesSearch(storage, { topic: 'orders', mode: 'live', partition: 1, q: 'EUR' });
    expect(readStoredMessagesSearch(storage)).toEqual({
      topic: 'orders',
      mode: 'live',
      partition: 1,
      q: 'EUR',
    });
  });

  it('stores nothing without a topic', () => {
    const storage = memoryStorage();
    storeMessagesSearch(storage, { mode: 'live' });
    expect(storage.getItem(MESSAGES_SEARCH_STORAGE_KEY)).toBeNull();
  });

  it('ignores malformed or topic-less stored values', () => {
    for (const raw of ['not json', '42', '{"mode":"live"}']) {
      expect(readStoredMessagesSearch(memoryStorage({ [MESSAGES_SEARCH_STORAGE_KEY]: raw }))).toBeUndefined();
    }
  });

  it('survives storage that throws', () => {
    const blocked = {
      getItem: () => {
        throw new Error('SecurityError');
      },
      setItem: () => {
        throw new Error('QuotaExceededError');
      },
    };
    expect(readStoredMessagesSearch(blocked)).toBeUndefined();
    expect(() => storeMessagesSearch(blocked, { topic: 'orders' })).not.toThrow();
  });
});
