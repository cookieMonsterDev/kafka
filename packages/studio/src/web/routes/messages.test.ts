import { describe, expect, it } from 'vitest';
import { validateMessagesSearch } from './messages';

describe('validateMessagesSearch', () => {
  it('accepts topic and valid history/live modes', () => {
    expect(validateMessagesSearch({ topic: 'orders', mode: 'live' })).toEqual({ topic: 'orders', mode: 'live' });
    expect(validateMessagesSearch({ topic: 'orders', mode: 'history' })).toEqual({ topic: 'orders', mode: 'history' });
  });

  it('drops invalid modes and non-string topics', () => {
    expect(validateMessagesSearch({ topic: 42, mode: 'tail' })).toEqual({ topic: undefined, mode: undefined });
    expect(validateMessagesSearch({})).toEqual({ topic: undefined, mode: undefined });
  });
});
