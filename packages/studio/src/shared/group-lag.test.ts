import { describe, expect, it } from 'vitest';
import { sumKnownLags } from './group-lag';

describe('sumKnownLags', () => {
  it('adds the known lags and skips unknown ones', () => {
    expect(sumKnownLags(['5', null, '7'])).toBe('12');
  });

  it('is null, not zero, when no lag is known', () => {
    expect(sumKnownLags([])).toBeNull();
    expect(sumKnownLags([null])).toBeNull();
    expect(sumKnownLags(['0'])).toBe('0');
  });

  it('keeps precision past Number.MAX_SAFE_INTEGER', () => {
    expect(sumKnownLags(['9007199254740993', '1'])).toBe('9007199254740994');
  });
});
