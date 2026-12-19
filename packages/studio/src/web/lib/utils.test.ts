import { describe, expect, it } from 'vitest';
import { formatBytes, formatCount, formatTimestamp, parseTimestamp } from './utils';

describe('formatBytes', () => {
  it('formats null as an em dash', () => {
    expect(formatBytes(null)).toBe('—');
  });

  it('formats zero bytes', () => {
    expect(formatBytes('0')).toBe('0 B');
  });

  it('formats sub-kilobyte sizes as whole bytes', () => {
    expect(formatBytes('512')).toBe('512 B');
  });

  it('rolls over to the next unit at 1024', () => {
    expect(formatBytes('1024')).toBe('1.0 KB');
    expect(formatBytes(String(5 * 1024 * 1024))).toBe('5.0 MB');
  });

  it('treats a negative value as unavailable', () => {
    expect(formatBytes('-1')).toBe('—');
  });

  it('treats an unparseable value as unavailable', () => {
    expect(formatBytes('not-a-number')).toBe('—');
  });
});

describe('parseTimestamp', () => {
  it('reads a valid epoch-millisecond string', () => {
    expect(parseTimestamp('1767225600123')?.toISOString()).toBe('2026-01-01T00:00:00.123Z');
  });

  it('treats a negative, unparseable, or out-of-range value as unavailable', () => {
    for (const value of ['-1', 'not-a-number', '9999999999999999999']) {
      expect(parseTimestamp(value)).toBeUndefined();
    }
  });
});

describe('formatTimestamp', () => {
  it('keeps milliseconds and names the time zone', () => {
    const text = formatTimestamp(new Date(Date.UTC(2026, 0, 1, 0, 0, 0, 123)));
    expect(text).toMatch(/\.123\b/);
    expect(text).not.toBe(formatTimestamp(new Date(Date.UTC(2026, 0, 1, 0, 0, 0, 124))));
    const zoneName = new Intl.DateTimeFormat(undefined, { timeZoneName: 'short' })
      .formatToParts(new Date(Date.UTC(2026, 0, 1)))
      .find((part) => part.type === 'timeZoneName')?.value;
    expect(text).toContain(zoneName);
  });
});

describe('formatCount', () => {
  it('groups digits and keeps precision past Number.MAX_SAFE_INTEGER', () => {
    expect(formatCount('9007199254740993')).toBe(9007199254740993n.toLocaleString());
    expect(formatCount(null)).toBe('—');
  });
});
