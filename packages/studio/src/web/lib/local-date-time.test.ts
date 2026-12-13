import { afterAll, beforeAll, describe, expect, it, vi } from 'vitest';
import {
  formatLocalDateTime,
  formatUtcOffset,
  localDateTimeToEpochMs,
  localDateTimeValue,
  parseLocalDateTime,
} from './local-date-time';

// Europe/Kyiv: clocks skip 03:00 -> 04:00 on 2026-03-29 and repeat 03:00-03:59 on 2026-10-25.
beforeAll(() => {
  vi.stubEnv('TZ', 'Europe/Kyiv');
});
afterAll(() => {
  vi.unstubAllEnvs();
});

describe('local date-time picker values', () => {
  it('writes the wall-clock fields with the UTC offset in force', () => {
    expect(formatLocalDateTime(new Date('2026-11-07T21:45:00Z'))).toBe('2026-11-07T23:45+02:00');
    expect(formatLocalDateTime(new Date('2026-07-01T09:00:00Z'))).toBe('2026-07-01T12:00+03:00');
  });
  it('round-trips a value to the same wall-clock fields and instant', () => {
    const parsed = parseLocalDateTime('2026-11-07T23:45+02:00');
    expect(parsed?.wallClock).toEqual({ year: 2026, month: 11, day: 7, hour: 23, minute: 45 });
    expect(parsed?.instant?.toISOString()).toBe('2026-11-07T21:45:00.000Z');
    expect(parsed?.occurrences).toHaveLength(1);
  });
  it('reads a value without an offset as the local time', () => {
    expect(localDateTimeToEpochMs('2026-11-07T23:45')).toBe(Date.parse('2026-11-07T21:45:00Z'));
  });
  it('rejects empty, malformed, invalid calendar days, and out-of-range clock fields', () => {
    for (const value of ['', 'tomorrow', '2026-02-30T12:00', '2026-01-01T25:00', '2026-01-01T12:61']) {
      expect(parseLocalDateTime(value)).toBeUndefined();
      expect(localDateTimeToEpochMs(value)).toBeUndefined();
    }
  });
  it('supports leap days and midnight', () => {
    expect(parseLocalDateTime('2028-02-29T00:00+02:00')?.instant?.toISOString()).toBe('2028-02-28T22:00:00.000Z');
  });
  it('keeps a local time that a DST change skips, with no instant, instead of moving it forward', () => {
    const value = localDateTimeValue({ year: 2026, month: 3, day: 29, hour: 3, minute: 0 });
    expect(value).toBe('2026-03-29T03:00');
    const parsed = parseLocalDateTime(value);
    expect(parsed?.wallClock.hour).toBe(3);
    expect(parsed?.occurrences).toEqual([]);
    expect(parsed?.instant).toBeUndefined();
    expect(localDateTimeToEpochMs(value)).toBeUndefined();
  });
  it('lists both occurrences of a repeated local time and keeps the chosen one', () => {
    const wallClock = { year: 2026, month: 10, day: 25, hour: 3, minute: 30 };
    expect(localDateTimeValue(wallClock)).toBe('2026-10-25T03:30+03:00');
    expect(localDateTimeValue(wallClock, 120)).toBe('2026-10-25T03:30+02:00');
    const first = parseLocalDateTime('2026-10-25T03:30+03:00');
    const second = parseLocalDateTime('2026-10-25T03:30+02:00');
    expect(first?.occurrences.map((date) => date.toISOString())).toEqual([
      '2026-10-25T00:30:00.000Z',
      '2026-10-25T01:30:00.000Z',
    ]);
    expect(first?.instant?.toISOString()).toBe('2026-10-25T00:30:00.000Z');
    expect(second?.instant?.toISOString()).toBe('2026-10-25T01:30:00.000Z');
  });
  it('reports no instant for an offset the time zone does not use at that time', () => {
    expect(localDateTimeToEpochMs('2026-11-07T23:45+05:00')).toBeUndefined();
  });
  it('formats UTC offsets with sign, hours, and minutes', () => {
    expect(formatUtcOffset(180)).toBe('+03:00');
    expect(formatUtcOffset(-270)).toBe('-04:30');
    expect(formatUtcOffset(0)).toBe('+00:00');
  });
});
