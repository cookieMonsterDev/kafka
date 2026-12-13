/** Wall-clock fields in the browser's time zone; `month` is 1-12. */
export interface WallClock {
  readonly year: number;
  readonly month: number;
  readonly day: number;
  readonly hour: number;
  readonly minute: number;
}

export interface LocalDateTime {
  readonly wallClock: WallClock;
  /**
   * Every instant with these wall-clock fields, earliest first: none when a DST change skips
   * them, two when a DST change repeats them.
   */
  readonly occurrences: readonly Date[];
  /** The occurrence the value's UTC offset selects, or `undefined` when no instant matches. */
  readonly instant: Date | undefined;
}

const VALUE_PATTERN = /^(\d{4})-(\d{2})-(\d{2})T(\d{2}):(\d{2})(?:([+-])(\d{2}):(\d{2}))?$/;
const DAY_MS = 86_400_000;
const MINUTE_MS = 60_000;

const pad = (value: number) => String(value).padStart(2, '0');

/** Minutes east of UTC that the browser's time zone uses at `date`. */
export function utcOffsetMinutes(date: Date): number {
  return -date.getTimezoneOffset();
}

/** `+03:00`, `-04:30`, or `+00:00`. */
export function formatUtcOffset(offsetMinutes: number): string {
  const sign = offsetMinutes < 0 ? '-' : '+';
  const absolute = Math.abs(offsetMinutes);
  return `${sign}${pad(Math.floor(absolute / 60))}:${pad(absolute % 60)}`;
}

export function browserTimeZone(): string {
  return Intl.DateTimeFormat().resolvedOptions().timeZone;
}

export function wallClockOf(date: Date): WallClock {
  return {
    year: date.getFullYear(),
    month: date.getMonth() + 1,
    day: date.getDate(),
    hour: date.getHours(),
    minute: date.getMinutes(),
  };
}

function formatWallClock({ year, month, day, hour, minute }: WallClock): string {
  return `${String(year).padStart(4, '0')}-${pad(month)}-${pad(day)}T${pad(hour)}:${pad(minute)}`;
}

function utcWallClockOf(date: Date): WallClock {
  return {
    year: date.getUTCFullYear(),
    month: date.getUTCMonth() + 1,
    day: date.getUTCDate(),
    hour: date.getUTCHours(),
    minute: date.getUTCMinutes(),
  };
}

/** The wall-clock fields read as UTC; `setUTCFullYear` keeps years below 100 literal. */
export function wallClockAsUtc({ year, month, day, hour, minute }: WallClock): Date {
  const date = new Date(0);
  date.setUTCFullYear(year, month - 1, day);
  date.setUTCHours(hour, minute, 0, 0);
  return date;
}

function occurrenceWithOffset(occurrences: readonly Date[], offsetMinutes: number | undefined): Date | undefined {
  return occurrences.find((candidate) => utcOffsetMinutes(candidate) === offsetMinutes);
}

function isSameWallClock(a: WallClock, b: WallClock): boolean {
  return a.year === b.year && a.month === b.month && a.day === b.day && a.hour === b.hour && a.minute === b.minute;
}

/**
 * Every instant that shows `wallClock` in the browser's time zone. The offsets in force a day
 * either side cover any single DST change, so each candidate is checked against the fields.
 */
function occurrencesOf(wallClock: WallClock): Date[] {
  const asUtcMs = wallClockAsUtc(wallClock).getTime();
  const offsets = new Set(
    [asUtcMs - DAY_MS, asUtcMs, asUtcMs + DAY_MS].map((time) => utcOffsetMinutes(new Date(time))),
  );
  return [...offsets]
    .map((offset) => new Date(asUtcMs - offset * MINUTE_MS))
    .filter((candidate) => isSameWallClock(wallClockOf(candidate), wallClock))
    .sort((a, b) => a.getTime() - b.getTime());
}

/**
 * The picker value for an instant: its local wall-clock fields and the UTC offset in force,
 * such as `2026-10-25T03:30+02:00`. The offset tells a repeated local time's occurrences apart.
 */
export function formatLocalDateTime(date: Date): string {
  return `${formatWallClock(wallClockOf(date))}${formatUtcOffset(utcOffsetMinutes(date))}`;
}

/**
 * The picker value for wall-clock fields. Keeps the occurrence with `preferredOffsetMinutes`
 * when the fields repeat, else the earliest. A skipped local time has no instant, so its value
 * carries no offset and {@link parseLocalDateTime} reports no instant for it.
 */
export function localDateTimeValue(wallClock: WallClock, preferredOffsetMinutes?: number): string {
  const occurrences = occurrencesOf(wallClock);
  const chosen = occurrenceWithOffset(occurrences, preferredOffsetMinutes) ?? occurrences[0];
  return chosen === undefined ? formatWallClock(wallClock) : formatLocalDateTime(chosen);
}

/**
 * Reads `YYYY-MM-DDTHH:mm` with an optional `±HH:mm` offset. Returns `undefined` for a malformed
 * value or impossible calendar fields. Without an offset, the earliest occurrence is the instant.
 */
export function parseLocalDateTime(value: string): LocalDateTime | undefined {
  const match = VALUE_PATTERN.exec(value);
  if (!match) return undefined;
  const [, year = '', month = '', day = '', hour = '', minute = '', sign, offsetHours = '', offsetMinutes = ''] = match;
  const wallClock: WallClock = {
    year: Number(year),
    month: Number(month),
    day: Number(day),
    hour: Number(hour),
    minute: Number(minute),
  };
  // Date rolls impossible fields over (Feb 30 -> Mar 2), so a mismatch means they were not real.
  if (!isSameWallClock(utcWallClockOf(wallClockAsUtc(wallClock)), wallClock)) return undefined;

  const occurrences = occurrencesOf(wallClock);
  if (sign === undefined) return { wallClock, occurrences, instant: occurrences[0] };
  const offset = (Number(offsetHours) * 60 + Number(offsetMinutes)) * (sign === '-' ? -1 : 1);
  return { wallClock, occurrences, instant: occurrenceWithOffset(occurrences, offset) };
}

/** Epoch milliseconds for a picker value, or `undefined` when it is empty, malformed, or skipped. */
export function localDateTimeToEpochMs(value: string): number | undefined {
  return parseLocalDateTime(value)?.instant?.getTime();
}
