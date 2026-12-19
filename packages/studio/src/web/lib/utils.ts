import { clsx, type ClassValue } from 'clsx';
import { twMerge } from 'tailwind-merge';

export function cn(...inputs: ClassValue[]) {
  return twMerge(clsx(inputs));
}

const BYTE_UNITS = ['B', 'KB', 'MB', 'GB', 'TB', 'PB'];

/** A decimal-string byte count (as the server serializes `bigint` size/offset fields) to a human-readable size, or `'—'` when there's nothing to show. */
export function formatBytes(value: string | null): string {
  if (value === null) return '—';
  let bytes: bigint;
  try {
    bytes = BigInt(value);
  } catch {
    return '—';
  }
  if (bytes < 0n) return '—';
  if (bytes === 0n) return '0 B';

  let unitIndex = 0;
  let amount = Number(bytes);
  while (amount >= 1024 && unitIndex < BYTE_UNITS.length - 1) {
    amount /= 1024;
    unitIndex += 1;
  }
  const precision = unitIndex === 0 ? 0 : 1;
  return `${amount.toFixed(precision)} ${BYTE_UNITS[unitIndex]}`;
}

const TIMESTAMP_FIELDS: Intl.DateTimeFormatOptions = {
  year: 'numeric',
  month: '2-digit',
  day: '2-digit',
  hour: '2-digit',
  minute: '2-digit',
  second: '2-digit',
  fractionalSecondDigits: 3,
  hourCycle: 'h23',
};

const TIMESTAMP_FORMAT = new Intl.DateTimeFormat(undefined, { ...TIMESTAMP_FIELDS, timeZoneName: 'short' });
const TIMESTAMP_WITHOUT_ZONE_FORMAT = new Intl.DateTimeFormat(undefined, TIMESTAMP_FIELDS);

/** A decimal-string epoch-millisecond timestamp (as the server serializes every `bigint` timestamp), or `undefined` when it is negative or out of range. */
export function parseTimestamp(value: string): Date | undefined {
  const ms = Number(value);
  if (!Number.isFinite(ms) || ms < 0) return undefined;
  const date = new Date(ms);
  return Number.isNaN(date.getTime()) ? undefined : date;
}

/** A local date-time with milliseconds and the time zone, so records within one second stay distinguishable. */
export function formatTimestamp(date: Date): string {
  return TIMESTAMP_FORMAT.format(date);
}

/** {@link formatTimestamp} without the time zone, for a column whose header names the zone once. */
export function formatTimestampWithoutZone(date: Date): string {
  return TIMESTAMP_WITHOUT_ZONE_FORMAT.format(date);
}

/** The short name of the browser's time zone at `date`, such as `GMT+2` or `CET`. */
export function localTimeZoneName(date: Date = new Date()): string {
  return TIMESTAMP_FORMAT.formatToParts(date).find((part) => part.type === 'timeZoneName')?.value ?? '';
}

/** Formats a count (a lag, a member count) with digit grouping, keeping full precision for decimal strings; `—` when unknown. */
export function formatCount(value: string | number | bigint | null): string {
  return value === null ? '—' : BigInt(value).toLocaleString();
}
