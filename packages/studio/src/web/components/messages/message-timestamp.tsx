import { formatTimestamp, formatTimestampWithoutZone, parseTimestamp } from '../../lib/utils';

export interface MessageTimestampProps {
  readonly value: string;
  /**
   * `false` leaves the zone out, for a column whose header names it once. The full text, zone
   * included, stays in the `title`, since a record from the other side of a daylight-saving change
   * has a different offset.
   */
  readonly showZone?: boolean;
}

export function MessageTimestamp({ value, showZone = true }: MessageTimestampProps) {
  const date = parseTimestamp(value);
  if (!date) return '—';
  return (
    <time dateTime={date.toISOString()} title={showZone ? undefined : formatTimestamp(date)}>
      {showZone ? formatTimestamp(date) : formatTimestampWithoutZone(date)}
    </time>
  );
}
