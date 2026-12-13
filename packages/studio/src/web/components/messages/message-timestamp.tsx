import { formatTimestamp, parseTimestamp } from '../../lib/utils';

export function MessageTimestamp({ value }: { readonly value: string }) {
  const date = parseTimestamp(value);
  if (!date) return '—';
  return <time dateTime={date.toISOString()}>{formatTimestamp(date)}</time>;
}
