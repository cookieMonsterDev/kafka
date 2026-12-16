import type { MessageRecord } from '../../shared/contracts/message';
import { decodeMessageField, type MessageDecoder } from './decode';

/** A message's key, value and headers as display text for one decoder. `null` keeps a field's own `null` (no key, a tombstone value, a header without a value). */
export interface DecodedMessage {
  readonly key: string | null;
  readonly value: string | null;
  readonly headers: Readonly<Record<string, string | null>>;
  /** The key, value, header names and header values in lower case, for case-insensitive search. */
  readonly searchFields: readonly string[];
}

// Keyed by the message object, so an entry goes away once no buffer or query result holds the message.
const decodedMessages = new WeakMap<MessageRecord, Map<MessageDecoder, DecodedMessage>>();

/** Like {@link decodeMessageField}, but keeps `null` as `null` instead of the text `null`. */
function decodeNullableField(base64: string | null, decoder: MessageDecoder): string | null {
  return base64 === null ? null : decodeMessageField(base64, decoder).text;
}

function buildDecodedMessage(message: MessageRecord, decoder: MessageDecoder): DecodedMessage {
  const key = decodeNullableField(message.key, decoder);
  const value = decodeNullableField(message.value, decoder);
  const headerEntries = Object.entries(message.headers).map(
    ([name, headerValue]) => [name, decodeNullableField(headerValue, decoder)] as const,
  );
  const searchFields: string[] = [];
  for (const text of [key, value, ...headerEntries.flat()]) {
    if (text !== null) searchFields.push(text.toLowerCase());
  }
  // `fromEntries` keeps a header named `__proto__` as an ordinary property.
  return { key, value, headers: Object.fromEntries(headerEntries), searchFields };
}

/** Decodes `message` with `decoder` on the first call and returns the same result on later calls. */
export function decodeMessage(message: MessageRecord, decoder: MessageDecoder): DecodedMessage {
  let byDecoder = decodedMessages.get(message);
  if (byDecoder === undefined) {
    byDecoder = new Map();
    decodedMessages.set(message, byDecoder);
  }
  let decoded = byDecoder.get(decoder);
  if (decoded === undefined) {
    decoded = buildDecodedMessage(message, decoder);
    byDecoder.set(decoder, decoded);
  }
  return decoded;
}

/** Whether any decoded field of `message` contains `search`, ignoring case and surrounding whitespace. An empty search matches every message. */
export function matchesSearch(message: MessageRecord, search: string, decoder: MessageDecoder): boolean {
  const query = search.trim().toLowerCase();
  if (query === '') return true;
  return decodeMessage(message, decoder).searchFields.some((field) => field.includes(query));
}
