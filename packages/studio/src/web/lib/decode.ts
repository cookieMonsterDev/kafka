import type { MessageDecoder } from './message-decoders';

export { MESSAGE_DECODERS, type MessageDecoder, type MessageDecoderOption } from './message-decoders';

export interface DecodeResult {
  readonly text: string;
  /** Set when the chosen decoder couldn't make sense of the bytes — `text` still holds a fallback rendering. */
  readonly error?: string;
}

function base64ToBytes(base64: string): Uint8Array {
  const binary = atob(base64);
  const bytes = new Uint8Array(binary.length);
  for (let i = 0; i < binary.length; i += 1) bytes[i] = binary.charCodeAt(i);
  return bytes;
}

function bytesToHex(bytes: Uint8Array): string {
  return Array.from(bytes, (byte) => byte.toString(16).padStart(2, '0')).join('');
}

const utf8Decoder = new TextDecoder('utf-8', { fatal: false });

/** Renders one base64-encoded field (key, value, or header) as display text per the chosen decoder. `null` (Kafka's tombstone marker) always renders as the literal text `null`. */
export function decodeMessageField(base64: string | null, decoder: MessageDecoder): DecodeResult {
  if (base64 === null) return { text: 'null' };

  let bytes: Uint8Array;
  try {
    bytes = base64ToBytes(base64);
  } catch {
    return { text: base64, error: 'not valid base64' };
  }

  if (decoder === 'base64') return { text: base64 };
  if (decoder === 'hex') return { text: bytesToHex(bytes) };

  const text = utf8Decoder.decode(bytes);
  if (decoder === 'utf8') return { text };

  try {
    return { text: JSON.stringify(JSON.parse(text), null, 2) };
  } catch {
    return { text, error: 'not valid JSON' };
  }
}

function nextNonWhitespace(text: string, from: number): number {
  let index = from;
  while (index < text.length && /\s/.test(text.charAt(index))) index += 1;
  return index;
}

/**
 * Re-indents valid JSON two spaces deep by walking its characters, not by parsing it, so numbers
 * keep every digit: `JSON.parse` would round a 64-bit id such as `9007199254740993`.
 */
function indentJson(text: string): string {
  let out = '';
  let depth = 0;
  let inString = false;
  let escaped = false;
  const newline = (): string => `\n${'  '.repeat(depth)}`;

  for (let index = 0; index < text.length; index += 1) {
    const char = text.charAt(index);
    if (inString) {
      out += char;
      if (escaped) escaped = false;
      else if (char === '\\') escaped = true;
      else if (char === '"') inString = false;
      continue;
    }
    if (char === '"') {
      inString = true;
      out += char;
    } else if (char === '{' || char === '[') {
      const next = nextNonWhitespace(text, index + 1);
      if (text.charAt(next) === (char === '{' ? '}' : ']')) {
        out += char + text.charAt(next);
        index = next;
      } else {
        depth += 1;
        out += char + newline();
      }
    } else if (char === '}' || char === ']') {
      depth -= 1;
      out += newline() + char;
    } else if (char === ',') {
      out += `,${newline()}`;
    } else if (char === ':') {
      out += ': ';
    } else if (!/\s/.test(char)) {
      out += char;
    }
  }
  return out;
}

/**
 * `text` indented two spaces deep when it is a JSON object or array, or `null` when it is not one or
 * already has this layout: scalars gain nothing from reformatting.
 */
export function formatJsonPayload(text: string): string | null {
  const start = text.charAt(nextNonWhitespace(text, 0));
  if (start !== '{' && start !== '[') return null;
  try {
    JSON.parse(text);
  } catch {
    return null;
  }
  const formatted = indentJson(text);
  return formatted === text ? null : formatted;
}
