import type { MessageRecord } from '../../../shared/contracts/message';
import type { MessageDecoder } from '../../lib/decode';
import { decodeMessage } from '../../lib/decoded-message';
import { yieldToMain } from '../../lib/yield-to-main';

/** Messages encoded between two yields, so a large export does not block input for one long task. */
const MESSAGES_PER_YIELD = 50;

function toExportLine(message: MessageRecord, decoder: MessageDecoder): string {
  const decoded = decodeMessage(message, decoder);
  // A header without a value exports as the text `null`, unlike a null key or value.
  const headers = Object.fromEntries(Object.entries(decoded.headers).map(([key, value]) => [key, value ?? 'null']));
  return JSON.stringify({
    partition: message.partition,
    offset: message.offset,
    timestamp: message.timestamp,
    key: decoded.key,
    value: decoded.value,
    headers,
  });
}

/** Newline-delimited JSON — one decoded message per line. Yields to the browser between chunks of messages. */
export async function toJsonl(messages: readonly MessageRecord[], decoder: MessageDecoder): Promise<string> {
  const lines: string[] = [];
  for (const [index, message] of messages.entries()) {
    if (index > 0 && index % MESSAGES_PER_YIELD === 0) await yieldToMain();
    lines.push(toExportLine(message, decoder));
  }
  return lines.join('\n');
}

/** Triggers a browser download of `messages` as `.jsonl`, decoded per the viewer's current choice of decoder. */
export async function downloadMessagesAsJsonl(
  messages: readonly MessageRecord[],
  decoder: MessageDecoder,
  filename: string,
): Promise<void> {
  const blob = new Blob([await toJsonl(messages, decoder)], { type: 'application/x-ndjson' });
  const url = URL.createObjectURL(blob);
  const link = document.createElement('a');
  link.href = url;
  link.download = filename;
  link.click();
  // Deferred: revoking synchronously can invalidate the URL before the download starts.
  setTimeout(() => URL.revokeObjectURL(url), 0);
}
