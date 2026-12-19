/** Kept apart from `decode.ts` so the eagerly loaded Messages route can validate a decoder without pulling in the decoders. */
export type MessageDecoder = 'utf8' | 'json' | 'hex' | 'base64';

export interface MessageDecoderOption {
  readonly value: MessageDecoder;
  readonly label: string;
}

export const MESSAGE_DECODERS: readonly MessageDecoderOption[] = [
  { value: 'utf8', label: 'UTF-8' },
  { value: 'json', label: 'JSON' },
  { value: 'hex', label: 'Hex' },
  { value: 'base64', label: 'Base64' },
];
