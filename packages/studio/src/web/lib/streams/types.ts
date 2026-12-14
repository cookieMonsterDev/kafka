/** Why the server refused a stream subscription, from its `{ error: { code, message } }` envelope. */
export interface StreamError {
  readonly status: number;
  readonly code: string;
  readonly message: string;
}

/** Receives one subscription's events. After `onEnd` or `onError` nothing more arrives. */
export interface StreamListener {
  /** One event of the stream, as its route sent it; `data` is already parsed JSON. */
  onFrame(event: string, data: unknown): void;
  /** The server accepted the subscription, for the first time or again after a reconnect. */
  onOpen?(): void;
  /** The connection dropped; the subscription is restarted once it is back. */
  onDisconnect?(): void;
  /** The server closed the stream. */
  onEnd?(): void;
  /** The server rejected the subscription. */
  onError?(error: StreamError): void;
}

export interface StreamTransport {
  /** Starts the stream route at `path` (with its query). The returned function stops it. */
  subscribe(path: string, listener: StreamListener): () => void;
  /** Clears a latched unauthorized state after in-app re-authentication. */
  resetSession?(): void;
}
