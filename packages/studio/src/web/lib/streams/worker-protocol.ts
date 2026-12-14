import type { StreamError } from './types';

/**
 * Messages a tab sends the stream worker over its `MessagePort`. `hello` comes first; subscription
 * ids are the tab's own and only need to be unique on that port.
 */
export type TabMessage =
  /** The tab's session token and base path; the worker shares one channel among tabs with the same pair. */
  | { readonly type: 'hello'; readonly token: string | null; readonly basePath?: string }
  /** The tab holds the Web Lock `name` until it goes away; the worker then drops its subscriptions. */
  | { readonly type: 'lock'; readonly name: string }
  | { readonly type: 'subscribe'; readonly id: number; readonly path: string }
  | { readonly type: 'unsubscribe'; readonly id: number }
  /** The tab re-authenticated after a 401; clear any latched rejection and reconnect the channel. */
  | { readonly type: 'reset' }
  /** The tab is leaving (or entering the back/forward cache): drop all of its subscriptions. */
  | { readonly type: 'goodbye' };

/** Messages the stream worker sends a tab. */
export type WorkerMessage =
  | { readonly type: 'open'; readonly id: number }
  | { readonly type: 'frame'; readonly id: number; readonly event: string; readonly data: unknown }
  | { readonly type: 'disconnect'; readonly id: number }
  | { readonly type: 'end'; readonly id: number }
  | { readonly type: 'error'; readonly id: number; readonly error: StreamError }
  /** The server rejected the tab's session token. */
  | { readonly type: 'unauthorized' }
  /** The worker cannot open streams (no `EventSource` in workers); the tab streams by itself. */
  | { readonly type: 'unsupported' };
