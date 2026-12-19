import { createRoute, redirect } from '@tanstack/react-router';
import type { MessagesFrom } from '../components/messages/filters';
import { MESSAGE_DECODERS, type MessageDecoder } from '../lib/message-decoders';
import { rootRoute } from './root';

export type MessagesMode = 'history' | 'live';

/**
 * The Messages page state, kept in the URL so it survives navigating away and back, reloads, and
 * shared links. A field left out takes its value from {@link MESSAGES_SEARCH_DEFAULTS}, or means
 * "none" when it has no default.
 */
export interface MessagesSearch {
  /** Prefills the topic picker — the board's "Tail this topic" and topic detail's "Browse messages" actions link in with this. */
  readonly topic?: string;
  /** Opens directly in live tail or history mode. */
  readonly mode?: MessagesMode;
  /** Reads or tails one partition; every partition when omitted. */
  readonly partition?: number;
  /** History mode only — where the page read starts. */
  readonly from?: MessagesFrom;
  /** Client-side filter text over the decoded key, value, and header values. */
  readonly q?: string;
  readonly decoder?: MessageDecoder;
}

export const MESSAGES_SEARCH_DEFAULTS = {
  mode: 'history',
  from: 'latest',
  decoder: 'utf8',
} as const satisfies Required<Pick<MessagesSearch, 'mode' | 'from' | 'decoder'>>;

/** Versioned sessionStorage key for the last Messages search, restored when the page opens without one. */
export const MESSAGES_SEARCH_STORAGE_KEY = 'kafka-studio-messages-search:v1';

export function validateMessagesSearch(search: Record<string, unknown>): MessagesSearch {
  const { topic, mode, partition, from, q, decoder } = search;
  return {
    topic: typeof topic === 'string' ? topic : undefined,
    mode: mode === 'live' || mode === 'history' ? mode : undefined,
    partition:
      typeof partition === 'number' && Number.isSafeInteger(partition) && partition >= 0 ? partition : undefined,
    from: from === 'earliest' || from === 'latest' ? from : undefined,
    q: typeof q === 'string' && q !== '' ? q : undefined,
    decoder: MESSAGE_DECODERS.find((option) => option.value === decoder)?.value,
  };
}

function isEmptySearch(search: MessagesSearch): boolean {
  return Object.values(search).every((value) => value === undefined);
}

/** The last stored search with a topic, or `undefined` when storage is empty, unreadable, or blocked. */
export function readStoredMessagesSearch(storage: Pick<Storage, 'getItem'>): MessagesSearch | undefined {
  try {
    const raw: unknown = JSON.parse(storage.getItem(MESSAGES_SEARCH_STORAGE_KEY) ?? 'null');
    if (typeof raw !== 'object' || raw === null) return undefined;
    const search = validateMessagesSearch(raw as Record<string, unknown>);
    return search.topic === undefined ? undefined : search;
  } catch {
    return undefined;
  }
}

/** Remembers `search` for this tab when it names a topic. Storage errors are ignored: the URL still holds the state. */
export function storeMessagesSearch(storage: Pick<Storage, 'setItem'>, search: MessagesSearch): void {
  if (search.topic === undefined) return;
  try {
    storage.setItem(MESSAGES_SEARCH_STORAGE_KEY, JSON.stringify(search));
  } catch {
    // Private mode or a full quota.
  }
}

/** This tab's sessionStorage, or `null` where reading the global throws (blocked site data). */
export function sessionStorageOrNull(): Storage | null {
  try {
    return typeof sessionStorage === 'undefined' ? null : sessionStorage;
  } catch {
    return null;
  }
}

export const messagesRoute = createRoute({
  getParentRoute: () => rootRoute,
  path: '/messages',
  validateSearch: validateMessagesSearch,
  // A bare `/messages` (the sidebar, the command palette, a typed URL) reopens this tab's last topic and filters.
  beforeLoad: ({ search }) => {
    if (!isEmptySearch(search)) return;
    const storage = sessionStorageOrNull();
    const stored = storage === null ? undefined : readStoredMessagesSearch(storage);
    if (stored !== undefined) redirect({ to: '/messages', search: stored, replace: true, throw: true });
  },
}).lazy(() => import('./messages.lazy').then((module) => module.Route));
