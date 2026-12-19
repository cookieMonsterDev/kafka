import { useDeferredValue, useEffect, useEffectEvent, useMemo, useRef, useState } from 'react';
import { Download, Inbox, Play } from 'lucide-react';
import { useQuery } from '@tanstack/react-query';
import { createLazyRoute } from '@tanstack/react-router';
import { downloadMessagesAsJsonl } from '../components/messages/export';
import { MESSAGE_DETAIL_SELECTOR, MessageDetailRail } from '../components/messages/detail-rail';
import { MessagesEmptyState } from '../components/messages/empty-state';
import { MessageFilters, type MessageFiltersValue } from '../components/messages/filters';
import { focusMessageRow, messageKey, MessagesTable } from '../components/messages/table';
import { TopicPicker } from '../components/producer/topic-picker';
import { PageLayout } from '../components/layout/page';
import { Button } from '../components/ui/button';
import { EmptyState } from '../components/ui/empty-state';
import { ErrorState } from '../components/ui/error-state';
import { Sheet, SheetContent, SheetTitle } from '../components/ui/sheet';
import { Skeleton } from '../components/ui/skeleton';
import { Tabs, TabsContent, TabsList, TabsTrigger } from '../components/ui/tabs';
import { matchesSearch } from '../lib/decoded-message';
import { listMessages, messagesQueryKeys, tailUrl } from '../lib/messages-api';
import { useMessageTail } from '../lib/sse';
import { getTopic, topicQueryKeys } from '../lib/topics-api';
import { useMediaQuery } from '../lib/use-media-query';
import {
  MESSAGES_SEARCH_DEFAULTS,
  sessionStorageOrNull,
  storeMessagesSearch,
  type MessagesMode,
  type MessagesSearch,
} from './messages';

export const Route = createLazyRoute('/messages')({
  component: MessagesPage,
});

const HISTORY_LIMIT = 200;
/** The width at which the detail rail fits beside the table; below it, the detail opens in a sheet. */
const WIDE_QUERY = '(min-width: 1280px)';
/** How long the filter field waits after the last keystroke before writing it to the URL. */
const FILTER_URL_DELAY_MS = 300;

function isEditableTarget(target: EventTarget | null): boolean {
  return (
    target instanceof HTMLElement &&
    (target.isContentEditable || target.closest('input, textarea, select, [role="combobox"]') !== null)
  );
}

/** `value`, or `undefined` when it is the default, so the URL carries only what differs. */
function unlessDefault<T>(value: T, fallback: T): T | undefined {
  return value === fallback ? undefined : value;
}

interface Selection {
  readonly topic: string;
  readonly key: string;
}

function MessagesPage() {
  const urlState = Route.useSearch();
  const navigate = Route.useNavigate();
  const topic = urlState.topic ?? null;
  const mode = urlState.mode ?? MESSAGES_SEARCH_DEFAULTS.mode;
  const isWide = useMediaQuery(WIDE_QUERY);

  // Filters, decoder, and topic live in the URL; replacing the entry keeps Back for leaving the page.
  function updateSearch(patch: Partial<MessagesSearch>): void {
    void navigate({ search: (previous) => ({ ...previous, ...patch }), replace: true });
  }
  const writeFilterToUrl = useEffectEvent((text: string) => updateSearch({ q: text === '' ? undefined : text }));

  // The filter field updates on every keystroke and reaches the URL once typing pauses.
  const urlFilterText = urlState.q ?? '';
  const [filterText, setFilterText] = useState(urlFilterText);
  const writtenFilterText = useRef(urlFilterText);
  useEffect(() => {
    // Only a change from outside (Back, a link) resets the field, not the echo of our own write.
    if (urlFilterText === writtenFilterText.current) return;
    writtenFilterText.current = urlFilterText;
    setFilterText(urlFilterText);
  }, [urlFilterText]);
  useEffect(() => {
    if (filterText === writtenFilterText.current) return;
    const timer = setTimeout(() => {
      writtenFilterText.current = filterText;
      writeFilterToUrl(filterText);
    }, FILTER_URL_DELAY_MS);
    return () => clearTimeout(timer);
  }, [filterText]);

  useEffect(() => {
    const storage = sessionStorageOrNull();
    if (storage !== null) storeMessagesSearch(storage, urlState);
  }, [urlState]);

  const filters: MessageFiltersValue = {
    partition: urlState.partition ?? null,
    from: urlState.from ?? MESSAGES_SEARCH_DEFAULTS.from,
    search: filterText,
    decoder: urlState.decoder ?? MESSAGES_SEARCH_DEFAULTS.decoder,
  };

  function setFilters(next: MessageFiltersValue): void {
    setFilterText(next.search);
    // A keystroke in the filter field changes nothing else; navigating anyway would reload the route each time.
    if (next.partition === filters.partition && next.from === filters.from && next.decoder === filters.decoder) return;
    updateSearch({
      partition: next.partition ?? undefined,
      from: unlessDefault(next.from, MESSAGES_SEARCH_DEFAULTS.from),
      decoder: unlessDefault(next.decoder, MESSAGES_SEARCH_DEFAULTS.decoder),
    });
  }

  function setMode(next: MessagesMode): void {
    updateSearch({ mode: unlessDefault(next, MESSAGES_SEARCH_DEFAULTS.mode) });
  }

  // A selection belongs to one topic: partition and offset pairs repeat across topics.
  const [selection, setSelection] = useState<Selection | null>(null);
  const selectedKey = selection !== null && selection.topic === topic ? selection.key : null;
  const lastSelectedKey = useRef<string | null>(null);

  function selectKey(key: string | null): void {
    if (key !== null) lastSelectedKey.current = key;
    setSelection(key === null || topic === null ? null : { topic, key });
  }

  const topicDetail = useQuery({
    queryKey: topic === null ? topicQueryKeys.all : topicQueryKeys.detail(topic),
    queryFn: () => getTopic(topic ?? ''),
    enabled: topic !== null,
  });
  const partitions = useMemo(
    () => (topicDetail.data?.partitions ?? []).map((partition) => partition.partitionIndex).sort((a, b) => a - b),
    [topicDetail.data],
  );

  const historyQuery = useQuery({
    queryKey: messagesQueryKeys.page(topic ?? '', {
      partition: filters.partition ?? undefined,
      from: filters.from,
      limit: HISTORY_LIMIT,
    }),
    queryFn: () =>
      listMessages(topic ?? '', {
        partition: filters.partition ?? undefined,
        from: filters.from,
        limit: HISTORY_LIMIT,
      }),
    enabled: topic !== null && mode === 'history',
  });

  const tail = useMessageTail(
    topic !== null && mode === 'live' ? tailUrl(topic, filters.partition ?? undefined) : null,
  );

  const messages = mode === 'history' ? (historyQuery.data?.messages ?? []) : tail.messages;
  // Typing re-renders the search field right away; filtering by the new text follows in a render React can interrupt.
  const deferredFilter = useDeferredValue(filterText);
  const filtered = useMemo(
    () => messages.filter((message) => matchesSearch(message, deferredFilter, filters.decoder)),
    [messages, deferredFilter, filters.decoder],
  );
  const selected = filtered.find((message) => messageKey(message) === selectedKey) ?? null;

  function closeDetail(): void {
    // Closing from inside the rail would drop focus to <body> as the rail unmounts. The sheet returns focus itself.
    if (isWide && selectedKey !== null && document.activeElement?.closest(MESSAGE_DETAIL_SELECTOR) != null) {
      focusMessageRow(selectedKey);
    }
    setSelection(null);
  }

  // The sheet below `xl` handles Escape itself; beside the table, Escape anywhere outside a field closes the detail.
  const detailOpen = selected !== null;
  const onEscape = useEffectEvent(closeDetail);
  useEffect(() => {
    if (!isWide || !detailOpen) return;
    function handleKeyDown(event: KeyboardEvent): void {
      // Radix marks an Escape it used to close a dialog or menu as handled.
      if (event.key !== 'Escape' || event.defaultPrevented || isEditableTarget(event.target)) return;
      onEscape();
    }
    document.addEventListener('keydown', handleKeyDown);
    return () => document.removeEventListener('keydown', handleKeyDown);
  }, [isWide, detailOpen]);

  const detail =
    topic !== null && selected !== null ? (
      <MessageDetailRail topic={topic} message={selected} decoder={filters.decoder} onClose={closeDetail} />
    ) : null;

  const toolbar = (
    <div className="flex w-full min-w-0 flex-wrap items-center gap-2">
      <TopicPicker
        value={topic}
        // Partitions differ between topics; the other filters carry over.
        onChange={(next) => updateSearch({ topic: next ?? undefined, partition: undefined })}
      />
      <TabsList size="sm" aria-label="Messages mode" className="shrink-0">
        <TabsTrigger value="history">History</TabsTrigger>
        <TabsTrigger value="live">
          <Play className="size-3.5" aria-hidden="true" />
          Live
        </TabsTrigger>
      </TabsList>
      <Button
        type="button"
        variant="outline"
        size="sm"
        className="ml-auto shrink-0 max-sm:w-8 max-sm:gap-0 max-sm:px-0"
        disabled={filtered.length === 0}
        onClick={() => void downloadMessagesAsJsonl(filtered, filters.decoder, `${topic ?? 'messages'}.jsonl`)}
      >
        <Download className="size-4" aria-hidden="true" />
        <span className="max-sm:sr-only">Export</span>
      </Button>
    </div>
  );

  return (
    <Tabs
      value={mode}
      onValueChange={(next) => setMode(next as MessagesMode)}
      className="flex min-h-0 min-w-0 flex-1 flex-col"
    >
      <PageLayout
        toolbar={toolbar}
        rail={isWide && detail !== null ? detail : undefined}
        railLabel="Message detail"
        fill
      >
        <TabsContent value={mode} className="flex min-h-0 flex-1 flex-col">
          {/* The table takes the height left under the filters, down to a minimum below which the page scrolls. */}
          <section aria-label="Messages" className="flex min-h-80 flex-1 flex-col gap-4">
            {topic !== null && (
              <MessageFilters
                value={filters}
                onChange={setFilters}
                partitions={partitions}
                showFrom={mode === 'history'}
                historyLimit={HISTORY_LIMIT}
              />
            )}

            {topic === null && (
              <EmptyState
                icon={Inbox}
                title="Choose a topic"
                description="Pick a topic above to browse or tail its messages."
              />
            )}

            {topic !== null && mode === 'history' && historyQuery.isPending && (
              <div
                className="flex flex-col gap-1 overflow-hidden rounded-xl border border-border p-2"
                role="status"
                aria-busy="true"
              >
                <span className="sr-only">Loading messages…</span>
                {[0, 1, 2, 3, 4, 5].map((row) => (
                  <Skeleton key={row} className="h-9 w-full" />
                ))}
              </div>
            )}
            {topic !== null && mode === 'history' && historyQuery.isError && (
              <div className="rounded-xl border border-border">
                <ErrorState
                  title="Could not load messages"
                  error={historyQuery.error}
                  onRetry={() => void historyQuery.refetch()}
                />
              </div>
            )}
            {topic !== null && mode === 'live' && tail.error !== null && (
              <div className="rounded-xl border border-destructive/30">
                <ErrorState title="The live tail stopped" error={tail.error} />
              </div>
            )}

            {topic !== null && (mode === 'history' ? historyQuery.data !== undefined : true) && (
              <MessagesTable
                mode={mode}
                filtered={filtered}
                decoder={filters.decoder}
                selectedKey={selectedKey}
                onSelectKey={selectKey}
                droppedCount={tail.droppedCount}
                missedRanges={tail.missedRanges}
                emptyState={
                  <MessagesEmptyState
                    topic={topic}
                    mode={mode}
                    from={filters.from}
                    partition={filters.partition}
                    search={filters.search}
                    totalMessages={messages.length}
                    onClearFilter={() => setFilterText('')}
                    onLoadFromEarliest={() => updateSearch({ from: 'earliest' })}
                    onSwitchToLive={() => setMode('live')}
                  />
                }
              />
            )}
          </section>
        </TabsContent>
      </PageLayout>
      {!isWide && (
        <Sheet
          open={detail !== null}
          onOpenChange={(open) => {
            if (!open) closeDetail();
          }}
        >
          <SheetContent
            side="right"
            showClose={false}
            aria-describedby={undefined}
            className="w-full max-w-lg overflow-y-auto"
            onCloseAutoFocus={(event) => {
              const key = lastSelectedKey.current;
              if (key === null) return;
              event.preventDefault();
              focusMessageRow(key);
            }}
          >
            <SheetTitle className="sr-only">Message detail</SheetTitle>
            {detail}
          </SheetContent>
        </Sheet>
      )}
    </Tabs>
  );
}
