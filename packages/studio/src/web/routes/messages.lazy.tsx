import { useDeferredValue, useEffect, useMemo, useState } from 'react';
import { Download, Inbox, Play } from 'lucide-react';
import { useQuery } from '@tanstack/react-query';
import { createLazyRoute } from '@tanstack/react-router';
import { downloadMessagesAsJsonl } from '../components/messages/export';
import { MessageDetailRail } from '../components/messages/detail-rail';
import { MessagesEmptyState } from '../components/messages/empty-state';
import { MessageFilters, type MessageFiltersValue } from '../components/messages/filters';
import { messageKey, MessagesTable } from '../components/messages/table';
import { TopicPicker } from '../components/producer/topic-picker';
import { PageLayout } from '../components/layout/page';
import { Button } from '../components/ui/button';
import { EmptyState } from '../components/ui/empty-state';
import { ErrorState } from '../components/ui/error-state';
import { Skeleton } from '../components/ui/skeleton';
import { Tabs, TabsContent, TabsList, TabsTrigger } from '../components/ui/tabs';
import { matchesSearch } from '../lib/decoded-message';
import { listMessages, messagesQueryKeys, tailUrl } from '../lib/messages-api';
import { useMessageTail } from '../lib/sse';
import { getTopic, topicQueryKeys } from '../lib/topics-api';
import type { MessagesMode } from './messages';

export const Route = createLazyRoute('/messages')({
  component: MessagesPage,
});

const HISTORY_LIMIT = 200;

function MessagesPage() {
  const { topic: initialTopic, mode: initialMode } = Route.useSearch();
  const [topic, setTopic] = useState<string | null>(initialTopic ?? null);
  const [mode, setMode] = useState<MessagesMode>(initialMode ?? 'history');
  const [filters, setFilters] = useState<MessageFiltersValue>({
    partition: null,
    from: 'latest',
    search: '',
    decoder: 'utf8',
  });
  const [selectedKey, setSelectedKey] = useState<string | null>(null);

  useEffect(() => {
    setTopic(initialTopic ?? null);
    setSelectedKey(null);
  }, [initialTopic]);

  useEffect(() => {
    setMode(initialMode ?? 'history');
  }, [initialMode]);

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
  const search = useDeferredValue(filters.search);
  const filtered = useMemo(
    () => messages.filter((message) => matchesSearch(message, search, filters.decoder)),
    [messages, search, filters.decoder],
  );
  const selected = filtered.find((message) => messageKey(message) === selectedKey) ?? null;

  const rail =
    topic !== null && selected !== null ? (
      <MessageDetailRail topic={topic} message={selected} decoder={filters.decoder} />
    ) : undefined;

  const toolbar = (
    <div className="flex w-full min-w-0 flex-wrap items-center gap-2">
      <TopicPicker
        value={topic}
        onChange={(next) => {
          setTopic(next);
          setSelectedKey(null);
        }}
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
      <PageLayout toolbar={toolbar} rail={rail} railLabel="Message detail">
        <TabsContent value={mode}>
          <section aria-label="Messages" className="flex flex-col gap-4">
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
                onSelectKey={setSelectedKey}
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
                    onClearFilter={() => setFilters((current) => ({ ...current, search: '' }))}
                    onLoadFromEarliest={() => setFilters((current) => ({ ...current, from: 'earliest' }))}
                    onSwitchToLive={() => setMode('live')}
                  />
                }
              />
            )}
          </section>
        </TabsContent>
      </PageLayout>
    </Tabs>
  );
}
