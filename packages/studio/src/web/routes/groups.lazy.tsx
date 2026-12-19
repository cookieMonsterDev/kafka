import { useMemo, useState } from 'react';
import { SearchX, Users } from 'lucide-react';
import { useQuery } from '@tanstack/react-query';
import { createLazyRoute } from '@tanstack/react-router';
import { GroupsTable, type GroupDetailRoute, type GroupsTableRows } from '../components/groups/groups-table';
import { PageLayout } from '../components/layout/page';
import { Button } from '../components/ui/button';
import { EmptyState } from '../components/ui/empty-state';
import { ErrorState } from '../components/ui/error-state';
import { Input } from '../components/ui/input';
import { Skeleton } from '../components/ui/skeleton';
import { Tabs, TabsContent, TabsList, TabsTrigger } from '../components/ui/tabs';
import type { GroupListEntry } from '../../shared/contracts/group';
import {
  groupQueryKeys,
  listGroupSummaries,
  listShareGroups,
  listStreamsGroups,
  shareGroupQueryKeys,
  streamsGroupQueryKeys,
} from '../lib/groups-api';

export const Route = createLazyRoute('/groups')({
  component: GroupsPage,
});

type GroupKind = 'consumer' | 'share' | 'streams';

const KIND_LABEL: Record<GroupKind, string> = {
  consumer: 'Consumer groups',
  share: 'Share groups',
  streams: 'Streams groups',
};
const KIND_ROUTE: Record<GroupKind, GroupDetailRoute> = {
  consumer: '/groups/$groupId',
  share: '/share-groups/$groupId',
  streams: '/streams-groups/$groupId',
};

// Share and streams groups are listed by id; consumer groups come with their figures, from a query
// of their own so its heavier request is never sent for the other tabs.
const PLAIN_LIST_QUERY: Record<
  Exclude<GroupKind, 'consumer'>,
  {
    readonly queryKey: readonly string[];
    readonly queryFn: () => Promise<{ readonly groups: readonly GroupListEntry[] }>;
  }
> = {
  share: { queryKey: shareGroupQueryKeys.list(), queryFn: listShareGroups },
  streams: { queryKey: streamsGroupQueryKeys.list(), queryFn: listStreamsGroups },
};

function matching<T extends GroupListEntry>(groups: readonly T[] | undefined, search: string): readonly T[] {
  const query = search.trim().toLowerCase();
  if (groups === undefined || query === '') return groups ?? [];
  return groups.filter((group) => group.groupId.toLowerCase().includes(query));
}

function GroupsPage() {
  const [kind, setKind] = useState<GroupKind>('consumer');
  const [search, setSearch] = useState('');

  const summaries = useQuery({
    queryKey: groupQueryKeys.summaries(),
    queryFn: listGroupSummaries,
    enabled: kind === 'consumer',
  });
  // On the consumer tab this query stays idle; the key it holds there is never fetched.
  const plainKind = kind === 'consumer' ? 'share' : kind;
  const plain = useQuery({ ...PLAIN_LIST_QUERY[plainKind], enabled: kind !== 'consumer' });
  const { data, isPending, isError, error, refetch } = kind === 'consumer' ? summaries : plain;

  const rows = useMemo(
    (): GroupsTableRows =>
      kind === 'consumer'
        ? { kind: 'summary', groups: matching(summaries.data?.groups, search) }
        : { kind: 'plain', groups: matching(plain.data?.groups, search) },
    [kind, summaries.data, plain.data, search],
  );

  const toolbar = (
    <>
      <TabsList aria-label="Group type">
        {(Object.keys(KIND_LABEL) as GroupKind[]).map((value) => (
          <TabsTrigger key={value} value={value}>
            {KIND_LABEL[value]}
          </TabsTrigger>
        ))}
      </TabsList>
      <label className="flex min-w-0 flex-1 items-center sm:max-w-xs">
        <span className="sr-only">Filter {KIND_LABEL[kind].toLowerCase()}</span>
        <Input
          type="search"
          placeholder="Filter groups…"
          value={search}
          onChange={(event) => setSearch(event.target.value)}
        />
      </label>
    </>
  );

  return (
    <Tabs
      value={kind}
      onValueChange={(value) => setKind(value as GroupKind)}
      className="flex min-h-0 min-w-0 flex-1 flex-col"
    >
      <PageLayout toolbar={toolbar}>
        <TabsContent value={kind}>
          <section aria-label={KIND_LABEL[kind]} className="flex flex-col gap-4">
            {isPending && (
              <div
                className="flex flex-col gap-1 overflow-hidden rounded-xl border border-border p-2"
                role="status"
                aria-busy="true"
              >
                <span className="sr-only">Loading {KIND_LABEL[kind].toLowerCase()}…</span>
                {[0, 1, 2, 3].map((row) => (
                  <Skeleton key={row} className="h-10 w-full" />
                ))}
              </div>
            )}
            {isError && (
              <div className="rounded-xl border border-border">
                <ErrorState
                  title={`Could not load ${KIND_LABEL[kind].toLowerCase()}`}
                  error={error}
                  onRetry={() => void refetch()}
                />
              </div>
            )}

            {data &&
              (rows.groups.length === 0 ? (
                <div className="rounded-xl border border-border">
                  {search.trim() === '' ? (
                    <EmptyState
                      icon={Users}
                      title={`No ${KIND_LABEL[kind].toLowerCase()} yet`}
                      description="Nothing is consuming from this cluster right now."
                    />
                  ) : (
                    <EmptyState
                      icon={SearchX}
                      title={`No groups match “${search}”`}
                      action={
                        <Button type="button" variant="outline" size="sm" onClick={() => setSearch('')}>
                          Clear filter
                        </Button>
                      }
                    />
                  )}
                </div>
              ) : (
                <GroupsTable {...rows} label={KIND_LABEL[kind]} to={KIND_ROUTE[kind]} />
              ))}
          </section>
        </TabsContent>
      </PageLayout>
    </Tabs>
  );
}
