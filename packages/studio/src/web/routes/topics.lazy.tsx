import { useMemo, useState } from 'react';
import { Layers, Plus, SearchX } from 'lucide-react';
import { useQuery } from '@tanstack/react-query';
import { createLazyRoute, useNavigate } from '@tanstack/react-router';
import { PageLayout } from '../components/layout/page';
import { CreateTopicDialog } from '../components/topics/create-topic-dialog';
import { TopicsTable } from '../components/topics/topics-table';
import { Button } from '../components/ui/button';
import { EmptyState } from '../components/ui/empty-state';
import { ErrorState } from '../components/ui/error-state';
import { Input } from '../components/ui/input';
import { Skeleton } from '../components/ui/skeleton';
import { listTopics, topicQueryKeys } from '../lib/topics-api';

export const Route = createLazyRoute('/topics')({
  component: TopicsPage,
});

function TopicsPage() {
  const navigate = useNavigate();
  const [search, setSearch] = useState('');
  const [createOpen, setCreateOpen] = useState(false);

  const { data, isPending, isError, error, refetch } = useQuery({
    queryKey: topicQueryKeys.list(),
    queryFn: listTopics,
  });

  const filtered = useMemo(() => {
    const topics = data?.topics ?? [];
    const query = search.trim().toLowerCase();
    return query === '' ? topics : topics.filter((topic) => topic.name.toLowerCase().includes(query));
  }, [data, search]);

  const toolbar = (
    <>
      <label className="flex min-w-0 flex-1 items-center sm:max-w-xs">
        <span className="sr-only">Filter topics</span>
        <Input
          type="search"
          placeholder="Filter topics…"
          value={search}
          onChange={(event) => setSearch(event.target.value)}
        />
      </label>
      <Button type="button" className="max-sm:w-9 max-sm:gap-0 max-sm:px-0" onClick={() => setCreateOpen(true)}>
        <Plus className="size-4" aria-hidden="true" />
        <span className="max-sm:sr-only">Create topic</span>
      </Button>
    </>
  );

  return (
    <PageLayout toolbar={toolbar}>
      <section aria-label="Topics" className="flex flex-col gap-4">
        <CreateTopicDialog
          open={createOpen}
          onOpenChange={setCreateOpen}
          onCreated={(topic) => void navigate({ to: '/topics/$name', params: { name: topic } })}
        />

        {isPending && (
          <div
            className="flex flex-col gap-1 overflow-hidden rounded-xl border border-border p-2"
            role="status"
            aria-busy="true"
          >
            <span className="sr-only">Loading topics…</span>
            {[0, 1, 2, 3, 4, 5].map((row) => (
              <Skeleton key={row} className="h-10 w-full" />
            ))}
          </div>
        )}
        {isError && (
          <div className="rounded-xl border border-border">
            <ErrorState title="Could not load topics" error={error} onRetry={() => void refetch()} />
          </div>
        )}

        {data && (
          <TopicsTable
            topics={filtered}
            emptyState={
              search.trim() === '' ? (
                <EmptyState
                  icon={Layers}
                  title="No topics yet"
                  description="Nothing has been created on this cluster."
                  action={
                    <Button type="button" variant="outline" size="sm" onClick={() => setCreateOpen(true)}>
                      Create the first topic
                    </Button>
                  }
                />
              ) : (
                <EmptyState
                  icon={SearchX}
                  title={`No topics match “${search}”`}
                  action={
                    <Button type="button" variant="outline" size="sm" onClick={() => setSearch('')}>
                      Clear filter
                    </Button>
                  }
                />
              )
            }
          />
        )}
      </section>
    </PageLayout>
  );
}
