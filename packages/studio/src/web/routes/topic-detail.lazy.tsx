import { useId, useState } from 'react';
import { Inbox, Send, Trash2 } from 'lucide-react';
import { useMutation, useQuery, useQueryClient } from '@tanstack/react-query';
import { Link, createLazyRoute, useNavigate } from '@tanstack/react-router';
import { PageLayout } from '../components/layout/page';
import { ConfigEditor } from '../components/topics/config-editor';
import { Button } from '../components/ui/button';
import { ConfirmDialog } from '../components/ui/confirm-dialog';
import {
  DataTable,
  DataTableBody,
  DataTableCell,
  DataTableFooter,
  DataTableHead,
  DataTableHeader,
  DataTableHeaderRow,
  DataTableRow,
} from '../components/ui/data-table';
import { ErrorState } from '../components/ui/error-state';
import { HorizontalScrollRegion } from '../components/ui/horizontal-scroll-region';
import { Input } from '../components/ui/input';
import { Skeleton } from '../components/ui/skeleton';
import { addPartitions, alterTopicConfigs, deleteTopic, getTopic, topicQueryKeys } from '../lib/topics-api';
import { formatBytes } from '../lib/utils';

export const Route = createLazyRoute('/topics/$name')({
  component: TopicDetailPage,
});

function AddPartitionsControl({ topic, currentCount }: { readonly topic: string; readonly currentCount: number }) {
  const queryClient = useQueryClient();
  const inputId = useId();
  const [count, setCount] = useState(String(currentCount));

  const mutation = useMutation({
    mutationFn: (nextCount: number) => addPartitions(topic, { count: nextCount }),
    onSuccess: async () => {
      await queryClient.invalidateQueries({ queryKey: topicQueryKeys.detail(topic) });
      await queryClient.invalidateQueries({ queryKey: topicQueryKeys.list() });
    },
  });

  const parsed = Number(count);
  const isValid = Number.isInteger(parsed) && parsed > currentCount;

  return (
    <form
      className="flex items-end gap-2"
      onSubmit={(event) => {
        event.preventDefault();
        if (isValid) mutation.mutate(parsed);
      }}
    >
      <div className="flex flex-col gap-1.5">
        <label htmlFor={inputId} className="text-sm font-medium">
          New partition count
        </label>
        <Input
          id={inputId}
          type="number"
          min={currentCount + 1}
          step={1}
          value={count}
          onChange={(event) => setCount(event.target.value)}
          className="w-32"
        />
      </div>
      <Button type="submit" variant="outline" disabled={!isValid || mutation.isPending}>
        {mutation.isPending ? 'Raising…' : 'Add partitions'}
      </Button>
      {mutation.isError && (
        <p className="text-sm text-destructive" role="alert">
          {mutation.error.message}
        </p>
      )}
    </form>
  );
}

function TopicDetailPage() {
  const { name } = Route.useParams();
  const navigate = useNavigate();
  const queryClient = useQueryClient();

  const { data, isPending, isError, error, refetch } = useQuery({
    queryKey: topicQueryKeys.detail(name),
    queryFn: () => getTopic(name),
  });

  const configMutation = useMutation({
    mutationFn: (input: Parameters<typeof alterTopicConfigs>[1]) => alterTopicConfigs(name, input),
    onSuccess: () => queryClient.invalidateQueries({ queryKey: topicQueryKeys.detail(name) }),
  });

  const deleteMutation = useMutation({
    mutationFn: () => deleteTopic(name),
    onSuccess: async () => {
      await queryClient.invalidateQueries({ queryKey: topicQueryKeys.list() });
      void navigate({ to: '/topics' });
    },
  });

  return (
    <PageLayout
      toolbar={
        <div className="flex flex-wrap gap-2">
          <Button asChild variant="outline">
            <Link to="/messages" search={{ topic: name }}>
              <Inbox className="size-4" aria-hidden="true" />
              Browse messages
            </Link>
          </Button>
          <Button asChild>
            <Link to="/producer" search={{ topic: name }}>
              <Send className="size-4" aria-hidden="true" />
              Produce
            </Link>
          </Button>
        </div>
      }
    >
      <section aria-label={`Topic ${name}`} className="flex flex-col gap-6">
        {isPending && (
          <div className="flex flex-col gap-6" role="status" aria-busy="true">
            <span className="sr-only">Loading topic…</span>
            <Skeleton className="h-56 w-full rounded-xl" />
            <Skeleton className="h-72 w-full rounded-xl" />
          </div>
        )}
        {isError && (
          <div className="rounded-xl border border-border">
            <ErrorState title="Could not load this topic" error={error} onRetry={() => void refetch()} />
          </div>
        )}

        {data && (
          <>
            <div className="rounded-xl border border-border bg-card p-4 text-card-foreground">
              <h2 className="text-sm font-semibold">Partitions</h2>
              <HorizontalScrollRegion label="Partitions table, scroll horizontally for more columns" className="mt-3">
                <DataTable>
                  <DataTableHeader>
                    <DataTableHeaderRow>
                      <DataTableHead numeric>Partition</DataTableHead>
                      <DataTableHead numeric>Leader</DataTableHead>
                      <DataTableHead>Replicas</DataTableHead>
                      <DataTableHead>ISR</DataTableHead>
                      <DataTableHead numeric>Earliest</DataTableHead>
                      <DataTableHead numeric>Latest</DataTableHead>
                      <DataTableHead numeric>Size</DataTableHead>
                    </DataTableHeaderRow>
                  </DataTableHeader>
                  <DataTableBody>
                    {data.partitions.map((partition) => (
                      <DataTableRow key={partition.partitionIndex}>
                        <DataTableCell numeric>{partition.partitionIndex}</DataTableCell>
                        <DataTableCell numeric>{partition.leader}</DataTableCell>
                        <DataTableCell className="whitespace-nowrap tabular-nums">
                          {partition.replicas.join(', ')}
                        </DataTableCell>
                        <DataTableCell className="whitespace-nowrap tabular-nums">
                          {partition.isr.join(', ')}
                        </DataTableCell>
                        <DataTableCell numeric>{partition.earliestOffset ?? '—'}</DataTableCell>
                        <DataTableCell numeric>{partition.latestOffset ?? '—'}</DataTableCell>
                        <DataTableCell numeric>{formatBytes(partition.sizeBytes)}</DataTableCell>
                      </DataTableRow>
                    ))}
                  </DataTableBody>
                  {data.partitions.some((partition) => partition.sizeBytes !== null) && (
                    <DataTableFooter>
                      <tr className="border-t border-border text-xs text-muted-foreground">
                        <DataTableCell colSpan={6} className="text-right font-medium">
                          Total
                        </DataTableCell>
                        <DataTableCell numeric className="font-medium text-foreground">
                          {formatBytes(
                            String(
                              // `BigInt(0)`, not a `0n` literal: the React Compiler (`compiler: true` in
                              // vite.web.config.ts) drops a bare BigInt literal used this way, minifying it
                              // to `void 0` — the reduce then throws `Cannot mix BigInt and other types` on
                              // its first call, taking down the whole page for any topic with size data.
                              data.partitions.reduce(
                                (total, partition) => total + BigInt(partition.sizeBytes ?? '0'),
                                BigInt(0),
                              ),
                            ),
                          )}
                        </DataTableCell>
                      </tr>
                    </DataTableFooter>
                  )}
                </DataTable>
              </HorizontalScrollRegion>
              <div className="mt-4">
                <AddPartitionsControl topic={name} currentCount={data.partitions.length} />
              </div>
            </div>

            <div className="rounded-xl border border-border bg-card p-4 text-card-foreground">
              <h2 className="text-sm font-semibold">Configuration</h2>
              <div className="mt-3">
                <ConfigEditor
                  configs={data.configs}
                  pending={configMutation.isPending}
                  onSave={(input, options) => configMutation.mutate(input, options)}
                />
              </div>
              {configMutation.isError && (
                <p className="mt-2 text-sm text-destructive" role="alert">
                  {configMutation.error.message}
                </p>
              )}
            </div>

            {/*
              Destroying the topic belongs with the topic, at the end of it — not in the page
              toolbar, where it sat next to page-level controls and read as an ambient action.
            */}
            <div className="rounded-xl border border-destructive/30 bg-card p-4 text-card-foreground">
              <h2 className="text-sm font-semibold">Delete this topic</h2>
              <p className="mt-1 text-sm wrap-anywhere text-muted-foreground">
                Permanently deletes <span className="font-medium text-foreground">{name}</span> and every message in it.
                This cannot be undone.
              </p>
              <div className="mt-3">
                <ConfirmDialog
                  trigger={
                    <Button type="button" variant="destructive">
                      <Trash2 className="size-4" aria-hidden="true" />
                      Delete topic
                    </Button>
                  }
                  title={`Delete "${name}"?`}
                  description="This permanently deletes the topic and every message in it. This cannot be undone."
                  confirmValue={name}
                  confirmLabel="Delete topic"
                  pending={deleteMutation.isPending}
                  onConfirm={() => deleteMutation.mutate()}
                />
              </div>
              {deleteMutation.isError && (
                <p className="mt-2 text-sm text-destructive" role="alert">
                  {deleteMutation.error.message}
                </p>
              )}
            </div>
          </>
        )}
      </section>
    </PageLayout>
  );
}
