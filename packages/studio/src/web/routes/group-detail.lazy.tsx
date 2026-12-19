import { useState } from 'react';
import { Trash2 } from 'lucide-react';
import { useMutation, useQuery, useQueryClient } from '@tanstack/react-query';
import { createLazyRoute, useNavigate } from '@tanstack/react-router';
import type { GroupOffsetResetTarget } from '../../shared/contracts/group';
import { PageLayout } from '../components/layout/page';
import { LagDiagnostics } from '../components/groups/lag-diagnostics';
import { ResetOffsetsDialog } from '../components/groups/reset-dialog';
import { Button } from '../components/ui/button';
import { ConfirmDialog } from '../components/ui/confirm-dialog';
import {
  DataTable,
  DataTableBody,
  DataTableCell,
  DataTableHead,
  DataTableHeader,
  DataTableHeaderRow,
  DataTableRow,
} from '../components/ui/data-table';
import { ErrorState } from '../components/ui/error-state';
import { HorizontalScrollRegion } from '../components/ui/horizontal-scroll-region';
import { Skeleton } from '../components/ui/skeleton';
import { deleteGroup, getGroup, groupQueryKeys, resetGroupOffsets } from '../lib/groups-api';

export const Route = createLazyRoute('/groups/$groupId')({
  component: GroupDetailPage,
});

function GroupDetailPage() {
  const { groupId } = Route.useParams();
  const navigate = useNavigate();
  const queryClient = useQueryClient();
  const [resetOpen, setResetOpen] = useState(false);

  const { data, isPending, isError, error, refetch } = useQuery({
    queryKey: groupQueryKeys.detail(groupId),
    queryFn: () => getGroup(groupId),
  });

  const resetMutation = useMutation({
    mutationFn: ({ topic, partitions }: { topic: string; partitions: readonly GroupOffsetResetTarget[] }) =>
      resetGroupOffsets(groupId, { topic, partitions: [...partitions] }),
    onSuccess: async () => {
      setResetOpen(false);
      await queryClient.invalidateQueries({ queryKey: groupQueryKeys.detail(groupId) });
    },
  });

  const deleteMutation = useMutation({
    mutationFn: () => deleteGroup(groupId),
    onSuccess: async () => {
      await queryClient.invalidateQueries({ queryKey: groupQueryKeys.list() });
      void navigate({ to: '/groups' });
    },
  });

  return (
    <PageLayout>
      <section aria-label={`Consumer group ${groupId}`} className="flex flex-col gap-6">
        {isPending && (
          <div className="flex flex-col gap-6" role="status" aria-busy="true">
            <span className="sr-only">Loading consumer group…</span>
            <Skeleton className="h-40 w-full rounded-xl" />
            <Skeleton className="h-64 w-full rounded-xl" />
          </div>
        )}
        {isError && (
          <div className="rounded-xl border border-border">
            <ErrorState title="Could not load this group" error={error} onRetry={() => void refetch()} />
          </div>
        )}

        {data && (
          <>
            <div className="rounded-xl border border-border bg-card p-4 text-card-foreground">
              <div className="flex flex-wrap items-center justify-between gap-3">
                <h2 className="text-sm font-semibold">State: {data.state}</h2>
                <Button type="button" variant="outline" size="sm" onClick={() => setResetOpen(true)}>
                  Reset offsets
                </Button>
              </div>
              <dl className="mt-3 grid grid-cols-2 gap-3 text-sm sm:grid-cols-4">
                <div>
                  <dt className="text-xs text-muted-foreground">Protocol</dt>
                  <dd>{data.protocolType}</dd>
                </div>
                <div>
                  <dt className="text-xs text-muted-foreground">Assignor</dt>
                  <dd>{data.assignorName || '—'}</dd>
                </div>
                <div>
                  <dt className="text-xs text-muted-foreground">Members</dt>
                  <dd className="tabular-nums">{data.members.length}</dd>
                </div>
              </dl>
            </div>

            <div className="rounded-xl border border-border bg-card p-4 text-card-foreground">
              <h2 className="text-sm font-semibold">Members</h2>
              <HorizontalScrollRegion label="Members table" className="mt-3">
                <DataTable>
                  <DataTableHeader>
                    <DataTableHeaderRow>
                      <DataTableHead>Member</DataTableHead>
                      <DataTableHead>Client</DataTableHead>
                      <DataTableHead>Host</DataTableHead>
                      <DataTableHead>Assigned partitions</DataTableHead>
                    </DataTableHeaderRow>
                  </DataTableHeader>
                  <DataTableBody>
                    {data.members.map((member) => (
                      <DataTableRow key={member.memberId}>
                        <DataTableCell className="font-mono text-xs">{member.memberId}</DataTableCell>
                        <DataTableCell>{member.clientId}</DataTableCell>
                        <DataTableCell>{member.clientHost}</DataTableCell>
                        <DataTableCell>
                          {member.assignedTopicPartitions
                            .map((entry) => `${entry.topic} [${entry.partitions.join(', ')}]`)
                            .join('; ') || '—'}
                        </DataTableCell>
                      </DataTableRow>
                    ))}
                  </DataTableBody>
                </DataTable>
              </HorizontalScrollRegion>
            </div>

            <div className="rounded-xl border border-border bg-card p-4 text-card-foreground">
              <h2 className="text-sm font-semibold">Partition lag</h2>
              <HorizontalScrollRegion label="Partition lag table" className="mt-3">
                <DataTable>
                  <DataTableHeader>
                    <DataTableHeaderRow>
                      <DataTableHead>Topic</DataTableHead>
                      <DataTableHead numeric>Partition</DataTableHead>
                      <DataTableHead numeric>Committed</DataTableHead>
                      <DataTableHead numeric>Log end</DataTableHead>
                      <DataTableHead numeric>Lag</DataTableHead>
                    </DataTableHeaderRow>
                  </DataTableHeader>
                  <DataTableBody>
                    {data.partitionLag.map((row) => (
                      <DataTableRow key={`${row.topic}:${String(row.partition)}`}>
                        <DataTableCell>{row.topic}</DataTableCell>
                        <DataTableCell numeric>{row.partition}</DataTableCell>
                        <DataTableCell numeric>{row.committedOffset ?? '—'}</DataTableCell>
                        <DataTableCell numeric>{row.logEndOffset}</DataTableCell>
                        <DataTableCell numeric>{row.lag ?? '—'}</DataTableCell>
                      </DataTableRow>
                    ))}
                  </DataTableBody>
                </DataTable>
              </HorizontalScrollRegion>
            </div>

            <LagDiagnostics groupId={groupId} />

            <div className="rounded-xl border border-destructive/30 bg-card p-4 text-card-foreground">
              <h2 className="text-sm font-semibold">Delete this group</h2>
              <p className="mt-1 text-sm wrap-anywhere text-muted-foreground">
                Permanently deletes <span className="font-medium text-foreground">{groupId}</span> and its committed
                offsets. This cannot be undone.
              </p>
              <div className="mt-3">
                <ConfirmDialog
                  trigger={
                    <Button type="button" variant="destructive">
                      <Trash2 className="size-4" aria-hidden="true" />
                      Delete group
                    </Button>
                  }
                  title={`Delete "${groupId}"?`}
                  description="This permanently deletes the group and its committed offsets. This cannot be undone."
                  confirmValue={groupId}
                  confirmLabel="Delete group"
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

            <ResetOffsetsDialog
              open={resetOpen}
              onOpenChange={setResetOpen}
              partitionLag={data.partitionLag}
              pending={resetMutation.isPending}
              onConfirm={(topic, partitions) => resetMutation.mutate({ topic, partitions })}
            />
            {resetMutation.isError && (
              <p className="text-sm text-destructive" role="alert">
                {resetMutation.error.message}
              </p>
            )}
          </>
        )}
      </section>
    </PageLayout>
  );
}
