import { useQuery } from '@tanstack/react-query';
import { createLazyRoute } from '@tanstack/react-router';
import { PageLayout } from '../components/layout/page';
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
import { getShareGroup, shareGroupQueryKeys } from '../lib/groups-api';

export const Route = createLazyRoute('/share-groups/$groupId')({
  component: ShareGroupDetailPage,
});

/** Read-only, matching the API (§4): share groups (KIP-932) have no reset/delete route in this studio yet. */
function ShareGroupDetailPage() {
  const { groupId } = Route.useParams();

  const { data, isPending, isError, error, refetch } = useQuery({
    queryKey: shareGroupQueryKeys.detail(groupId),
    queryFn: () => getShareGroup(groupId),
  });

  return (
    <PageLayout>
      <section aria-label={`Share group ${groupId}`} className="flex flex-col gap-6">
        {isPending && (
          <div className="flex flex-col gap-6" role="status" aria-busy="true">
            <span className="sr-only">Loading share group…</span>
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
              <h2 className="text-sm font-semibold">State: {data.state}</h2>
              <p className="mt-1 text-sm text-muted-foreground">{data.members.length} member(s)</p>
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
                    </DataTableHeaderRow>
                  </DataTableHeader>
                  <DataTableBody>
                    {data.members.map((member) => (
                      <DataTableRow key={member.memberId}>
                        <DataTableCell className="font-mono text-xs">{member.memberId}</DataTableCell>
                        <DataTableCell>{member.clientId}</DataTableCell>
                        <DataTableCell>{member.clientHost}</DataTableCell>
                      </DataTableRow>
                    ))}
                  </DataTableBody>
                </DataTable>
              </HorizontalScrollRegion>
            </div>

            <div className="rounded-xl border border-border bg-card p-4 text-card-foreground">
              <h2 className="text-sm font-semibold">Offsets</h2>
              <HorizontalScrollRegion label="Offsets table" className="mt-3">
                <DataTable>
                  <DataTableHeader>
                    <DataTableHeaderRow>
                      <DataTableHead>Topic</DataTableHead>
                      <DataTableHead numeric>Partition</DataTableHead>
                      <DataTableHead numeric>Start offset</DataTableHead>
                      <DataTableHead numeric>Lag</DataTableHead>
                    </DataTableHeaderRow>
                  </DataTableHeader>
                  <DataTableBody>
                    {data.offsets.flatMap((topic) =>
                      topic.partitions.map((partition) => (
                        <DataTableRow key={`${topic.topic}:${String(partition.partition)}`}>
                          <DataTableCell>{topic.topic}</DataTableCell>
                          <DataTableCell numeric>{partition.partition}</DataTableCell>
                          <DataTableCell numeric>{partition.startOffset}</DataTableCell>
                          <DataTableCell numeric>{partition.lag}</DataTableCell>
                        </DataTableRow>
                      )),
                    )}
                  </DataTableBody>
                </DataTable>
              </HorizontalScrollRegion>
            </div>
          </>
        )}
      </section>
    </PageLayout>
  );
}
