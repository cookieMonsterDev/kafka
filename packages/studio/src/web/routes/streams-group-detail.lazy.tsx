import { useQuery } from '@tanstack/react-query';
import { createLazyRoute } from '@tanstack/react-router';
import type { StreamsGroupTasks } from '../../shared/contracts/group';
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
import { getStreamsGroup, streamsGroupQueryKeys } from '../lib/groups-api';

export const Route = createLazyRoute('/streams-groups/$groupId')({
  component: StreamsGroupDetailPage,
});

/** Tasks in Kafka Streams' own `<subtopology>_<partition>` notation, such as `0_1`. */
function formatTasks(tasks: readonly StreamsGroupTasks[]): string {
  const taskIds = tasks.flatMap((task) => task.partitions.map((partition) => `${task.subtopologyId}_${partition}`));
  return taskIds.length === 0 ? '—' : taskIds.join(', ');
}

function formatTopics(topics: readonly string[]): string {
  return topics.length === 0 ? '—' : topics.join(', ');
}

/** Read-only, like share groups: the studio only inspects streams groups (KIP-1071), which a Kafka Streams runtime joins. */
function StreamsGroupDetailPage() {
  const { groupId } = Route.useParams();

  const { data, isPending, isError, error, refetch } = useQuery({
    queryKey: streamsGroupQueryKeys.detail(groupId),
    queryFn: () => getStreamsGroup(groupId),
  });

  return (
    <PageLayout>
      <section aria-label={`Streams group ${groupId}`} className="flex flex-col gap-6">
        {isPending && (
          <div className="flex flex-col gap-6" role="status" aria-busy="true">
            <span className="sr-only">Loading streams group…</span>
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
              <dl className="mt-3 grid grid-cols-2 gap-3 text-sm sm:grid-cols-4">
                <div>
                  <dt className="text-xs text-muted-foreground">Group epoch</dt>
                  <dd>{data.groupEpoch}</dd>
                </div>
                <div>
                  <dt className="text-xs text-muted-foreground">Topology epoch</dt>
                  <dd>{data.topologyEpoch ?? '—'}</dd>
                </div>
                <div>
                  <dt className="text-xs text-muted-foreground">Assignor</dt>
                  <dd>{data.assignorName ?? '—'}</dd>
                </div>
                <div>
                  <dt className="text-xs text-muted-foreground">Members</dt>
                  <dd>{data.members.length}</dd>
                </div>
              </dl>
            </div>

            <div className="rounded-xl border border-border bg-card p-4 text-card-foreground">
              <h2 className="text-sm font-semibold">Topology</h2>
              {data.subtopologies === null ? (
                <p className="mt-3 text-sm text-muted-foreground">
                  Not ready: the group has no topology yet, or its source topics are missing or partitioned differently
                  than the topology needs.
                </p>
              ) : (
                <HorizontalScrollRegion label="Subtopologies table" className="mt-3">
                  <DataTable>
                    <DataTableHeader>
                      <DataTableHeaderRow>
                        <DataTableHead>Subtopology</DataTableHead>
                        <DataTableHead>Source topics</DataTableHead>
                        <DataTableHead>Repartition topics</DataTableHead>
                        <DataTableHead>Changelog topics</DataTableHead>
                      </DataTableHeaderRow>
                    </DataTableHeader>
                    <DataTableBody>
                      {data.subtopologies.map((subtopology) => (
                        <DataTableRow key={subtopology.subtopologyId}>
                          <DataTableCell className="font-mono text-xs">{subtopology.subtopologyId}</DataTableCell>
                          <DataTableCell>
                            {formatTopics([...subtopology.sourceTopics, ...subtopology.repartitionSourceTopics])}
                          </DataTableCell>
                          <DataTableCell>{formatTopics(subtopology.repartitionSinkTopics)}</DataTableCell>
                          <DataTableCell>{formatTopics(subtopology.stateChangelogTopics)}</DataTableCell>
                        </DataTableRow>
                      ))}
                    </DataTableBody>
                  </DataTable>
                </HorizontalScrollRegion>
              )}
            </div>

            <div className="rounded-xl border border-border bg-card p-4 text-card-foreground">
              <h2 className="text-sm font-semibold">Members</h2>
              <HorizontalScrollRegion label="Members table" className="mt-3">
                <DataTable>
                  <DataTableHeader>
                    <DataTableHeaderRow>
                      <DataTableHead>Member</DataTableHead>
                      <DataTableHead>Process</DataTableHead>
                      <DataTableHead>Client</DataTableHead>
                      <DataTableHead>Host</DataTableHead>
                      <DataTableHead>Active tasks</DataTableHead>
                      <DataTableHead>Standby tasks</DataTableHead>
                      <DataTableHead>Warm-up tasks</DataTableHead>
                    </DataTableHeaderRow>
                  </DataTableHeader>
                  <DataTableBody>
                    {data.members.map((member) => (
                      <DataTableRow key={member.memberId}>
                        <DataTableCell className="font-mono text-xs">{member.memberId}</DataTableCell>
                        <DataTableCell className="font-mono text-xs">{member.processId}</DataTableCell>
                        <DataTableCell>{member.clientId}</DataTableCell>
                        <DataTableCell>{member.clientHost}</DataTableCell>
                        <DataTableCell className="font-mono text-xs">{formatTasks(member.activeTasks)}</DataTableCell>
                        <DataTableCell className="font-mono text-xs">{formatTasks(member.standbyTasks)}</DataTableCell>
                        <DataTableCell className="font-mono text-xs">{formatTasks(member.warmupTasks)}</DataTableCell>
                      </DataTableRow>
                    ))}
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
