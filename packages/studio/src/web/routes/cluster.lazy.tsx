import { CircleAlert, Plug, Users } from 'lucide-react';
import { useQuery, type UseQueryResult } from '@tanstack/react-query';
import { Link, createLazyRoute } from '@tanstack/react-router';
import { ApiVersionsCard } from '../components/cluster/api-versions-card';
import { LogDirsCard } from '../components/cluster/log-dirs-card';
import { PageLayout } from '../components/layout/page';
import { Badge } from '../components/ui/badge';
import { Card, CardContent, CardHeader, CardTitle } from '../components/ui/card';
import { EmptyState } from '../components/ui/empty-state';
import { ErrorState } from '../components/ui/error-state';
import { Skeleton } from '../components/ui/skeleton';
import { groupQueryKeys, listGroupSummaries } from '../lib/groups-api';
import { clusterQueryKey, fetchClusterStatus, fetchHealth, healthQueryKey, type ClusterStatus } from '../lib/api';
import { formatCount } from '../lib/utils';
import type { ConsumerGroupSummary } from '../../shared/contracts/group';
import { sumKnownLags } from '../../shared/group-lag';
import { listTopics, topicQueryKeys } from '../lib/topics-api';

export const Route = createLazyRoute('/')({
  component: ClusterOverview,
});

/** A label/value tile. Renders a shimmer of the same height while the value is loading. */
function Stat({
  label,
  value,
  pending,
}: {
  readonly label: string;
  readonly value: string;
  readonly pending: boolean;
}) {
  return (
    <div className="min-w-0 rounded-xl border border-border bg-card p-3">
      <p className="truncate text-[0.6875rem] font-medium tracking-widest text-muted-foreground uppercase">{label}</p>
      {pending ? (
        <Skeleton className="mt-1.5 h-6 w-20" />
      ) : (
        <p className="mt-1 truncate text-xl leading-tight font-semibold tabular-nums">{value}</p>
      )}
    </div>
  );
}

/** Groups with the most lag first, so the rail answers "is anything falling behind?" at a glance. */
function byLagDescending(a: ConsumerGroupSummary, b: ConsumerGroupSummary): number {
  const lagA = a.totalLag === null ? -1n : BigInt(a.totalLag);
  const lagB = b.totalLag === null ? -1n : BigInt(b.totalLag);
  if (lagA !== lagB) return lagA > lagB ? -1 : 1;
  return a.groupId.localeCompare(b.groupId);
}

const RAIL_GROUP_LIMIT = 8;

function ConsumerGroupsRail() {
  const groups = useQuery({ queryKey: groupQueryKeys.summaries(), queryFn: listGroupSummaries });
  const sorted = groups.data?.groups.toSorted(byLagDescending) ?? [];

  return (
    <Card>
      <CardHeader className="pb-3">
        <CardTitle>Consumer lag</CardTitle>
        {groups.data !== undefined && <Badge variant="outline">{groups.data.groups.length}</Badge>}
      </CardHeader>
      <CardContent className="px-2 pb-2">
        {groups.isPending && (
          <div className="flex flex-col gap-1 p-2" role="status" aria-busy="true">
            <span className="sr-only">Loading consumer groups…</span>
            {[0, 1, 2, 3].map((row) => (
              <Skeleton key={row} className="h-9 w-full" />
            ))}
          </div>
        )}
        {groups.isError && (
          <ErrorState
            className="py-6"
            title="Could not load consumer groups"
            error={groups.error}
            onRetry={() => void groups.refetch()}
          />
        )}
        {groups.data?.groups.length === 0 && (
          <EmptyState className="py-6" icon={Users} title="No consumer groups yet" />
        )}
        {sorted.length > 0 && (
          <>
            <ul className="flex flex-col">
              {sorted.slice(0, RAIL_GROUP_LIMIT).map((group) => (
                <li key={group.groupId}>
                  <Link
                    to="/groups/$groupId"
                    params={{ groupId: group.groupId }}
                    className="flex items-center gap-2.5 rounded-lg px-2 py-2 hover:bg-muted/50 focus-visible:outline-2 focus-visible:outline-offset-2 focus-visible:outline-ring"
                  >
                    <span className="min-w-0 flex-1">
                      <span className="block truncate text-sm">{group.groupId}</span>
                      <span className="block text-xs text-muted-foreground">
                        {group.state ?? 'Unknown state'}
                        {group.memberCount !== null &&
                          ` · ${String(group.memberCount)} member${group.memberCount === 1 ? '' : 's'}`}
                      </span>
                    </span>
                    <span className="shrink-0 text-right">
                      <span className="block text-sm tabular-nums">{formatCount(group.totalLag)}</span>
                      <span className="block text-xs text-muted-foreground">lag</span>
                    </span>
                  </Link>
                </li>
              ))}
            </ul>
            {sorted.length > RAIL_GROUP_LIMIT && (
              <Link
                to="/groups"
                className="mt-1 block rounded-lg px-2 py-2 text-sm text-primary hover:underline focus-visible:outline-2 focus-visible:outline-offset-2 focus-visible:outline-ring"
              >
                View all {sorted.length} consumer groups
              </Link>
            )}
          </>
        )}
      </CardContent>
    </Card>
  );
}

/** One compact row: connection, cluster id and access mode. */
function ClusterStatusStrip({
  cluster,
  readOnly,
}: {
  readonly cluster: UseQueryResult<ClusterStatus>;
  readonly readOnly: boolean;
}) {
  if (cluster.isError) {
    return (
      <div className="rounded-xl border border-border bg-card">
        <ErrorState
          className="py-6"
          title="Could not reach the studio server"
          error={cluster.error}
          onRetry={() => void cluster.refetch()}
        />
      </div>
    );
  }
  if (cluster.isPending) {
    return (
      <div role="status" aria-busy="true">
        <span className="sr-only">Checking connection…</span>
        <Skeleton className="h-12 w-full rounded-xl" />
      </div>
    );
  }
  if (!cluster.data.connected) {
    return (
      <div className="rounded-xl border border-border bg-card">
        <EmptyState
          className="py-6"
          icon={Plug}
          title="Not connected to a Kafka cluster"
          description="Configure KAFKA_BROKERS or a kafka.config connection profile, then restart Studio. If profiles are configured, choose one in the sidebar."
        />
      </div>
    );
  }
  return (
    <section
      aria-label="Cluster status"
      className="flex flex-wrap items-center gap-x-4 gap-y-2 rounded-xl border border-border bg-card px-4 py-3 text-sm"
    >
      <span className="flex items-center gap-2 font-medium">
        <span aria-hidden="true" className="size-2 rounded-full bg-primary" />
        Connected
      </span>
      {cluster.data.clusterId !== null && (
        <span className="min-w-0 truncate text-muted-foreground">
          Cluster ID <span className="font-mono text-foreground">{cluster.data.clusterId}</span>
        </span>
      )}
      {readOnly && (
        <Badge variant="accent" className="ml-auto">
          Read-only
        </Badge>
      )}
    </section>
  );
}

function ClusterOverview() {
  const cluster = useQuery({ queryKey: clusterQueryKey, queryFn: fetchClusterStatus });
  const health = useQuery({ queryKey: healthQueryKey, queryFn: fetchHealth });
  const topics = useQuery({ queryKey: topicQueryKeys.list(), queryFn: listTopics });
  const groups = useQuery({ queryKey: groupQueryKeys.summaries(), queryFn: listGroupSummaries });

  const partitionTotal = topics.data?.topics.reduce((total, topic) => total + topic.partitionCount, 0);
  const totalLag = groups.data === undefined ? null : sumKnownLags(groups.data.groups.map((group) => group.totalLag));

  return (
    <PageLayout railLabel="Consumer lag" rail={<ConsumerGroupsRail />}>
      <div className="flex flex-col gap-4">
        <ClusterStatusStrip cluster={cluster} readOnly={health.data?.readOnly === true} />

        <div className="grid grid-cols-2 gap-3 lg:grid-cols-4">
          <Stat
            label="Brokers"
            value={cluster.data?.connected === true ? String(cluster.data.brokerCount) : '—'}
            pending={cluster.isPending}
          />
          <Stat
            label="Topics"
            value={topics.data === undefined ? '—' : String(topics.data.topics.length)}
            pending={topics.isPending}
          />
          <Stat
            label="Partitions"
            value={partitionTotal === undefined ? '—' : String(partitionTotal)}
            pending={topics.isPending}
          />
          <Stat label="Total consumer lag" value={formatCount(totalLag)} pending={groups.isPending} />
        </div>

        {cluster.data?.connected === true && (
          <>
            <LogDirsCard />
            <ApiVersionsCard />
          </>
        )}

        {/* A topics or groups failure is reported once, by the rail or the page that owns that
            list — repeating it here would put the same message on screen twice. */}

        {health.isError && (
          <p className="flex items-center gap-2 text-sm text-destructive" role="alert">
            <CircleAlert className="size-4 shrink-0" aria-hidden="true" />
            Studio health is unavailable — the server may have stopped.
          </p>
        )}
      </div>
    </PageLayout>
  );
}
