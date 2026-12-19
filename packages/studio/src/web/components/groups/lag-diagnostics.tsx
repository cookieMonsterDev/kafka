import { useEffect, useState } from 'react';
import { useQuery } from '@tanstack/react-query';
import { getGroup } from '../../lib/groups-api';
import { fetchProfiles, profilesQueryKey } from '../../lib/profiles-api';
import { lagDiagnostics, type LagSample } from '../../lib/debug-analysis';
import { Button } from '../ui/button';
import {
  DataTable,
  DataTableBody,
  DataTableCell,
  DataTableHead,
  DataTableHeader,
  DataTableHeaderRow,
  DataTableRow,
} from '../ui/data-table';
import { ErrorState } from '../ui/error-state';
import { HorizontalScrollRegion } from '../ui/horizontal-scroll-region';
import { Skeleton } from '../ui/skeleton';

const SKELETON_ROWS = [0, 1, 2] as const;

export function LagDiagnostics({ groupId }: { readonly groupId: string }) {
  const { data } = useQuery({ queryKey: profilesQueryKey, queryFn: fetchProfiles });
  return (
    <LagSession
      key={JSON.stringify([data?.active ?? null, groupId])}
      profile={data?.active ?? null}
      groupId={groupId}
    />
  );
}

function LagSession({ groupId, profile }: { readonly groupId: string; readonly profile: string | null }) {
  const [samples, setSamples] = useState<readonly LagSample[]>([]);
  const [paused, setPaused] = useState(false);
  const [announcement, setAnnouncement] = useState('');
  const query = useQuery({
    queryKey: ['lag-diagnostics', profile, groupId],
    queryFn: () => getGroup(groupId),
    refetchInterval: paused ? false : 5000,
  });
  useEffect(() => {
    if (!query.data) return;
    const sample = { time: query.dataUpdatedAt, partitions: query.data.partitionLag };
    setSamples((previous) => [...previous.filter((entry) => entry.time !== sample.time), sample].slice(-60));
  }, [query.data, query.dataUpdatedAt]);
  const diagnostics = lagDiagnostics(samples);
  const collectingInitialSamples = samples.length < 2 && diagnostics.length === 0 && !query.isError;
  const rate = (value: number | null) => (value === null ? '—' : value.toFixed(1));
  function togglePaused(): void {
    setPaused((current) => {
      const next = !current;
      setAnnouncement(next ? 'Lag sampling paused' : 'Lag sampling resumed');
      return next;
    });
  }
  const sampleStatus = samples.length < 2 ? 'Collecting samples…' : `${String(samples.length)} samples collected`;
  return (
    <section
      className="rounded-xl border border-border bg-card p-4 text-card-foreground"
      aria-label="Consumer lag diagnostics"
    >
      <div className="flex flex-wrap items-center justify-between gap-2">
        <h2 className="text-sm font-semibold">Lag diagnostics</h2>
        <Button type="button" variant="outline" size="sm" aria-pressed={paused} onClick={togglePaused}>
          {paused ? 'Resume sampling' : 'Pause sampling'}
        </Button>
      </div>
      <p className="mt-2 text-xs text-muted-foreground">
        Samples every five seconds while running; last 60 samples kept in memory. Rates measure committed offset
        movement, including possible skips, rather than application processing. Catch-up estimates assume these rates
        continue.
      </p>
      {query.isError && (
        <ErrorState title="Could not sample lag" error={query.error} onRetry={() => void query.refetch()} />
      )}
      <p className="mt-3 text-sm">{paused ? `Sampling paused · ${sampleStatus}` : sampleStatus}</p>
      <p role="status" aria-live="polite" className="sr-only">
        {announcement}
      </p>
      <HorizontalScrollRegion label="Per-partition lag diagnostics" className="mt-3" viewportClassName="overflow-auto">
        <DataTable>
          <DataTableHeader>
            <DataTableHeaderRow>
              <DataTableHead>Topic / partition</DataTableHead>
              <DataTableHead numeric>Lag (offsets)</DataTableHead>
              <DataTableHead numeric>Incoming offsets/s</DataTableHead>
              <DataTableHead numeric>Committed offsets/s</DataTableHead>
              <DataTableHead numeric>Catch-up (s)</DataTableHead>
              <DataTableHead>Observation</DataTableHead>
            </DataTableHeaderRow>
          </DataTableHeader>
          <DataTableBody aria-busy={collectingInitialSamples || undefined}>
            {collectingInitialSamples ? (
              SKELETON_ROWS.map((row) => (
                <DataTableRow key={row} data-slot="lag-diagnostics-skeleton" aria-hidden="true">
                  <DataTableCell>
                    <Skeleton className="h-4 w-28" />
                  </DataTableCell>
                  <DataTableCell numeric>
                    <Skeleton className="ml-auto h-4 w-12" />
                  </DataTableCell>
                  <DataTableCell numeric>
                    <Skeleton className="ml-auto h-4 w-14" />
                  </DataTableCell>
                  <DataTableCell numeric>
                    <Skeleton className="ml-auto h-4 w-14" />
                  </DataTableCell>
                  <DataTableCell numeric>
                    <Skeleton className="ml-auto h-4 w-12" />
                  </DataTableCell>
                  <DataTableCell>
                    <Skeleton className="h-4 w-24" />
                  </DataTableCell>
                </DataTableRow>
              ))
            ) : diagnostics.length === 0 ? (
              <DataTableRow>
                <DataTableCell colSpan={6} className="py-4 text-center text-muted-foreground">
                  No partition lag reported for this group.
                </DataTableCell>
              </DataTableRow>
            ) : (
              diagnostics.map((entry) => (
                <DataTableRow key={`${entry.topic}/${String(entry.partition)}`}>
                  <DataTableCell className="whitespace-nowrap tabular-nums">
                    {entry.topic} / {entry.partition}
                  </DataTableCell>
                  <DataTableCell numeric>{entry.lag ?? 'uncommitted'}</DataTableCell>
                  <DataTableCell numeric>{rate(entry.incomingRate)}</DataTableCell>
                  <DataTableCell numeric>{rate(entry.committedRate)}</DataTableCell>
                  <DataTableCell numeric>{rate(entry.catchUpSeconds)}</DataTableCell>
                  <DataTableCell>
                    {[
                      entry.reset ? 'Offset moved backwards; rates unavailable' : '',
                      entry.stalled ? 'No commit progress for at least 30 seconds with lag' : '',
                    ]
                      .filter(Boolean)
                      .join('; ') || 'Observing'}
                  </DataTableCell>
                </DataTableRow>
              ))
            )}
          </DataTableBody>
        </DataTable>
      </HorizontalScrollRegion>
      <details className="mt-3">
        <summary className="cursor-pointer text-sm">Session history</summary>
        <HorizontalScrollRegion label="Lag sample history" className="mt-2" viewportClassName="max-h-64 overflow-auto">
          <DataTable>
            <DataTableHeader>
              <DataTableHeaderRow>
                <DataTableHead>Sample time</DataTableHead>
                <DataTableHead numeric>Known lag (offsets)</DataTableHead>
                <DataTableHead numeric>Uncommitted partitions</DataTableHead>
              </DataTableHeaderRow>
            </DataTableHeader>
            <DataTableBody>
              {samples.map((sample) => (
                <DataTableRow key={sample.time}>
                  <DataTableCell className="whitespace-nowrap tabular-nums">
                    {new Date(sample.time).toLocaleTimeString()}
                  </DataTableCell>
                  <DataTableCell numeric>
                    {sample.partitions.reduce((total, entry) => total + BigInt(entry.lag ?? '0'), BigInt(0)).toString()}
                  </DataTableCell>
                  <DataTableCell numeric>
                    {sample.partitions.filter((entry) => entry.lag === null).length}
                  </DataTableCell>
                </DataTableRow>
              ))}
            </DataTableBody>
          </DataTable>
        </HorizontalScrollRegion>
      </details>
    </section>
  );
}
