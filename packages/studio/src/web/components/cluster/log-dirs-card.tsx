import { HardDrive } from 'lucide-react';
import { useQuery } from '@tanstack/react-query';
import { Badge } from '../ui/badge';
import { Card, CardContent, CardHeader, CardTitle } from '../ui/card';
import {
  DataTable,
  DataTableBody,
  DataTableCell,
  DataTableHead,
  DataTableHeader,
  DataTableHeaderRow,
  DataTableRow,
} from '../ui/data-table';
import { EmptyState } from '../ui/empty-state';
import { HorizontalScrollRegion } from '../ui/horizontal-scroll-region';
import { QueryBoundary } from '../ui/query-boundary';
import { Skeleton } from '../ui/skeleton';
import { fetchLogDirs, logDirsQueryKey } from '../../lib/api';
import { logDirUsedPercent } from '../../lib/log-dir-usage';
import { formatBytes } from '../../lib/utils';
import type { LogDirView } from '../../../shared/contracts/cluster';

/** Used space as text, with a bar that repeats it visually; the text alone carries the value. */
function UsedSpace({ logDir }: { readonly logDir: LogDirView }) {
  const percent = logDirUsedPercent(logDir);
  if (percent === null) return <span className="whitespace-nowrap text-muted-foreground">Not reported</span>;

  return (
    <div className="flex min-w-44 flex-col gap-1">
      <span className="whitespace-nowrap tabular-nums">
        {formatBytes(logDir.usedBytes)} of {formatBytes(logDir.totalBytes)} ({percent}%)
      </span>
      <span aria-hidden="true" className="h-1.5 w-full overflow-hidden rounded-full bg-muted">
        <span className="block h-full rounded-full bg-primary" style={{ width: `${String(percent)}%` }} />
      </span>
    </div>
  );
}

function CordonedCell({ isCordoned }: { readonly isCordoned: boolean | null }) {
  if (isCordoned === null) return <span className="whitespace-nowrap text-muted-foreground">Not reported</span>;
  return isCordoned ? <Badge variant="warning">Cordoned</Badge> : <span className="text-muted-foreground">No</span>;
}

function LogDirsTable({ logDirs }: { readonly logDirs: readonly LogDirView[] }) {
  if (logDirs.length === 0) {
    return <EmptyState className="py-6" icon={HardDrive} title="No log directories reported" />;
  }

  return (
    <HorizontalScrollRegion label="Log directories table, scroll horizontally for more columns">
      <DataTable>
        <DataTableHeader>
          <DataTableHeaderRow>
            <DataTableHead numeric>Broker</DataTableHead>
            <DataTableHead>Path</DataTableHead>
            <DataTableHead>Used</DataTableHead>
            <DataTableHead numeric>Usable</DataTableHead>
            <DataTableHead>Cordoned</DataTableHead>
          </DataTableHeaderRow>
        </DataTableHeader>
        <DataTableBody>
          {logDirs.map((logDir) => (
            <DataTableRow key={`${String(logDir.brokerId)}:${logDir.path}`}>
              <DataTableCell numeric>{logDir.brokerId}</DataTableCell>
              <DataTableCell className="font-mono text-xs whitespace-nowrap">{logDir.path}</DataTableCell>
              <DataTableCell>
                <UsedSpace logDir={logDir} />
              </DataTableCell>
              <DataTableCell numeric>{formatBytes(logDir.usableBytes)}</DataTableCell>
              <DataTableCell className="whitespace-nowrap">
                <CordonedCell isCordoned={logDir.isCordoned} />
              </DataTableCell>
            </DataTableRow>
          ))}
        </DataTableBody>
      </DataTable>
    </HorizontalScrollRegion>
  );
}

/** Every broker's log dirs with their volume usage and whether new replicas are kept off them. */
export function LogDirsCard() {
  const logDirs = useQuery({ queryKey: logDirsQueryKey, queryFn: fetchLogDirs });

  return (
    <Card>
      <CardHeader>
        <CardTitle>Log directories</CardTitle>
        {logDirs.data !== undefined && <Badge variant="outline">{logDirs.data.logDirs.length}</Badge>}
      </CardHeader>
      <CardContent>
        <QueryBoundary
          query={logDirs}
          skeleton={<Skeleton className="h-16 w-full" />}
          errorTitle="Could not load log directories"
        >
          {(data) => <LogDirsTable logDirs={data.logDirs} />}
        </QueryBoundary>
      </CardContent>
    </Card>
  );
}
