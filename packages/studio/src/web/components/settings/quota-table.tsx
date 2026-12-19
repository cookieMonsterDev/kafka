import { Gauge } from 'lucide-react';
import { useQuery } from '@tanstack/react-query';
import {
  DataTableBody,
  DataTableCell,
  DataTableHead,
  DataTableHeader,
  DataTableHeaderRow,
  DataTableRow,
} from '../ui/data-table';
import { EmptyState } from '../ui/empty-state';
import { ErrorState } from '../ui/error-state';
import { listQuotas, settingsQueryKeys } from '../../lib/settings-api';
import { LoadingRows, TableShell } from './table-shell';

export function QuotaTable() {
  const { data, isPending, isError, error, refetch } = useQuery({
    queryKey: settingsQueryKeys.quotas,
    queryFn: listQuotas,
  });

  if (isPending) return <LoadingRows />;
  if (isError) return <ErrorState title="Could not load quotas" error={error} onRetry={() => void refetch()} />;
  if (data.quotas.length === 0) {
    return (
      <EmptyState icon={Gauge} title="No client quotas set" description="Every client uses the broker defaults." />
    );
  }

  return (
    <TableShell label="Quotas">
      <DataTableHeader>
        <DataTableHeaderRow>
          <DataTableHead>Entity</DataTableHead>
          <DataTableHead>Key</DataTableHead>
          <DataTableHead numeric>Value</DataTableHead>
        </DataTableHeaderRow>
      </DataTableHeader>
      <DataTableBody>
        {data.quotas.flatMap((entry, entryIndex) => {
          const entityLabel =
            entry.entity.length === 0
              ? '(cluster default)'
              : entry.entity
                  .map((component) => `${component.entityType}=${component.entityName ?? '(default)'}`)
                  .join(', ');
          if (entry.values.length === 0) {
            return (
              <DataTableRow key={entryIndex}>
                <DataTableCell>{entityLabel}</DataTableCell>
                <DataTableCell className="text-muted-foreground" colSpan={2}>
                  (none)
                </DataTableCell>
              </DataTableRow>
            );
          }
          return entry.values.map((value, valueIndex) => (
            <DataTableRow key={`${String(entryIndex)}:${value.key}`}>
              {valueIndex === 0 && (
                <DataTableCell className="align-top" rowSpan={entry.values.length}>
                  {entityLabel}
                </DataTableCell>
              )}
              <DataTableCell>{value.key}</DataTableCell>
              <DataTableCell numeric>{value.value}</DataTableCell>
            </DataTableRow>
          ));
        })}
      </DataTableBody>
    </TableShell>
  );
}
