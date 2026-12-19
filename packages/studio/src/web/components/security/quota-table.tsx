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
import { listQuotas, securityQueryKeys } from '../../lib/security-api';
import { filterQuotas, quotaEntityLabel } from '../../lib/security-filters';
import { FilteredTable, LoadingRows, type SecurityTableProps } from './table-shell';

export function QuotaTable({ search, onClearSearch }: SecurityTableProps) {
  const { data, isPending, isError, error, refetch } = useQuery({
    queryKey: securityQueryKeys.quotas,
    queryFn: listQuotas,
  });

  if (isPending) return <LoadingRows />;
  if (isError) return <ErrorState title="Could not load quotas" error={error} onRetry={() => void refetch()} />;
  if (data.quotas.length === 0) {
    return (
      <EmptyState icon={Gauge} title="No client quotas set" description="Every client uses the broker defaults." />
    );
  }

  const visible = filterQuotas(data.quotas, search);

  return (
    <FilteredTable
      label="Quotas"
      singular="quota entity"
      plural="quota entities"
      shown={visible.length}
      total={data.quotas.length}
      search={search}
      onClearSearch={onClearSearch}
    >
      <DataTableHeader>
        <DataTableHeaderRow>
          <DataTableHead>Entity</DataTableHead>
          <DataTableHead>Key</DataTableHead>
          <DataTableHead numeric>Value</DataTableHead>
        </DataTableHeaderRow>
      </DataTableHeader>
      <DataTableBody>
        {visible.flatMap((entry) => {
          const entityLabel = quotaEntityLabel(entry);
          if (entry.values.length === 0) {
            return (
              <DataTableRow key={entityLabel}>
                <DataTableCell>{entityLabel}</DataTableCell>
                <DataTableCell className="text-muted-foreground" colSpan={2}>
                  (none)
                </DataTableCell>
              </DataTableRow>
            );
          }
          return entry.values.map((value, valueIndex) => (
            <DataTableRow key={`${entityLabel}:${value.key}`}>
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
    </FilteredTable>
  );
}
