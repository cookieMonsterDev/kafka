import { ArrowLeftRight } from 'lucide-react';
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
import { listTransactions, securityQueryKeys } from '../../lib/security-api';
import { filterTransactions } from '../../lib/security-filters';
import { FilteredTable, LoadingRows, type SecurityTableProps } from './table-shell';

export function TransactionTable({ search, onClearSearch }: SecurityTableProps) {
  const { data, isPending, isError, error, refetch } = useQuery({
    queryKey: securityQueryKeys.transactions,
    queryFn: listTransactions,
  });

  if (isPending) return <LoadingRows />;
  if (isError) return <ErrorState title="Could not load transactions" error={error} onRetry={() => void refetch()} />;
  if (data.transactions.length === 0) {
    return (
      <EmptyState
        icon={ArrowLeftRight}
        title="No transactions"
        description="Nothing is producing transactionally on this cluster right now."
      />
    );
  }

  const visible = filterTransactions(data.transactions, search);

  return (
    <FilteredTable
      label="Transactions"
      singular="transaction"
      plural="transactions"
      shown={visible.length}
      total={data.transactions.length}
      search={search}
      onClearSearch={onClearSearch}
    >
      <DataTableHeader>
        <DataTableHeaderRow>
          <DataTableHead>Transactional ID</DataTableHead>
          <DataTableHead numeric>Producer ID</DataTableHead>
          <DataTableHead>State</DataTableHead>
        </DataTableHeaderRow>
      </DataTableHeader>
      <DataTableBody>
        {visible.map((transaction) => (
          <DataTableRow key={transaction.transactionalId}>
            <DataTableCell className="font-mono text-xs">{transaction.transactionalId}</DataTableCell>
            <DataTableCell numeric>{transaction.producerId}</DataTableCell>
            <DataTableCell>{transaction.transactionState}</DataTableCell>
          </DataTableRow>
        ))}
      </DataTableBody>
    </FilteredTable>
  );
}
