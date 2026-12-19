import { ShieldCheck } from 'lucide-react';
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
import { listAcls, settingsQueryKeys } from '../../lib/settings-api';
import { LoadingRows, TableShell } from './table-shell';

export function AclTable() {
  const { data, isPending, isError, error, refetch } = useQuery({
    queryKey: settingsQueryKeys.acls,
    queryFn: listAcls,
  });

  if (isPending) return <LoadingRows />;
  if (isError) return <ErrorState title="Could not load ACLs" error={error} onRetry={() => void refetch()} />;
  if (data.acls.length === 0) {
    return (
      <EmptyState
        icon={ShieldCheck}
        title="No ACLs configured"
        description="This cluster has no access control entries, or authorization isn't enabled."
      />
    );
  }

  return (
    <TableShell label="ACLs">
      <DataTableHeader>
        <DataTableHeaderRow>
          <DataTableHead>Resource</DataTableHead>
          <DataTableHead>Pattern</DataTableHead>
          <DataTableHead>Principal</DataTableHead>
          <DataTableHead>Host</DataTableHead>
          <DataTableHead>Operation</DataTableHead>
          <DataTableHead>Permission</DataTableHead>
        </DataTableHeaderRow>
      </DataTableHeader>
      <DataTableBody>
        {data.acls.map((acl) => (
          <DataTableRow
            key={`${acl.resourceType}:${acl.resourceName}:${acl.resourcePatternType}:${acl.principal}:${acl.host}:${acl.operation}:${acl.permissionType}`}
          >
            <DataTableCell>
              <span className="text-xs text-muted-foreground">{acl.resourceType}</span> {acl.resourceName}
            </DataTableCell>
            <DataTableCell>{acl.resourcePatternType}</DataTableCell>
            <DataTableCell className="font-mono text-xs">{acl.principal}</DataTableCell>
            <DataTableCell>{acl.host}</DataTableCell>
            <DataTableCell>{acl.operation}</DataTableCell>
            <DataTableCell>{acl.permissionType}</DataTableCell>
          </DataTableRow>
        ))}
      </DataTableBody>
    </TableShell>
  );
}
