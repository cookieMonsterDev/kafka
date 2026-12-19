import { Ban, Check, ShieldCheck } from 'lucide-react';
import { useQuery } from '@tanstack/react-query';
import { Badge } from '../ui/badge';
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
import { listAcls, securityQueryKeys } from '../../lib/security-api';
import { filterAcls } from '../../lib/security-filters';
import { FilteredTable, LoadingRows, type SecurityTableProps } from './table-shell';

/** `ALLOW` and `DENY` read at a glance: colour, icon, and the word itself, so neither depends on colour alone. */
function PermissionBadge({ permission }: { readonly permission: string }) {
  if (permission === 'ALLOW') {
    return (
      <Badge variant="success">
        <Check className="size-3" aria-hidden="true" />
        {permission}
      </Badge>
    );
  }
  if (permission === 'DENY') {
    return (
      <Badge variant="destructive">
        <Ban className="size-3" aria-hidden="true" />
        {permission}
      </Badge>
    );
  }
  return <Badge variant="outline">{permission}</Badge>;
}

export function AclTable({ search, onClearSearch }: SecurityTableProps) {
  const { data, isPending, isError, error, refetch } = useQuery({
    queryKey: securityQueryKeys.acls,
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

  const visible = filterAcls(data.acls, search);

  return (
    <FilteredTable
      label="ACLs"
      singular="ACL"
      plural="ACLs"
      shown={visible.length}
      total={data.acls.length}
      search={search}
      onClearSearch={onClearSearch}
    >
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
        {visible.map((acl) => (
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
            <DataTableCell>
              <PermissionBadge permission={acl.permissionType} />
            </DataTableCell>
          </DataTableRow>
        ))}
      </DataTableBody>
    </FilteredTable>
  );
}
