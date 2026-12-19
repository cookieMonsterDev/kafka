import { Link } from '@tanstack/react-router';
import type { ConsumerGroupSummary, GroupListEntry } from '../../../shared/contracts/group';
import { formatCount } from '../../lib/utils';
import { Badge, type BadgeVariant } from '../ui/badge';
import {
  DataTable,
  DataTableBody,
  DataTableCell,
  DataTableHead,
  DataTableHeader,
  DataTableHeaderRow,
  DataTableRow,
} from '../ui/data-table';
import { HorizontalScrollRegion } from '../ui/horizontal-scroll-region';

export type GroupDetailRoute = '/groups/$groupId' | '/share-groups/$groupId' | '/streams-groups/$groupId';

const STATE_VARIANT: Readonly<Record<string, BadgeVariant>> = {
  Stable: 'success',
  PreparingRebalance: 'warning',
  CompletingRebalance: 'warning',
  Assigning: 'warning',
  Reconciling: 'warning',
  NotReady: 'warning',
  Empty: 'outline',
  Dead: 'destructive',
};

/** The state is spelled out in the badge, so its color is never the only cue. */
function GroupStateBadge({ state }: { readonly state: string | null }) {
  if (state === null) return <span className="text-muted-foreground">—</span>;
  return <Badge variant={STATE_VARIANT[state] ?? 'default'}>{state}</Badge>;
}

/** Consumer groups come with their figures; share and streams groups are listed by id only. */
export type GroupsTableRows =
  | { readonly kind: 'summary'; readonly groups: readonly ConsumerGroupSummary[] }
  | { readonly kind: 'plain'; readonly groups: readonly GroupListEntry[] };

export type GroupsTableProps = GroupsTableRows & {
  readonly label: string;
  readonly to: GroupDetailRoute;
};

function GroupLink({ to, groupId }: { readonly to: GroupDetailRoute; readonly groupId: string }) {
  return (
    // The link is the row's only keyboard target; its ::after covers the whole row.
    <Link
      to={to}
      params={{ groupId }}
      title={groupId}
      className="block truncate rounded-sm font-medium after:absolute after:inset-0 hover:underline focus-visible:outline-2 focus-visible:outline-offset-2 focus-visible:outline-ring"
    >
      {groupId}
    </Link>
  );
}

const ROW_CLASS = 'relative hover:bg-muted/40 focus-within:bg-muted/40';

/** One row per group, linking to its detail page. */
export function GroupsTable(props: GroupsTableProps) {
  const { label, to } = props;

  return (
    <HorizontalScrollRegion
      label={`${label} table, scroll horizontally for more columns`}
      surface="background"
      className="overflow-hidden rounded-xl border border-border"
    >
      <DataTable aria-label={label} className={props.kind === 'summary' ? 'min-w-xl' : undefined}>
        <DataTableHeader className="bg-muted/40">
          <DataTableHeaderRow>
            <DataTableHead className="w-full">Group</DataTableHead>
            {props.kind === 'summary' && (
              <>
                <DataTableHead>State</DataTableHead>
                <DataTableHead>Assigner</DataTableHead>
                <DataTableHead numeric>Members</DataTableHead>
                <DataTableHead numeric>Total lag</DataTableHead>
              </>
            )}
          </DataTableHeaderRow>
        </DataTableHeader>
        <DataTableBody>
          {props.kind === 'summary'
            ? props.groups.map((group) => (
                <DataTableRow key={group.groupId} className={ROW_CLASS}>
                  <DataTableCell className="max-w-0">
                    <GroupLink to={to} groupId={group.groupId} />
                  </DataTableCell>
                  <DataTableCell>
                    <GroupStateBadge state={group.state} />
                  </DataTableCell>
                  <DataTableCell className="whitespace-nowrap text-muted-foreground">
                    {group.assigner === null || group.assigner === '' ? '—' : group.assigner}
                  </DataTableCell>
                  <DataTableCell numeric>{formatCount(group.memberCount)}</DataTableCell>
                  <DataTableCell numeric>{formatCount(group.totalLag)}</DataTableCell>
                </DataTableRow>
              ))
            : props.groups.map((group) => (
                <DataTableRow key={group.groupId} className={ROW_CLASS}>
                  <DataTableCell className="max-w-0">
                    <GroupLink to={to} groupId={group.groupId} />
                  </DataTableCell>
                </DataTableRow>
              ))}
        </DataTableBody>
      </DataTable>
    </HorizontalScrollRegion>
  );
}
