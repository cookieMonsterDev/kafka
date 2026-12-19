import type { ReactNode } from 'react';
import { SearchX } from 'lucide-react';
import { Button } from '../ui/button';
import { DataTable } from '../ui/data-table';
import { EmptyState } from '../ui/empty-state';
import { HorizontalScrollRegion } from '../ui/horizontal-scroll-region';
import { Skeleton } from '../ui/skeleton';

/** What every Security & quotas table receives from the page: the shared toolbar filter and a way to clear it. */
export interface SecurityTableProps {
  readonly search: string;
  readonly onClearSearch: () => void;
}

/** The scrollable, labelled region every Security & quotas table sits in — matches the pattern group-detail.tsx uses for its own tables. */
export function TableShell({ label, children }: { readonly label: string; readonly children: ReactNode }) {
  return (
    <HorizontalScrollRegion
      label={label}
      surface="background"
      className="overflow-hidden rounded-xl border border-border"
    >
      <DataTable>{children}</DataTable>
    </HorizontalScrollRegion>
  );
}

export function LoadingRows() {
  return (
    <div
      className="flex flex-col gap-1 overflow-hidden rounded-xl border border-border p-2"
      role="status"
      aria-busy="true"
    >
      <span className="sr-only">Loading…</span>
      {[0, 1, 2, 3].map((row) => (
        <Skeleton key={row} className="h-10 w-full" />
      ))}
    </div>
  );
}

interface FilteredTableProps {
  /** Accessible name of the table's scroll region. */
  readonly label: string;
  /** What one row group is called, such as `ACL` / `ACLs`, for the count and the no-match message. */
  readonly singular: string;
  readonly plural: string;
  readonly shown: number;
  readonly total: number;
  readonly search: string;
  readonly onClearSearch: () => void;
  readonly children: ReactNode;
}

/**
 * The count of entries the filter leaves (announced politely as the filter changes), then the table,
 * or a way to clear the filter when it hides every entry.
 */
export function FilteredTable({
  label,
  singular,
  plural,
  shown,
  total,
  search,
  onClearSearch,
  children,
}: FilteredTableProps) {
  const noun = total === 1 ? singular : plural;
  return (
    <>
      <p role="status" className="text-xs text-muted-foreground tabular-nums">
        {shown === total ? `${String(total)} ${noun}` : `${String(shown)} of ${String(total)} ${noun}`}
      </p>
      {shown === 0 ? (
        <div className="rounded-xl border border-border">
          <EmptyState
            icon={SearchX}
            title={`No ${plural} match “${search.trim()}”`}
            action={
              <Button type="button" variant="outline" size="sm" onClick={onClearSearch}>
                Clear filter
              </Button>
            }
          />
        </div>
      ) : (
        <TableShell label={label}>{children}</TableShell>
      )}
    </>
  );
}
