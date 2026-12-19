import type { ReactNode } from 'react';
import { DataTable } from '../ui/data-table';
import { HorizontalScrollRegion } from '../ui/horizontal-scroll-region';
import { Skeleton } from '../ui/skeleton';

/** The scrollable, labelled region every settings table sits in — matches the pattern group-detail.tsx uses for its own tables. */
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
