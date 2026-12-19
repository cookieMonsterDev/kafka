import { useRef, type ReactNode } from 'react';
import { Link } from '@tanstack/react-router';
import { createColumnHelper, tableFeatures, useTable } from '@tanstack/react-table';
import { useVirtualizer } from '@tanstack/react-virtual';
import type { TopicListEntry } from '../../../shared/contracts/topic';
import { topicAccentClass } from '../../lib/topic-accent';
import { dataTableCellClass, dataTableHeadClass } from '../ui/data-table';
import { HorizontalScrollRegion } from '../ui/horizontal-scroll-region';

const ROW_HEIGHT_PX = 40;
const NUMERIC_COLUMN_IDS = new Set(['partitionCount', 'replicationFactor']);
// The name takes the spare width and each count stays compact, so the counts sit near the names
// they describe instead of at the far edge of a wide screen.
const COLUMN_WIDTH_CLASS: Record<string, string> = {
  name: 'min-w-0 flex-[3]',
  partitionCount: 'min-w-28 max-w-40 flex-1',
  replicationFactor: 'min-w-36 max-w-48 flex-1',
};

// No sorting/filtering/pagination features are registered — this table only ever renders rows the
// page has already filtered client-side, so the core row model (always available) is enough.
const topicTableFeatures = tableFeatures({});
const columnHelper = createColumnHelper<typeof topicTableFeatures, TopicListEntry>();
const columns = columnHelper.columns([
  columnHelper.accessor('name', {
    header: 'Name',
    cell: (info) => (
      <span className="flex min-w-0 items-center gap-2.5">
        <span aria-hidden="true" className={`size-2 shrink-0 rounded-full ${topicAccentClass(info.getValue())}`} />
        {/* The link is the row's only keyboard target. Its ::after fills the nearest positioned ancestor, the
            virtualized <tr>, so the whole row is clickable. */}
        <Link
          to="/topics/$name"
          params={{ name: info.row.original.name }}
          title={info.getValue()}
          className="block truncate rounded-sm font-medium after:absolute after:inset-0 hover:underline focus-visible:outline-2 focus-visible:outline-offset-2 focus-visible:outline-ring"
        >
          {info.getValue()}
        </Link>
      </span>
    ),
  }),
  columnHelper.accessor('partitionCount', { header: 'Partitions' }),
  columnHelper.accessor('replicationFactor', {
    header: 'Replication factor',
    cell: (info) => info.getValue() ?? '—',
  }),
]);

export interface TopicsTableProps {
  readonly topics: readonly TopicListEntry[];
  /** Shown under the column headers when `topics` is empty. */
  readonly emptyState: ReactNode;
}

/** The virtualized topic list: one table with a sticky header inside a named, keyboard-scrollable region. */
export function TopicsTable({ topics, emptyState }: TopicsTableProps) {
  const scrollRef = useRef<HTMLDivElement>(null);
  const table = useTable({
    features: topicTableFeatures,
    columns,
    data: topics,
    getRowId: (topic) => topic.name,
  });
  const rows = table.getRowModel().rows;

  const virtualizer = useVirtualizer({
    count: rows.length,
    getScrollElement: () => scrollRef.current,
    estimateSize: () => ROW_HEIGHT_PX,
    getItemKey: (index) => rows[index]?.id ?? index,
    overscan: 12,
  });

  return (
    <HorizontalScrollRegion
      label="Topics table, scroll horizontally for more columns"
      surface="background"
      viewportRef={scrollRef}
      className="overflow-hidden rounded-xl border border-border"
      viewportClassName="max-h-[60dvh] scroll-pt-10 overflow-auto"
    >
      <div className="min-w-lg">
        {/* Explicit roles keep table semantics that display: grid/flex/block would otherwise drop. */}
        <table aria-label="Topics" aria-rowcount={rows.length + 1} role="table" className="grid w-full text-sm">
          <thead role="rowgroup" className="sticky top-0 z-10 grid bg-card">
            {table.getHeaderGroups().map((headerGroup) => (
              <tr
                key={headerGroup.id}
                role="row"
                aria-rowindex={1}
                className="flex border-b border-border bg-muted/40 text-left"
              >
                {headerGroup.headers.map((header) => {
                  const numeric = NUMERIC_COLUMN_IDS.has(header.column.id);
                  return (
                    <th
                      key={header.id}
                      role="columnheader"
                      scope="col"
                      className={dataTableHeadClass(numeric, COLUMN_WIDTH_CLASS[header.column.id] ?? 'min-w-0 flex-1')}
                    >
                      {header.isPlaceholder ? null : <table.FlexRender header={header} />}
                    </th>
                  );
                })}
              </tr>
            ))}
          </thead>
          <tbody
            role="rowgroup"
            style={{ height: `${String(virtualizer.getTotalSize())}px`, position: 'relative', display: 'block' }}
          >
            {virtualizer.getVirtualItems().map((virtualRow) => {
              const row = rows[virtualRow.index];
              if (row === undefined) return null;
              return (
                <tr
                  key={row.id}
                  role="row"
                  data-index={virtualRow.index}
                  ref={virtualizer.measureElement}
                  style={{
                    position: 'absolute',
                    top: 0,
                    left: 0,
                    width: '100%',
                    minHeight: `${String(ROW_HEIGHT_PX)}px`,
                    transform: `translateY(${String(virtualRow.start)}px)`,
                  }}
                  aria-rowindex={virtualRow.index + 2}
                  className="flex items-center border-b border-border last:border-0 hover:bg-muted/40 focus-within:bg-muted/40"
                >
                  {row.getAllCells().map((cell) => {
                    const numeric = NUMERIC_COLUMN_IDS.has(cell.column.id);
                    return (
                      <td
                        key={cell.id}
                        role="cell"
                        className={dataTableCellClass(numeric, COLUMN_WIDTH_CLASS[cell.column.id] ?? 'min-w-0 flex-1')}
                      >
                        <table.FlexRender cell={cell} />
                      </td>
                    );
                  })}
                </tr>
              );
            })}
          </tbody>
        </table>
        {rows.length === 0 && emptyState}
      </div>
    </HorizontalScrollRegion>
  );
}
