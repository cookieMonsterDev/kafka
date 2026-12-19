import { useRef, type ReactNode } from 'react';
import { Inbox } from 'lucide-react';
import { useVirtualizer } from '@tanstack/react-virtual';
import type { MessageRecord } from '../../../shared/contracts/message';
import { decodeMessage } from '../../lib/decoded-message';
import type { MissedOffsetRange } from '../../lib/message-tail';
import { localTimeZoneName } from '../../lib/utils';
import { MessageTimestamp } from './message-timestamp';
import { dataTableCellClass, dataTableHeadClass } from '../ui/data-table';
import { EmptyState } from '../ui/empty-state';
import { HorizontalScrollRegion } from '../ui/horizontal-scroll-region';
import type { MessageFiltersValue } from './filters';

const ROW_HEIGHT_PX = 36;

export function messageKey(message: MessageRecord): string {
  return `${String(message.partition)}:${message.offset}`;
}

/** Moves focus to the offset button of the row for `key`, when the virtualized table has it rendered. */
export function focusMessageRow(key: string): void {
  document.querySelector<HTMLElement>(`[data-message-key="${CSS.escape(key)}"]`)?.focus();
}

export interface MessagesTableProps {
  readonly mode: 'history' | 'live';
  readonly filtered: readonly MessageRecord[];
  readonly decoder: MessageFiltersValue['decoder'];
  readonly selectedKey: string | null;
  readonly onSelectKey: (key: string | null) => void;
  readonly droppedCount: number;
  readonly missedRanges: readonly MissedOffsetRange[];
  /** Shown under the column headers when `filtered` is empty. */
  readonly emptyState?: ReactNode;
}

function formatOffsetRange({ from, to }: MissedOffsetRange): string {
  return from === to ? `offset ${from}` : `offsets ${from}–${to}`;
}

/** The virtualized message list — its own component so `MessagesPage` isn't also the thing owning a `useVirtualizer` instance and 100+ lines of row markup. */
export function MessagesTable({
  mode,
  filtered,
  decoder,
  selectedKey,
  onSelectKey,
  droppedCount,
  missedRanges,
  emptyState,
}: MessagesTableProps) {
  const scrollRef = useRef<HTMLDivElement>(null);
  const timeZone = localTimeZoneName();

  const virtualizer = useVirtualizer({
    count: filtered.length,
    getScrollElement: () => scrollRef.current,
    estimateSize: () => ROW_HEIGHT_PX,
    getItemKey: (index) => {
      const message = filtered[index];
      return message === undefined ? index : messageKey(message);
    },
    overscan: 16,
  });

  function toggleSelected(key: string): void {
    onSelectKey(key === selectedKey ? null : key);
  }

  return (
    // Sized to its rows, shrinking to the space its flex parent leaves and scrolling the rest.
    <div className="flex min-h-0 flex-col overflow-hidden rounded-xl border border-border">
      {mode === 'live' && (
        // Always rendered while live, so screen readers announce notices that appear mid-stream.
        <div aria-live="polite">
          {droppedCount > 0 && (
            <p className="border-b border-border bg-muted/40 px-3 py-1.5 text-xs text-muted-foreground">
              {droppedCount} message{droppedCount === 1 ? '' : 's'} arrived too fast to keep up with and were dropped
              from this view.
            </p>
          )}
          {missedRanges.map((range) => (
            <p
              key={`${String(range.partition)}:${range.from}`}
              className="border-b border-border bg-muted/40 px-3 py-1.5 text-xs text-muted-foreground"
            >
              Records may be missing on partition {range.partition} ({formatOffsetRange(range)}): the live tail could
              not resume there after reconnecting.
            </p>
          ))}
        </div>
      )}
      <HorizontalScrollRegion
        label="Messages table, scroll horizontally for more columns"
        surface="background"
        className="flex min-h-0 flex-1 flex-col"
        viewportRef={scrollRef}
        viewportClassName="min-h-0 flex-1 scroll-pt-10 overflow-auto"
      >
        <div className="min-w-2xl">
          <table aria-label="Messages" aria-rowcount={filtered.length + 1} role="table" className="grid w-full text-sm">
            <thead role="rowgroup" className="sticky top-0 z-10 grid bg-card">
              <tr
                role="row"
                className="flex border-b border-border bg-muted/40 text-left text-xs font-medium text-muted-foreground"
              >
                <th role="columnheader" scope="col" className={dataTableHeadClass(true, 'w-20 shrink-0')}>
                  Partition
                </th>
                <th role="columnheader" scope="col" className={dataTableHeadClass(true, 'w-24 shrink-0')}>
                  Offset
                </th>
                <th
                  role="columnheader"
                  scope="col"
                  className={dataTableHeadClass(false, 'w-60 shrink-0 whitespace-nowrap')}
                >
                  Timestamp{timeZone === '' ? '' : ` (${timeZone})`}
                </th>
                <th role="columnheader" scope="col" className={dataTableHeadClass(false, 'w-1/4 shrink-0')}>
                  Key
                </th>
                <th role="columnheader" scope="col" className={dataTableHeadClass(false, 'flex-1')}>
                  Value
                </th>
              </tr>
            </thead>
            <tbody
              role="rowgroup"
              style={{ height: `${String(virtualizer.getTotalSize())}px`, position: 'relative', display: 'block' }}
            >
              {virtualizer.getVirtualItems().map((virtualRow) => {
                const message = filtered[virtualRow.index];
                if (message === undefined) return null;
                const key = messageKey(message);
                const decoded = decodeMessage(message, decoder);
                return (
                  <tr
                    role="row"
                    key={key}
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
                    data-selected={key === selectedKey}
                    className="flex cursor-pointer items-center border-b border-border last:border-0 hover:bg-muted/40 data-[selected=true]:bg-accent focus-within:bg-muted/40"
                    onClick={() => toggleSelected(key)}
                  >
                    <td role="cell" className={dataTableCellClass(true, 'w-20 shrink-0 py-1.5')}>
                      {message.partition}
                    </td>
                    <td role="cell" className={dataTableCellClass(true, 'w-24 shrink-0 py-1.5')}>
                      <button
                        type="button"
                        aria-label={`Show message at partition ${String(message.partition)}, offset ${message.offset}`}
                        aria-pressed={key === selectedKey}
                        data-message-key={key}
                        className="min-h-6 min-w-6 rounded px-1 underline underline-offset-2"
                        onClick={(event) => {
                          event.stopPropagation();
                          toggleSelected(key);
                        }}
                      >
                        {message.offset}
                      </button>
                    </td>
                    <td
                      role="cell"
                      className={dataTableCellClass(
                        false,
                        'w-60 shrink-0 py-1.5 whitespace-nowrap text-muted-foreground tabular-nums',
                      )}
                    >
                      <MessageTimestamp value={message.timestamp} showZone={false} />
                    </td>
                    <td
                      role="cell"
                      className={dataTableCellClass(false, 'w-1/4 shrink-0 min-w-0 truncate py-1.5 font-mono text-xs')}
                    >
                      {decoded.key ?? 'null'}
                    </td>
                    <td
                      role="cell"
                      className={dataTableCellClass(false, 'min-w-0 flex-1 truncate py-1.5 font-mono text-xs')}
                    >
                      {decoded.value ?? 'null'}
                    </td>
                  </tr>
                );
              })}
            </tbody>
          </table>
          {filtered.length === 0 &&
            (emptyState ?? (
              <EmptyState
                icon={Inbox}
                title={mode === 'live' ? 'Waiting for messages…' : 'No messages found'}
                description={
                  mode === 'live'
                    ? 'New messages produced to this topic will appear here.'
                    : 'Nothing matched, or this topic has no messages yet.'
                }
              />
            ))}
        </div>
      </HorizontalScrollRegion>
    </div>
  );
}
