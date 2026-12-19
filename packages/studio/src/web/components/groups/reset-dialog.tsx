import { DateTimePicker } from '../ui/date-time-picker';
import { useMemo, useState } from 'react';
import type { GroupOffsetResetTarget, GroupPartitionLag } from '../../../shared/contracts/group';
import { Button } from '../ui/button';
import {
  DataTable,
  DataTableBody,
  DataTableCell,
  DataTableHead,
  DataTableHeader,
  DataTableHeaderRow,
  DataTableRow,
} from '../ui/data-table';
import { Dialog, DialogContent, DialogFooter, DialogHeader, DialogTitle } from '../ui/dialog';
import { Input } from '../ui/input';
import { Select, SelectContent, SelectItem, SelectTrigger, SelectValue } from '../ui/select';
import { browserTimeZone, localDateTimeToEpochMs } from '../../lib/local-date-time';

type ResetKind = GroupOffsetResetTarget['to'];

const RESET_KIND_LABEL: Record<ResetKind, string> = {
  earliest: 'Earliest available offset',
  latest: 'Latest offset',
  offset: 'A specific offset',
  timestamp: 'The offset as of a timestamp',
};

export interface ResetOffsetsDialogProps {
  readonly open: boolean;
  readonly onOpenChange: (open: boolean) => void;
  readonly partitionLag: readonly GroupPartitionLag[];
  readonly pending?: boolean;
  readonly onConfirm: (topic: string, partitions: readonly GroupOffsetResetTarget[]) => void;
}

/**
 * One reset target applied to every partition of the chosen topic — the same shape
 * `kafka-consumer-groups.sh --reset-offsets` exposes (per-topic, not per-partition), which covers
 * the common case without a custom editor for every partition. The current committed offset and
 * lag for that topic is shown as the "before" state so the operator can see what this touches
 * before confirming.
 */
export function ResetOffsetsDialog({ open, onOpenChange, partitionLag, pending, onConfirm }: ResetOffsetsDialogProps) {
  const topics = useMemo(() => [...new Set(partitionLag.map((entry) => entry.topic))], [partitionLag]);
  const [topic, setTopic] = useState<string | null>(topics[0] ?? null);
  const [kind, setKind] = useState<ResetKind>('latest');
  const [offset, setOffset] = useState('0');
  const [timestamp, setTimestamp] = useState('');

  const rows = topic === null ? [] : partitionLag.filter((entry) => entry.topic === topic);
  const timestampMs = localDateTimeToEpochMs(timestamp);
  const canConfirm =
    topic !== null &&
    rows.length > 0 &&
    (kind !== 'offset' || /^\d+$/.test(offset.trim())) &&
    (kind !== 'timestamp' || timestampMs !== undefined);

  function handleConfirm(): void {
    if (!canConfirm || topic === null) return;
    if (kind === 'timestamp') {
      if (timestampMs === undefined) return;
      onConfirm(
        topic,
        rows.map(({ partition }) => ({ partition, to: 'timestamp', timestamp: timestampMs })),
      );
      return;
    }
    const partitions = rows.map(({ partition }): GroupOffsetResetTarget => {
      if (kind === 'offset') return { partition, to: 'offset', offset: offset.trim() };
      return { partition, to: kind };
    });
    onConfirm(topic, partitions);
  }

  return (
    <Dialog open={open} onOpenChange={onOpenChange}>
      <DialogContent>
        <DialogHeader>
          <DialogTitle>Reset offsets</DialogTitle>
        </DialogHeader>

        <div className="flex flex-col gap-4">
          <div className="flex flex-col gap-1.5">
            <label className="text-sm font-medium" htmlFor="reset-topic">
              Topic
            </label>
            <Select value={topic ?? undefined} onValueChange={setTopic}>
              <SelectTrigger id="reset-topic" aria-label="Topic">
                <SelectValue placeholder="Select a topic" />
              </SelectTrigger>
              <SelectContent>
                {topics.map((name) => (
                  <SelectItem key={name} value={name}>
                    {name}
                  </SelectItem>
                ))}
              </SelectContent>
            </Select>
          </div>

          <div className="flex flex-col gap-1.5">
            <label className="text-sm font-medium" htmlFor="reset-kind">
              Reset to
            </label>
            <Select value={kind} onValueChange={(value) => setKind(value as ResetKind)}>
              <SelectTrigger id="reset-kind" aria-label="Reset to">
                <SelectValue />
              </SelectTrigger>
              <SelectContent>
                {(Object.keys(RESET_KIND_LABEL) as ResetKind[]).map((value) => (
                  <SelectItem key={value} value={value}>
                    {RESET_KIND_LABEL[value]}
                  </SelectItem>
                ))}
              </SelectContent>
            </Select>
          </div>

          {kind === 'offset' && (
            <div className="flex flex-col gap-1.5">
              <label className="text-sm font-medium" htmlFor="reset-offset">
                Offset
              </label>
              <Input
                id="reset-offset"
                inputMode="numeric"
                value={offset}
                onChange={(event) => setOffset(event.target.value)}
              />
            </div>
          )}

          {kind === 'timestamp' && (
            <div className="flex flex-col gap-1.5">
              <label className="text-sm font-medium" htmlFor="reset-timestamp">
                Timestamp
              </label>
              <DateTimePicker
                id="reset-timestamp"
                label="Reset offset timestamp"
                value={timestamp}
                onChange={setTimestamp}
              />
              <p className="text-xs text-muted-foreground">
                {`Local time in ${browserTimeZone()}.`}
                {timestampMs !== undefined && ` Resets to the offset as of ${new Date(timestampMs).toISOString()}.`}
              </p>
            </div>
          )}

          {rows.length > 0 && (
            <div className="overflow-hidden rounded-lg border border-border">
              <DataTable>
                <DataTableHeader>
                  <DataTableHeaderRow>
                    <DataTableHead numeric className="py-1.5">
                      Partition
                    </DataTableHead>
                    <DataTableHead numeric className="py-1.5">
                      Committed
                    </DataTableHead>
                    <DataTableHead numeric className="py-1.5">
                      Lag
                    </DataTableHead>
                  </DataTableHeaderRow>
                </DataTableHeader>
                <DataTableBody>
                  {rows.map((row) => (
                    <DataTableRow key={row.partition}>
                      <DataTableCell numeric className="py-1.5">
                        {row.partition}
                      </DataTableCell>
                      <DataTableCell numeric className="py-1.5">
                        {row.committedOffset ?? '—'}
                      </DataTableCell>
                      <DataTableCell numeric className="py-1.5">
                        {row.lag ?? '—'}
                      </DataTableCell>
                    </DataTableRow>
                  ))}
                </DataTableBody>
              </DataTable>
            </div>
          )}
        </div>

        <DialogFooter>
          <Button type="button" variant="outline" onClick={() => onOpenChange(false)}>
            Cancel
          </Button>
          <Button type="button" disabled={!canConfirm || pending === true} onClick={handleConfirm}>
            {pending === true ? 'Resetting…' : 'Reset offsets'}
          </Button>
        </DialogFooter>
      </DialogContent>
    </Dialog>
  );
}
