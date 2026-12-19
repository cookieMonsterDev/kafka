import { useMemo, useState } from 'react';
import { Check, Copy, Trash2, TriangleAlert, X } from 'lucide-react';
import { useMutation, useQueryClient } from '@tanstack/react-query';
import type { MessageRecord } from '../../../shared/contracts/message';
import { decodeMessageField, formatJsonPayload, type DecodeResult } from '../../lib/decode';
import { errorMessage } from '../../lib/error-message';
import { cn } from '../../lib/utils';
import { deleteRecords, messagesQueryKeys } from '../../lib/messages-api';
import { MessageTimestamp } from './message-timestamp';
import { Badge } from '../ui/badge';
import { Button } from '../ui/button';
import { ConfirmDialog } from '../ui/confirm-dialog';
import { Tabs, TabsContent, TabsList, TabsTrigger } from '../ui/tabs';
import { toast } from '../ui/toast';
import type { MessageFiltersValue } from './filters';

const COPY_CONFIRMATION_MS = 1500;

/** Matches the rail's root, so the page can tell whether focus is inside it. */
export const MESSAGE_DETAIL_SELECTOR = '[data-message-detail]';

type CopyState = 'idle' | 'copied' | 'failed';

/**
 * Copies decoded text to the clipboard, with an inline result instead of only a toast — the toast
 * can be missed while looking at the rail. A failure stays marked until the next attempt.
 */
function CopyButton({ text, label }: { readonly text: string; readonly label: string }) {
  const [state, setState] = useState<CopyState>('idle');

  async function handleCopy(): Promise<void> {
    try {
      await navigator.clipboard.writeText(text);
      setState('copied');
      setTimeout(() => setState((current) => (current === 'copied' ? 'idle' : current)), COPY_CONFIRMATION_MS);
    } catch (error) {
      setState('failed');
      toast({ title: 'Could not copy to clipboard', description: errorMessage(error), variant: 'destructive' });
    }
  }

  return (
    <span className="flex items-center gap-1.5">
      <span role="status" className={state === 'failed' ? 'text-xs text-destructive' : 'sr-only'}>
        {state === 'copied' && `${label}: copied to clipboard`}
        {state === 'failed' && 'Could not copy'}
      </span>
      <Button type="button" variant="ghost" size="icon-xs" aria-label={label} onClick={() => void handleCopy()}>
        {state === 'copied' && <Check className="size-3.5 text-primary" aria-hidden="true" />}
        {state === 'failed' && <TriangleAlert className="size-3.5 text-destructive" aria-hidden="true" />}
        {state === 'idle' && <Copy className="size-3.5" aria-hidden="true" />}
      </Button>
    </span>
  );
}

type PayloadView = 'formatted' | 'raw';

const PAYLOAD_PRE_CLASS =
  'overflow-auto rounded-lg border border-border bg-muted/30 p-2 font-mono text-xs focus-visible:outline-2 focus-visible:outline-offset-2 focus-visible:outline-ring';

interface PayloadFieldProps {
  readonly label: 'Key' | 'Value';
  /** `null` for a missing key or a tombstone value. */
  readonly decoded: DecodeResult | null;
  /** Offer the indented layout for JSON text. Off for decoders whose output is never JSON text or is indented already. */
  readonly reformat: boolean;
  readonly maxHeightClass: string;
}

/**
 * One decoded key or value. A JSON object or array is indented by default, with a `Formatted | Raw`
 * switch, and its lines scroll sideways instead of breaking inside identifiers. Other text wraps.
 */
function PayloadField({ label, decoded, reformat, maxHeightClass }: PayloadFieldProps) {
  const [view, setView] = useState<PayloadView>('formatted');
  const raw = decoded === null ? 'null' : decoded.text;
  const formatted = useMemo(() => (reformat ? formatJsonPayload(raw) : null), [reformat, raw]);
  const shown = formatted !== null && view === 'formatted' ? formatted : raw;
  const field = label.toLowerCase();
  const pre = (
    <pre
      tabIndex={0}
      role="region"
      aria-label={`Message ${field}`}
      className={cn(
        PAYLOAD_PRE_CLASS,
        maxHeightClass,
        formatted === null ? 'break-all whitespace-pre-wrap' : 'whitespace-pre',
      )}
    >
      {shown}
    </pre>
  );

  return (
    <Tabs value={view} onValueChange={(next) => setView(next as PayloadView)} className="flex min-w-0 flex-col gap-1.5">
      <div className="flex min-h-6 items-center justify-between gap-2">
        <span className="text-sm font-medium">{label}</span>
        <div className="flex items-center gap-1.5">
          {formatted !== null && (
            <TabsList size="sm" aria-label={`${label} layout`}>
              <TabsTrigger value="formatted">Formatted</TabsTrigger>
              <TabsTrigger value="raw">Raw</TabsTrigger>
            </TabsList>
          )}
          <CopyButton text={shown} label={`Copy ${field}`} />
        </div>
      </div>
      {formatted === null ? (
        pre
      ) : (
        // The <pre> inside is the tab stop; a focusable panel around it would be a second one.
        <TabsContent value={view} tabIndex={-1}>
          {pre}
        </TabsContent>
      )}
      {decoded?.error !== undefined && <p className="text-xs text-muted-foreground">{decoded.error}</p>}
    </Tabs>
  );
}

export interface MessageDetailRailProps {
  readonly topic: string;
  readonly message: MessageRecord;
  readonly decoder: MessageFiltersValue['decoder'];
  /** Clears the selection. Also bound to Escape by the page. */
  readonly onClose: () => void;
}

export function MessageDetailRail({ topic, message, decoder, onClose }: MessageDetailRailProps) {
  const queryClient = useQueryClient();
  const key = message.key === null ? null : decodeMessageField(message.key, decoder);
  const value = message.value === null ? null : decodeMessageField(message.value, decoder);
  const headerEntries = Object.entries(message.headers);

  const deleteMutation = useMutation({
    mutationFn: () =>
      deleteRecords(topic, {
        partitions: [{ partition: message.partition, beforeOffset: String(BigInt(message.offset) + 1n) }],
      }),
    onSuccess: () => queryClient.invalidateQueries({ queryKey: messagesQueryKeys.all }),
  });

  return (
    <div data-message-detail="" className="flex min-w-0 flex-col gap-4">
      <div className="flex items-start justify-between gap-2">
        <div className="flex flex-wrap items-center gap-2 pt-1">
          <Badge variant="outline">Partition {message.partition}</Badge>
          <Badge variant="outline">Offset {message.offset}</Badge>
        </div>
        <Button type="button" variant="ghost" size="icon-sm" aria-label="Close message detail" onClick={onClose}>
          <X className="size-4" aria-hidden="true" />
        </Button>
      </div>
      <dl className="grid grid-cols-[auto_1fr] gap-x-3 gap-y-1 text-sm">
        <dt className="text-muted-foreground">Timestamp</dt>
        <dd>
          <MessageTimestamp value={message.timestamp} />
        </dd>
        <dt className="text-muted-foreground">Size</dt>
        <dd>{message.size} B</dd>
      </dl>

      <PayloadField label="Key" decoded={key} reformat={decoder === 'utf8'} maxHeightClass="max-h-32" />
      <PayloadField label="Value" decoded={value} reformat={decoder === 'utf8'} maxHeightClass="max-h-96" />

      {headerEntries.length > 0 && (
        <div className="flex flex-col gap-1.5">
          <span className="text-sm font-medium">Headers</span>
          <dl className="flex flex-col gap-1 text-xs">
            {headerEntries.map(([headerKey, headerValue]) => (
              <div key={headerKey} className="flex gap-2">
                <dt className="shrink-0 font-medium text-muted-foreground">{headerKey}</dt>
                <dd className="min-w-0 break-all">
                  {headerValue === null ? 'null' : decodeMessageField(headerValue, decoder).text}
                </dd>
              </div>
            ))}
          </dl>
        </div>
      )}

      <div className="mt-2 border-t border-border pt-4">
        <ConfirmDialog
          trigger={
            // The label is wider than the xl rail; wrap it instead of letting the rail clip it.
            <Button
              type="button"
              variant="destructive"
              size="sm"
              className="h-auto min-h-8 w-full justify-start py-1.5 text-left whitespace-normal"
            >
              <Trash2 className="size-4" aria-hidden="true" />
              Delete this record and everything before it
            </Button>
          }
          title="Delete records?"
          description={`Permanently deletes every record on partition ${String(message.partition)} up to and including offset ${message.offset}. This cannot be undone.`}
          confirmValue={topic}
          confirmLabel="Delete records"
          pending={deleteMutation.isPending}
          onConfirm={() => deleteMutation.mutate()}
        />
        {deleteMutation.isError && (
          <p className="mt-2 text-sm text-destructive" role="alert">
            {errorMessage(deleteMutation.error) ?? 'delete failed'}
          </p>
        )}
      </div>
    </div>
  );
}
