import { formatLocalDateTime, localDateTimeToEpochMs } from '../lib/local-date-time';
import { DateTimePicker } from '../components/ui/date-time-picker';
import { MessageTimestamp } from '../components/messages/message-timestamp';
import { SelectInput } from '../components/ui/select';
import { Field, Output } from '../components/debug/fields';
import { ComparePanel } from '../components/debug/compare-panel';
import { ScenarioPanel } from '../components/debug/scenario-panel';
import { SchemaPanel } from '../components/debug/schema-panel';
import { ReplayPanel } from '../components/debug/replay-panel';
import { TopicMultiSelect } from '../components/debug/topic-multi-select';
import { useEffect, useRef, useState } from 'react';
import { createLazyRoute } from '@tanstack/react-router';
import { useQuery } from '@tanstack/react-query';
import {
  MAX_SCAN_TOPICS,
  scanRequestSchema,
  type DebugRecord,
  type ScanResult,
  type MessagePredicate,
} from '../../shared/contracts/debug';
import { parseMessageQuery, correlationPredicates } from '../../shared/message-query';
import { PageLayout } from '../components/layout/page';
import { Button } from '../components/ui/button';
import {
  DataTable,
  DataTableBody,
  DataTableCell,
  DataTableHead,
  DataTableHeader,
  DataTableHeaderRow,
  DataTableRow,
} from '../components/ui/data-table';
import { HorizontalScrollRegion } from '../components/ui/horizontal-scroll-region';
import { Input } from '../components/ui/input';
import { Tabs, TabsContent, TabsList, TabsTrigger } from '../components/ui/tabs';
import { apiSend, fetchHealth, healthQueryKey } from '../lib/api';
import { decodeMessageField } from '../lib/decode';
import { compactedState, sampledKeys } from '../lib/debug-analysis';
import { streamDebug, downloadJson } from '../lib/debug-api';
import { fetchProfiles, profilesQueryKey } from '../lib/profiles-api';

export const Route = createLazyRoute('/debug')({ component: DebugPage });
/** Modes grouped by intent: find messages, drive test traffic, then look at the cluster's state. */
const MODE_GROUPS = [
  { label: 'Query', modes: ['Search', 'Correlate'] },
  { label: 'Test', modes: ['Replay', 'Scenarios'] },
  { label: 'Inspect', modes: ['State', 'Partitions', 'Schemas', 'Compare'] },
] as const;
type Mode = (typeof MODE_GROUPS)[number]['modes'][number];
const text = (value: string | null) => (value === null ? 'null' : decodeMessageField(value, 'utf8').text);
const recordId = (record: DebugRecord) => JSON.stringify([record.topic, record.partition, record.offset]);

function pickedTime(value: string, label: string): number {
  const time = localDateTimeToEpochMs(value);
  if (time === undefined) throw new Error(`${label} is not a valid local time`);
  return time;
}

function DebugPage() {
  const { data: profiles } = useQuery({ queryKey: profilesQueryKey, queryFn: fetchProfiles });
  // Profile switches remount all drafts and cancel in-flight requests before their results can be reused.
  return (
    <DebugWorkspace
      key={JSON.stringify(profiles?.active ?? null)}
      profile={profiles?.active ?? null}
      profiles={Object.keys(profiles?.profiles ?? {})}
    />
  );
}

function DebugWorkspace({
  profile,
  profiles,
}: {
  readonly profile: string | null;
  readonly profiles: readonly string[];
}) {
  const [mode, setMode] = useState<Mode>('Search');
  const [topics, setTopics] = useState<readonly string[]>([]);
  const [query, setQuery] = useState('');
  const [correlationField, setCorrelationField] = useState('value.orderId');
  const [correlation, setCorrelation] = useState('');
  const [correlationType, setCorrelationType] = useState<'text' | 'json'>('text');
  const [startTime, setStartTime] = useState('');
  const [endTime, setEndTime] = useState('');
  const [limit, setLimit] = useState('1000');
  const [result, setResult] = useState<ScanResult | null>(null);
  const [progress, setProgress] = useState('');
  const [error, setError] = useState('');
  const [running, setRunning] = useState(false);
  const controller = useRef<AbortController | null>(null);
  const [selected, setSelected] = useState<Set<string>>(new Set());
  const [page, setPage] = useState(0);
  const [replay, setReplay] = useState('[]');
  const [output, setOutput] = useState<unknown>(null);
  const [key, setKey] = useState('');
  const [partitioner, setPartitioner] = useState('default');
  const [schemaBytes, setSchemaBytes] = useState('');
  const [saved, setSaved] = useState<Record<string, unknown>>({});
  const storageKey = `kafka-studio-searches:v1:${JSON.stringify(profile)}`;
  const { data: health } = useQuery({ queryKey: healthQueryKey, queryFn: fetchHealth });
  const canWrite = health?.readOnly === false;
  useEffect(() => {
    try {
      const raw: unknown = JSON.parse(localStorage.getItem(storageKey) ?? '{}');
      if (raw && typeof raw === 'object' && !Array.isArray(raw)) setSaved(raw as Record<string, unknown>);
    } catch {
      /* A corrupt saved search does not prevent a scan. */
    }
    return () => {
      controller.current?.abort();
    };
  }, [storageKey]);

  async function operate(action: (signal: AbortSignal) => Promise<void> | void) {
    controller.current?.abort();
    const current = new AbortController();
    controller.current = current;
    setRunning(true);
    setError('');
    setOutput(null);
    try {
      await action(current.signal);
    } catch (failure) {
      if (!current.signal.aborted) setError(failure instanceof Error ? failure.message : 'Operation failed');
    } finally {
      if (controller.current === current) setRunning(false);
    }
  }
  function buildScan() {
    let predicates: MessagePredicate[] = [];
    if (mode === 'Correlate') predicates = correlationPredicates(correlationField, correlation, correlationType);
    else if (mode === 'Search') predicates = parseMessageQuery(query);
    return scanRequestSchema.parse({
      topics,
      predicates,
      maxRecords: Number(limit),
      maxResults: 1000,
      ...(startTime ? { startTime: pickedTime(startTime, 'From time') } : {}),
      ...(endTime ? { endTime: pickedTime(endTime, 'Through time') } : {}),
    });
  }
  async function scan() {
    await operate(async (signal) => {
      const input = buildScan();
      setResult(null);
      setSelected(new Set());
      setPage(0);
      await streamDebug('/api/debug/scan', input, signal, (event, value) => {
        if (event === 'progress') {
          const progress = value as { scanned: number; matched: number };
          setProgress(`Scanned ${String(progress.scanned)}; matched ${String(progress.matched)}`);
        }
        if (event === 'result') {
          const final = value as ScanResult;
          setResult(final);
          setProgress(`Scanned ${String(final.scanned)}; matched ${String(final.matched)}; ${final.reason}`);
        }
      });
    });
  }
  function saveSearch() {
    try {
      const input = buildScan();
      const name = `${topics.join(', ')}: ${query || 'all records'}`;
      const next = { ...saved, [name]: input };
      localStorage.setItem(storageKey, JSON.stringify(next));
      setSaved(next);
      setError('');
    } catch (failure) {
      setError(failure instanceof Error ? failure.message : 'Could not save search');
    }
  }
  function loadSearch(name: string) {
    const parsed = scanRequestSchema.safeParse(saved[name]);
    if (!parsed.success) {
      setError('This saved search is invalid');
      return;
    }
    setTopics(parsed.data.topics);
    setLimit(String(parsed.data.maxRecords));
    const operators = { eq: '==', ne: '!=', contains: 'contains', gt: '>', gte: '>=', lt: '<', lte: '<=' };
    setQuery(
      parsed.data.predicates
        .map((entry) => `${entry.field} ${operators[entry.operator]} ${JSON.stringify(entry.value)}`)
        .join(' AND '),
    );
    const localDate = (time: number | undefined) => (time === undefined ? '' : formatLocalDateTime(new Date(time)));
    setStartTime(localDate(parsed.data.startTime));
    setEndTime(localDate(parsed.data.endTime));
  }
  function stage(records: readonly DebugRecord[]) {
    setReplay(
      JSON.stringify(
        records.map(({ key, value, headers, headerValues }) => ({ key, value, headers: headerValues ?? headers })),
        null,
        2,
      ),
    );
    setMode('Replay');
  }
  function changeMode(next: Mode) {
    setMode(next);
    setResult(null);
    setSelected(new Set());
    setPage(0);
    setProgress('');
    setOutput(null);
    setError('');
  }
  const records = result?.records ?? [];
  const displayed =
    mode === 'Correlate' ? [...records].sort((a, b) => Number(BigInt(a.timestamp) - BigInt(b.timestamp))) : records;
  const isScanMode = mode === 'Search' || mode === 'Correlate' || mode === 'State' || mode === 'Partitions';
  // One tab list per group: each gets its own name for assistive technology, and the arrow keys
  // move within a group while Tab moves between groups.
  const controls = (
    <div className="flex flex-wrap items-center gap-x-5 gap-y-2">
      {MODE_GROUPS.map((group) => (
        <div key={group.label} className="flex items-center gap-2">
          <span aria-hidden="true" className="text-xs font-medium tracking-widest text-muted-foreground uppercase">
            {group.label}
          </span>
          <TabsList size="sm" aria-label={`${group.label} modes`}>
            {group.modes.map((item) => (
              <TabsTrigger key={item} value={item} disabled={running}>
                {item}
              </TabsTrigger>
            ))}
          </TabsList>
        </div>
      ))}
    </div>
  );
  return (
    <Tabs
      value={mode}
      onValueChange={(next) => changeMode(next as Mode)}
      className="flex min-h-0 min-w-0 flex-1 flex-col"
    >
      <PageLayout toolbar={controls}>
        <div className="flex flex-col gap-5">
          <p className="text-sm text-muted-foreground">
            Debugger · profile {profile ?? 'default'}. Reads use isolated consumers and do not commit group offsets.
          </p>
          {isScanMode && (
            <TabsContent value={mode} className="flex flex-col gap-5">
              <section className="flex flex-col gap-4 rounded-xl border border-border p-4" aria-label="Scan options">
                <TopicMultiSelect
                  label="Topics"
                  value={topics}
                  onChange={setTopics}
                  max={MAX_SCAN_TOPICS}
                  disabled={running}
                />
                {mode === 'Search' && (
                  <Field label="Query (all conditions must match)">
                    <Input
                      value={query}
                      onChange={(event) => setQuery(event.target.value)}
                      spellCheck={false}
                      autoComplete="off"
                      placeholder={'value.orderId == "123" AND headers.source == "checkout"'}
                    />
                  </Field>
                )}
                {mode === 'Correlate' && (
                  <div className="grid gap-4 sm:grid-cols-3">
                    <Field label="Correlation field">
                      <Input
                        value={correlationField}
                        onChange={(event) => setCorrelationField(event.target.value)}
                        spellCheck={false}
                        autoComplete="off"
                      />
                    </Field>
                    <Field label="Correlation value type">
                      <SelectInput
                        aria-label="Correlation value type"
                        value={correlationType}
                        onValueChange={(value) => setCorrelationType(value === 'json' ? 'json' : 'text')}
                        items={[
                          { value: 'text', label: 'Text' },
                          { value: 'json', label: 'JSON literal (number, boolean, null, or quoted text)' },
                        ]}
                      />
                    </Field>
                    <Field label="Exact correlation value">
                      <Input
                        value={correlation}
                        onChange={(event) => setCorrelation(event.target.value)}
                        spellCheck={false}
                        autoComplete="off"
                      />
                    </Field>
                  </div>
                )}
                <div className="grid gap-4 sm:grid-cols-3">
                  <Field label="From time (local)">
                    <DateTimePicker label="From time (local)" value={startTime} onChange={setStartTime} />
                  </Field>
                  <Field label="Through time (local)">
                    <DateTimePicker label="Through time (local)" value={endTime} onChange={setEndTime} />
                  </Field>
                  <Field label="Maximum scanned records">
                    <Input
                      type="number"
                      inputMode="numeric"
                      min={1}
                      max={10000}
                      value={limit}
                      onChange={(event) => setLimit(event.target.value)}
                    />
                  </Field>
                </div>
                <div className="flex flex-wrap gap-2">
                  <Button disabled={running} onClick={() => void scan()}>
                    Scan snapshot
                  </Button>
                  {mode === 'Search' && (
                    <Button variant="outline" disabled={running} onClick={saveSearch}>
                      Save search locally
                    </Button>
                  )}
                </div>
                {mode === 'Search' && Object.keys(saved).length > 0 && (
                  <Field label="Saved searches">
                    <SelectInput
                      aria-label="Saved searches"
                      value=""
                      onValueChange={loadSearch}
                      items={[
                        { value: '', label: 'Load a search…' },
                        ...Object.keys(saved).map((name) => ({ value: name, label: name })),
                      ]}
                    />
                  </Field>
                )}
                <p className="text-xs text-muted-foreground">
                  Bounds: 30 seconds, 16 MiB, up to 10,000 scanned records and 1,000 results across all topics. Offset
                  and timestamp query values must be quoted decimal strings. Scans start at retained history or the
                  chosen time.
                </p>
              </section>
              {mode === 'Correlate' && (
                <p className="text-sm">
                  Matches are ordered by record timestamp. Correlation and timestamp order do not prove causality or
                  processing latency.
                </p>
              )}
              {result && (
                <details>
                  <summary className="cursor-pointer text-sm">
                    Scan coverage — {result.complete ? 'complete within captured bounds' : `partial (${result.reason})`}
                  </summary>
                  <Output value={result.coverage} />
                </details>
              )}
              {(mode === 'Search' || mode === 'Correlate') && result && (
                <>
                  <div className="flex flex-wrap items-center gap-2">
                    <Button
                      variant="outline"
                      disabled={selected.size === 0 || selected.size > 100 || !canWrite}
                      onClick={() => stage(records.filter((record) => selected.has(recordId(record))))}
                    >
                      Stage selected for replay ({selected.size})
                    </Button>
                    <Button variant="outline" onClick={() => downloadJson('kafka-search.json', result)}>
                      Export results and coverage
                    </Button>
                  </div>
                  <div className="overflow-hidden rounded-xl border border-border bg-card text-card-foreground">
                    <HorizontalScrollRegion label="Search results" viewportClassName="overflow-auto">
                      <DataTable>
                        <DataTableHeader>
                          <DataTableHeaderRow>
                            <DataTableHead>Select</DataTableHead>
                            <DataTableHead>Topic / partition / offset</DataTableHead>
                            <DataTableHead>Timestamp</DataTableHead>
                            <DataTableHead>Key</DataTableHead>
                            <DataTableHead>Value</DataTableHead>
                          </DataTableHeaderRow>
                        </DataTableHeader>
                        <DataTableBody>
                          {displayed.slice(page * 50, (page + 1) * 50).map((record) => (
                            <DataTableRow key={recordId(record)}>
                              <DataTableCell>
                                <input
                                  type="checkbox"
                                  className="size-6 focus-visible:outline-2 focus-visible:outline-offset-2 focus-visible:outline-ring"
                                  aria-label={`Select ${record.topic} ${String(record.partition)} ${record.offset}`}
                                  checked={selected.has(recordId(record))}
                                  onChange={(event) =>
                                    setSelected((previous) => {
                                      const next = new Set(previous);
                                      if (event.target.checked) next.add(recordId(record));
                                      else next.delete(recordId(record));
                                      return next;
                                    })
                                  }
                                />
                              </DataTableCell>
                              <DataTableCell className="whitespace-nowrap tabular-nums">
                                {record.topic} / {record.partition} / {record.offset}
                              </DataTableCell>
                              <DataTableCell className="whitespace-nowrap tabular-nums">
                                <MessageTimestamp value={record.timestamp} />
                              </DataTableCell>
                              <DataTableCell className="max-w-48 truncate font-mono text-xs">
                                {text(record.key)}
                              </DataTableCell>
                              <DataTableCell className="max-w-96">
                                <details>
                                  <summary className="cursor-pointer truncate">
                                    {text(record.value).slice(0, 100)}
                                  </summary>
                                  <Output
                                    value={{
                                      ...record,
                                      decodedKey: text(record.key),
                                      decodedValue: text(record.value),
                                    }}
                                  />
                                  <Button
                                    variant="outline"
                                    size="sm"
                                    onClick={() => {
                                      setSchemaBytes(record.value ?? '');
                                      setMode('Schemas');
                                    }}
                                  >
                                    Decode with schema
                                  </Button>
                                </details>
                              </DataTableCell>
                            </DataTableRow>
                          ))}
                        </DataTableBody>
                      </DataTable>
                      {records.length === 0 && (
                        <p className="p-4 text-sm text-muted-foreground">
                          No matches within the reported scan coverage.
                        </p>
                      )}
                    </HorizontalScrollRegion>
                  </div>
                  <div className="flex items-center gap-2">
                    <Button variant="outline" disabled={page === 0} onClick={() => setPage(page - 1)}>
                      Previous
                    </Button>
                    <span className="text-sm tabular-nums">Page {page + 1}</span>
                    <Button
                      variant="outline"
                      disabled={(page + 1) * 50 >= records.length}
                      onClick={() => setPage(page + 1)}
                    >
                      Next
                    </Button>
                  </div>
                </>
              )}
              {mode === 'State' && (
                <section aria-label="Compacted state" className="flex flex-col gap-3">
                  <p className="text-sm">
                    Latest observed value per topic, partition, and key. Tombstones remain visible. A partial scan or a
                    start-time filter is a partial state view; null keys are excluded.
                  </p>
                  {compactedState(records).map(({ latest, history, tombstone }) => (
                    <details key={recordId(latest)} className="rounded-lg border border-border p-3">
                      <summary className="cursor-pointer text-sm">
                        {latest.topic} / {latest.partition} · {text(latest.key)} ·{' '}
                        {tombstone ? 'deleted (tombstone)' : 'value'} · {history.length} observed versions
                      </summary>
                      <Output
                        value={history.map((record) => ({
                          offset: record.offset,
                          value: record.value === null ? null : text(record.value),
                        }))}
                      />
                    </details>
                  ))}
                </section>
              )}
              {mode === 'Partitions' && (
                <section
                  className="flex flex-col gap-4 rounded-xl border border-border p-4"
                  aria-label="Partition inspector"
                >
                  <p className="text-sm">
                    Lookup uses the first topic above and the selected built-in partitioner. Custom and sticky routing
                    cannot be predicted from a key alone.
                  </p>
                  <Field label="Key (UTF-8)">
                    <Input
                      value={key}
                      onChange={(event) => setKey(event.target.value)}
                      spellCheck={false}
                      autoComplete="off"
                    />
                  </Field>
                  <Field label="Partitioner">
                    <SelectInput
                      aria-label="Partitioner"
                      value={partitioner}
                      onValueChange={setPartitioner}
                      items={[
                        { value: 'default', label: 'Default (murmur2)' },
                        { value: 'legacy', label: 'Legacy' },
                      ]}
                    />
                  </Field>
                  <Button
                    disabled={running}
                    onClick={() =>
                      void operate(async (signal) => {
                        setOutput(
                          await apiSend(
                            'POST',
                            '/api/debug/partition',
                            {
                              topic: topics[0],
                              key,
                              partitioner,
                            },
                            signal,
                          ),
                        );
                      })
                    }
                  >
                    Find partition
                  </Button>
                  {result && (
                    <>
                      <h2 className="font-semibold">Distribution in this scan</h2>
                      <Output
                        value={Object.fromEntries(
                          [...new Set(records.map((record) => `${record.topic}/${String(record.partition)}`))].map(
                            (partition) => [
                              partition,
                              records.filter((record) => `${record.topic}/${String(record.partition)}` === partition)
                                .length,
                            ],
                          ),
                        )}
                      />
                      <h2 className="font-semibold">Most frequent sampled keys</h2>
                      <Output value={sampledKeys(records)} />
                    </>
                  )}
                </section>
              )}
            </TabsContent>
          )}
          <TabsContent value="Replay" forceMount>
            <ReplayPanel
              running={running}
              canWrite={canWrite}
              operate={operate}
              setOutput={setOutput}
              replay={replay}
              setReplay={setReplay}
            />
          </TabsContent>
          <TabsContent value="Schemas" forceMount>
            <SchemaPanel
              running={running}
              canWrite={canWrite}
              operate={operate}
              setOutput={setOutput}
              schemaBytes={schemaBytes}
              setSchemaBytes={setSchemaBytes}
              onStage={(value) => {
                setReplay(value);
                setMode('Replay');
              }}
            />
          </TabsContent>
          <TabsContent value="Scenarios" forceMount>
            <ScenarioPanel
              running={running}
              canWrite={canWrite}
              operate={operate}
              setOutput={setOutput}
              setError={setError}
            />
          </TabsContent>
          <TabsContent value="Compare" forceMount>
            <ComparePanel
              running={running}
              operate={operate}
              setOutput={setOutput}
              profile={profile}
              profiles={profiles}
            />
          </TabsContent>
          <div role="status" aria-live="polite" className="text-sm">
            {running ? `Running… ${progress}` : progress}
          </div>
          {running && (
            <Button
              variant="outline"
              onClick={() => {
                controller.current?.abort();
                setProgress('Cancelled. Writes already acknowledged remain in Kafka.');
              }}
            >
              Cancel operation
            </Button>
          )}
          {error && (
            <div role="alert" className="rounded-lg border border-destructive p-3 text-sm">
              {error}
            </div>
          )}
          {output !== null && (
            <section aria-label="Operation results">
              <h2 className="mb-2 font-semibold">Results</h2>
              <Output value={output} />
            </section>
          )}
        </div>
      </PageLayout>
    </Tabs>
  );
}
