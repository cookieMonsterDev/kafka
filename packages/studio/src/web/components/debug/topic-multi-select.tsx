import { useId, useMemo, useState } from 'react';
import { Plus, X } from 'lucide-react';
import { useQuery } from '@tanstack/react-query';
import { Button } from '../ui/button';
import { ErrorState } from '../ui/error-state';
import { Input } from '../ui/input';
import { Popover, PopoverContent, PopoverTrigger } from '../ui/popover';
import { listTopics, topicQueryKeys } from '../../lib/topics-api';
import { topicAccentClass } from '../../lib/topic-accent';

/** A cluster can hold thousands of topics; the list shows this many matches and the filter narrows them. */
const OPTION_LIMIT = 100;

export interface TopicMultiSelectProps {
  readonly label: string;
  readonly value: readonly string[];
  readonly onChange: (topics: readonly string[]) => void;
  readonly max: number;
  readonly disabled?: boolean;
}

/**
 * Picks up to `max` topics from the cluster's topic list instead of typing them: the chosen topics
 * show as removable chips, and "Add topic" opens a filterable checklist. A chosen topic that is no
 * longer on the cluster (from a saved search) keeps its chip, so the viewer can see and remove it.
 */
export function TopicMultiSelect({ label, value, onChange, max, disabled = false }: TopicMultiSelectProps) {
  const labelId = useId();
  const countId = useId();
  const [filter, setFilter] = useState('');
  const topics = useQuery({ queryKey: topicQueryKeys.list(), queryFn: listTopics });

  const selected = useMemo(() => new Set(value), [value]);
  const atMax = value.length >= max;
  const options = useMemo(() => {
    const needle = filter.trim().toLowerCase();
    const names = (topics.data?.topics ?? []).map((topic) => topic.name);
    return needle === '' ? names : names.filter((name) => name.toLowerCase().includes(needle));
  }, [topics.data, filter]);
  const shown = options.slice(0, OPTION_LIMIT);

  function toggle(topic: string): void {
    onChange(selected.has(topic) ? value.filter((entry) => entry !== topic) : [...value, topic]);
  }

  return (
    <div role="group" aria-labelledby={labelId} className="flex min-w-0 flex-col gap-2 text-sm">
      <span id={labelId} className="font-medium">
        {label}
      </span>
      <div className="flex min-h-9 flex-wrap items-center gap-1.5 rounded-lg border border-input/45 bg-secondary/30 p-1.5">
        {value.map((topic) => (
          <span
            key={topic}
            className="inline-flex max-w-full items-center gap-1.5 rounded-md border border-border bg-muted py-0.5 pr-0.5 pl-2"
          >
            <span aria-hidden="true" className={`size-2 shrink-0 rounded-full ${topicAccentClass(topic)}`} />
            <span className="truncate">{topic}</span>
            <Button
              type="button"
              variant="ghost"
              size="icon-xs"
              disabled={disabled}
              aria-label={`Remove ${topic}`}
              onClick={() => toggle(topic)}
            >
              <X className="size-3.5" aria-hidden="true" />
            </Button>
          </span>
        ))}
        <Popover
          onOpenChange={(next) => {
            if (!next) setFilter('');
          }}
        >
          <PopoverTrigger asChild>
            <Button type="button" variant="ghost" size="sm" disabled={disabled} aria-describedby={countId}>
              <Plus className="size-4" aria-hidden="true" />
              {value.length === 0 ? 'Choose topics' : 'Add topic'}
            </Button>
          </PopoverTrigger>
          <PopoverContent align="start" className="flex w-72 flex-col gap-2 p-2">
            <Input
              type="search"
              aria-label="Filter topics"
              placeholder="Filter topics…"
              value={filter}
              onChange={(event) => setFilter(event.target.value)}
            />
            {topics.isPending && <p className="px-2 py-3 text-sm text-muted-foreground">Loading topics…</p>}
            {topics.isError && (
              <ErrorState
                className="py-4"
                title="Could not load topics"
                error={topics.error}
                onRetry={() => void topics.refetch()}
              />
            )}
            {topics.data !== undefined && (
              <fieldset className="max-h-64 overflow-y-auto">
                <legend className="sr-only">{label}</legend>
                {options.length === 0 && (
                  <p className="px-2 py-3 text-sm text-muted-foreground">
                    {filter.trim() === '' ? 'No topics on this cluster' : 'No matching topics'}
                  </p>
                )}
                {shown.map((topic) => {
                  const checked = selected.has(topic);
                  return (
                    <label
                      key={topic}
                      className="flex cursor-pointer items-center gap-2.5 rounded-md px-2 py-1.5 text-sm hover:bg-muted/50 has-disabled:cursor-not-allowed has-disabled:opacity-50"
                    >
                      <input
                        type="checkbox"
                        className="size-4 shrink-0 accent-primary"
                        checked={checked}
                        disabled={!checked && atMax}
                        onChange={() => toggle(topic)}
                      />
                      <span aria-hidden="true" className={`size-2 shrink-0 rounded-full ${topicAccentClass(topic)}`} />
                      <span className="min-w-0 truncate">{topic}</span>
                    </label>
                  );
                })}
                {options.length > shown.length && (
                  <p className="px-2 py-2 text-xs text-muted-foreground">
                    Showing {shown.length} of {options.length} topics. Filter to find the rest.
                  </p>
                )}
              </fieldset>
            )}
          </PopoverContent>
        </Popover>
        <span id={countId} className="ml-auto px-1 text-xs text-muted-foreground tabular-nums">
          {value.length} of {max}
        </span>
      </div>
    </div>
  );
}
