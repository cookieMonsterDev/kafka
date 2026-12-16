import { useId, useRef, useState } from 'react';
import { CalendarIcon } from 'lucide-react';
import { Button } from './button';
import { Calendar } from './calendar';
import { Popover, PopoverContent, PopoverTrigger } from './popover';
import { Select, SelectContent, SelectItem, SelectTrigger, SelectValue } from './select';
import {
  browserTimeZone,
  formatLocalDateTime,
  formatUtcOffset,
  localDateTimeValue,
  parseLocalDateTime,
  utcOffsetMinutes,
  wallClockAsUtc,
  wallClockOf,
  type WallClock,
} from '../../lib/local-date-time';
import { cn } from '../../lib/utils';

const HOURS = Array.from({ length: 24 }, (_, index) => String(index).padStart(2, '0'));
const MINUTES = Array.from({ length: 60 }, (_, index) => String(index).padStart(2, '0'));
const OCCURRENCE_LABELS = ['First', 'Second'];

/** Formats wall-clock fields stored as UTC, so the browser's own DST rules cannot shift them. */
const WALL_CLOCK_FORMAT = new Intl.DateTimeFormat(undefined, {
  timeZone: 'UTC',
  year: 'numeric',
  month: 'short',
  day: 'numeric',
  hour: '2-digit',
  minute: '2-digit',
  hourCycle: 'h23',
});

const utcOffsetLabel = (date: Date) => `UTC${formatUtcOffset(utcOffsetMinutes(date))}`;

/**
 * Picks a wall-clock time in the browser's time zone. The value is `YYYY-MM-DDTHH:mm±HH:mm`
 * (see `local-date-time.ts`); a local time that a DST change skips has no offset and no instant.
 */
export function DateTimePicker({
  value,
  onChange,
  id,
  label,
  disabled = false,
  className,
}: {
  readonly value: string;
  readonly onChange: (value: string) => void;
  readonly label: string;
  readonly id?: string;
  readonly disabled?: boolean;
  readonly className?: string;
}) {
  const [open, setOpen] = useState(false);
  const contentRef = useRef<HTMLDivElement>(null);
  const generatedId = useId();
  const valueId = `${generatedId}-value`;
  const hourId = `${generatedId}-hour`;
  const minuteId = `${generatedId}-minute`;
  const occurrenceId = `${generatedId}-occurrence`;
  const timeZone = browserTimeZone();
  const selected = parseLocalDateTime(value);
  const wallClock = selected?.wallClock;
  const instant = selected?.instant;
  const occurrences = selected?.occurrences ?? [];
  const isSkipped = selected !== undefined && occurrences.length === 0;
  const hour = String(wallClock?.hour ?? 0).padStart(2, '0');
  const minute = String(wallClock?.minute ?? 0).padStart(2, '0');
  const selectedDay = wallClock ? new Date(wallClock.year, wallClock.month - 1, wallClock.day) : undefined;

  function changeWallClock(next: WallClock) {
    onChange(localDateTimeValue(next, instant ? utcOffsetMinutes(instant) : undefined));
  }
  function selectDay(date: Date | undefined) {
    if (!date) return;
    changeWallClock({ ...wallClockOf(date), hour: wallClock?.hour ?? 0, minute: wallClock?.minute ?? 0 });
  }
  function selectTime(hours: string, minutes: string) {
    changeWallClock({ ...(wallClock ?? wallClockOf(new Date())), hour: Number(hours), minute: Number(minutes) });
  }
  function selectOccurrence(time: string) {
    onChange(formatLocalDateTime(new Date(Number(time))));
  }

  let zoneLabel = '';
  if (instant) zoneLabel = utcOffsetLabel(instant);
  else if (isSkipped) zoneLabel = 'not a valid local time';

  return (
    <Popover open={open} onOpenChange={setOpen}>
      <PopoverTrigger asChild>
        <Button
          id={id}
          type="button"
          variant="outline"
          disabled={disabled}
          aria-label={label}
          aria-describedby={valueId}
          className={cn(
            'h-10 w-full min-w-0 justify-start gap-2 px-3 text-left font-normal',
            !wallClock && 'text-muted-foreground',
            className,
          )}
        >
          <CalendarIcon aria-hidden="true" className="size-4 shrink-0" />
          <span id={valueId} className="flex min-w-0 items-baseline gap-1.5">
            <span className="truncate">
              {wallClock ? WALL_CLOCK_FORMAT.format(wallClockAsUtc(wallClock)) : 'Pick date and time'}
            </span>{' '}
            {zoneLabel && (
              <span className={cn('shrink-0 text-xs', isSkipped ? 'text-destructive' : 'text-muted-foreground')}>
                {zoneLabel}
              </span>
            )}
          </span>
        </Button>
      </PopoverTrigger>
      <PopoverContent
        ref={contentRef}
        onOpenAutoFocus={(event) => {
          const day = contentRef.current?.querySelector<HTMLButtonElement>('[data-day][tabindex="0"]');
          if (day) {
            event.preventDefault();
            day.focus();
          }
        }}
        align="start"
        className="max-h-(--radix-popover-content-available-height) w-auto max-w-[calc(100vw-2rem)] overflow-y-auto p-0"
        aria-label={label}
      >
        <Calendar mode="single" selected={selectedDay} defaultMonth={selectedDay} onSelect={selectDay} autoFocus />
        <div className="grid grid-cols-2 gap-3 border-t border-border p-3">
          <div className="flex flex-col gap-1.5">
            <label htmlFor={hourId} className="text-xs font-medium">
              Hour (24h)
            </label>
            <Select value={hour} onValueChange={(next) => selectTime(next, minute)}>
              <SelectTrigger id={hourId} aria-label={`${label}: hour`} className="h-9 w-full px-3">
                <SelectValue />
              </SelectTrigger>
              <SelectContent position="popper">
                {HOURS.map((item) => (
                  <SelectItem key={item} value={item}>
                    {item}
                  </SelectItem>
                ))}
              </SelectContent>
            </Select>
          </div>
          <div className="flex flex-col gap-1.5">
            <label htmlFor={minuteId} className="text-xs font-medium">
              Minute
            </label>
            <Select value={minute} onValueChange={(next) => selectTime(hour, next)}>
              <SelectTrigger id={minuteId} aria-label={`${label}: minute`} className="h-9 w-full px-3">
                <SelectValue />
              </SelectTrigger>
              <SelectContent position="popper">
                {MINUTES.map((item) => (
                  <SelectItem key={item} value={item}>
                    {item}
                  </SelectItem>
                ))}
              </SelectContent>
            </Select>
          </div>
          {occurrences.length > 1 && (
            <div className="col-span-2 flex flex-col gap-1.5">
              <label htmlFor={occurrenceId} className="text-xs font-medium">
                Repeated time
              </label>
              <Select value={instant ? String(instant.getTime()) : undefined} onValueChange={selectOccurrence}>
                <SelectTrigger id={occurrenceId} aria-label={`${label}: occurrence`} className="h-9 w-full px-3">
                  <SelectValue placeholder="Choose an occurrence" />
                </SelectTrigger>
                <SelectContent position="popper">
                  {occurrences.map((occurrence, index) => (
                    <SelectItem key={occurrence.getTime()} value={String(occurrence.getTime())}>
                      {`${OCCURRENCE_LABELS[index] ?? String(index + 1)} (${utcOffsetLabel(occurrence)})`}
                    </SelectItem>
                  ))}
                </SelectContent>
              </Select>
            </div>
          )}
          <div aria-live="polite" className="col-span-2 flex flex-col gap-1 text-xs">
            <p className="text-muted-foreground">Time zone: {timeZone}</p>
            {occurrences.length > 1 && (
              <p className="text-muted-foreground">
                Clocks go back on this day, so {hour}:{minute} happens twice. Choose which one.
              </p>
            )}
            {isSkipped && (
              <p className="text-destructive">
                {hour}:{minute} does not exist on this day: clocks skip forward over it. Pick another time.
              </p>
            )}
          </div>
        </div>
        <div className="flex items-center justify-between gap-2 border-t border-border p-3">
          <Button
            type="button"
            variant="ghost"
            size="sm"
            onClick={() => {
              onChange('');
              setOpen(false);
            }}
          >
            Clear
          </Button>
          <Button type="button" variant="outline" size="sm" onClick={() => onChange(formatLocalDateTime(new Date()))}>
            Now
          </Button>
          <Button type="button" size="sm" onClick={() => setOpen(false)}>
            Done
          </Button>
        </div>
      </PopoverContent>
    </Popover>
  );
}
