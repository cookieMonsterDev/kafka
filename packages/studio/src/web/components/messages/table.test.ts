import { createElement } from 'react';
import { renderToStaticMarkup } from 'react-dom/server';
import { describe, expect, it, vi } from 'vitest';
import type { MessageRecord } from '../../../shared/contracts/message';
import type { MissedOffsetRange } from '../../lib/message-tail';
import { formatTimestampWithoutZone, formatTimestamp, localTimeZoneName } from '../../lib/utils';
import { MessagesTable } from './table';

vi.mock('@tanstack/react-virtual', () => ({
  useVirtualizer: () => ({
    getTotalSize: () => 36,
    getVirtualItems: () => [{ index: 0, start: 0 }],
    measureElement: () => undefined,
  }),
}));

const message: MessageRecord = {
  partition: 2,
  offset: '42',
  timestamp: '1700000000000',
  key: null,
  value: null,
  headers: {},
  size: 0,
};

interface RenderOptions {
  readonly mode?: 'history' | 'live';
  readonly missedRanges?: readonly MissedOffsetRange[];
}

function render(
  selectedKey: string | null,
  messages: readonly MessageRecord[] = [message],
  { mode = 'history', missedRanges = [] }: RenderOptions = {},
): string {
  return renderToStaticMarkup(
    createElement(MessagesTable, {
      mode,
      filtered: messages,
      decoder: 'utf8',
      selectedKey,
      onSelectKey: () => undefined,
      droppedCount: 0,
      missedRanges,
    }),
  );
}

describe('MessagesTable accessibility', () => {
  it('keeps column headers and virtual rows in one named table with logical row positions', () => {
    const html = render(null);
    expect(html.match(/<table\b/g)).toHaveLength(1);
    expect(html).toMatch(/<table[^>]*aria-label="Messages"[^>]*aria-rowcount="2"/);
    expect(html).toMatch(/<th[^>]*scope="col"[^>]*>Offset<\/th>/);
    expect(html).toMatch(/<tr[^>]*aria-rowindex="2"/);
    expect(html.indexOf('<thead')).toBeLessThan(html.indexOf('<tbody'));
    expect(html.indexOf('</table>')).toBeGreaterThan(html.indexOf('</tbody>'));
  });

  it('exposes selection through a named native toggle button', () => {
    expect(render('2:42')).toMatch(
      /<button[^>]*type="button"[^>]*aria-label="Show message at partition 2, offset 42"[^>]*aria-pressed="true"/,
    );
    expect(render(null)).toContain('aria-pressed="false"');
    expect(render(null)).not.toContain('aria-selected');
  });

  it('retains the empty state without inventing virtual records', () => {
    const html = render(null, []);
    expect(html).toContain('No messages found');
    expect(html).toContain('aria-rowcount="1"');
    expect(html).not.toContain('aria-pressed');
  });

  it('renders a custom emptyState slot when provided', () => {
    const html = renderToStaticMarkup(
      createElement(MessagesTable, {
        mode: 'history',
        filtered: [],
        decoder: 'utf8',
        selectedKey: null,
        onSelectKey: () => undefined,
        droppedCount: 0,
        missedRanges: [],
        emptyState: createElement('div', null, 'Custom recovery action'),
      }),
    );
    expect(html).toContain('Custom recovery action');
    expect(html).not.toContain('No messages found');
  });

  it('right-aligns Partition and Offset columns with tabular-nums', () => {
    const html = render(null);
    expect(html).toMatch(/<th[^>]*text-right[^>]*>Partition<\/th>/);
    expect(html).toMatch(/<th[^>]*text-right[^>]*>Offset<\/th>/);
    expect(html).toMatch(/<td[^>]*text-right[^>]*tabular-nums[^>]*>2<\/td>/);
  });
});

describe('MessagesTable timestamps', () => {
  it('names the time zone once in the header and keeps each cell on one line', () => {
    const html = render(null);
    const date = new Date(Number(message.timestamp));
    expect(html).toContain(`>Timestamp (${localTimeZoneName()})</th>`);
    expect(html).toMatch(/<th[^>]*whitespace-nowrap[^>]*>Timestamp /);
    expect(html).toMatch(/<td[^>]*whitespace-nowrap[^>]*><time /);
    expect(html).toContain(`>${formatTimestampWithoutZone(date)}</time>`);
    expect(html).toContain(`title="${formatTimestamp(date)}"`);
  });
});

describe('MessagesTable live notices', () => {
  it('names every offset range the live tail could not resume', () => {
    const html = render(null, [message], {
      mode: 'live',
      missedRanges: [
        { partition: 0, from: '9', to: '17' },
        { partition: 1, from: '4', to: '4' },
      ],
    });
    expect(html).toMatch(/<div aria-live="polite"><p[^>]*>Records may be missing on partition 0 \(offsets 9–17\)/);
    expect(html).toContain('Records may be missing on partition 1 (offset 4)');
  });
});
