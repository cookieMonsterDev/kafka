import { createElement, type ReactNode } from 'react';
import { renderToStaticMarkup } from 'react-dom/server';
import { describe, expect, it, vi } from 'vitest';
import type { TopicListEntry } from '../../../shared/contracts/topic';
import { TopicsTable } from './topics-table';

vi.mock('@tanstack/react-virtual', () => ({
  useVirtualizer: ({ count }: { count: number }) => ({
    getTotalSize: () => count * 40,
    getVirtualItems: () => Array.from({ length: count }, (_, index) => ({ index, start: index * 40 })),
    measureElement: () => undefined,
  }),
}));

vi.mock('@tanstack/react-router', () => ({
  Link: ({ params, children, className }: { params: { name: string }; children: ReactNode; className: string }) =>
    createElement('a', { href: `/topics/${params.name}`, className }, children),
}));

const topics: readonly TopicListEntry[] = [
  { name: 'orders', partitionCount: 3, replicationFactor: 1 },
  { name: 'payments', partitionCount: 6, replicationFactor: null },
];

function render(entries: readonly TopicListEntry[] = topics): string {
  return renderToStaticMarkup(createElement(TopicsTable, { topics: entries, emptyState: 'No topics yet' }));
}

describe('TopicsTable accessibility', () => {
  it('keeps column headers and virtual rows in one named table with logical row positions', () => {
    const html = render();
    expect(html.match(/<table\b/g)).toHaveLength(1);
    expect(html).toMatch(/<table[^>]*aria-label="Topics"[^>]*aria-rowcount="3"/);
    expect(html).toMatch(/<th[^>]*scope="col"[^>]*>Replication factor<\/th>/);
    expect(html).toMatch(/<tr[^>]*aria-rowindex="1"[^>]*>(?:<th\b)/);
    expect(html).toMatch(/<tr[^>]*aria-rowindex="2"/);
    expect(html).toMatch(/<tr[^>]*aria-rowindex="3"/);
    expect(html.indexOf('<thead')).toBeLessThan(html.indexOf('<tbody'));
    expect(html).toMatch(/<div[^>]*tabindex="0"[^>]*role="region"[^>]*aria-label="Topics table/);
  });

  it('leaves the topic link as the only keyboard target in each row', () => {
    const html = render();
    expect(html.match(/tabindex=/g)).toHaveLength(1);
    expect(html.match(/<a\b/g)).toHaveLength(2);
    expect(html).toContain('href="/topics/orders"');
    expect(html).toMatch(/<a[^>]*class="[^"]*after:absolute after:inset-0/);
  });

  it('shows the empty state under the headers without inventing rows', () => {
    const html = render([]);
    expect(html).toContain('No topics yet');
    expect(html).toContain('aria-rowcount="1"');
    expect(html).not.toContain('aria-rowindex="2"');
  });

  it('right-aligns numeric columns with tabular-nums', () => {
    const html = render();
    expect(html).toMatch(/<th[^>]*text-right[^>]*>Partitions<\/th>/);
    expect(html).toMatch(/<th[^>]*text-right[^>]*>Replication factor<\/th>/);
    expect(html).toMatch(/<td[^>]*text-right[^>]*tabular-nums[^>]*>3<\/td>/);
  });
});
