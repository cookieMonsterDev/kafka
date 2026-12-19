// @vitest-environment happy-dom
import { createElement } from 'react';
import { QueryClient, QueryClientProvider } from '@tanstack/react-query';
import { cleanup, render, screen, within } from '@testing-library/react';
import userEvent from '@testing-library/user-event';
import { afterEach, describe, expect, it, vi } from 'vitest';
import type { AclEntryView } from '../../../shared/contracts/security';
import { AclTable } from './acl-table';

afterEach(() => {
  cleanup();
  vi.restoreAllMocks();
});

const ACLS: AclEntryView[] = [
  {
    resourceType: 'TOPIC',
    resourceName: 'orders',
    resourcePatternType: 'LITERAL',
    principal: 'User:alice',
    host: '*',
    operation: 'READ',
    permissionType: 'ALLOW',
  },
  {
    resourceType: 'TOPIC',
    resourceName: 'payments',
    resourcePatternType: 'PREFIXED',
    principal: 'User:bob',
    host: '*',
    operation: 'WRITE',
    permissionType: 'DENY',
  },
];

function renderTable(search: string, onClearSearch = vi.fn()) {
  vi.spyOn(globalThis, 'fetch').mockResolvedValue(
    new Response(JSON.stringify({ acls: ACLS }), { status: 200, headers: { 'Content-Type': 'application/json' } }),
  );
  const client = new QueryClient({ defaultOptions: { queries: { retry: false } } });
  render(createElement(QueryClientProvider, { client }, createElement(AclTable, { search, onClearSearch })));
  return { onClearSearch };
}

describe('AclTable', () => {
  it('shows ALLOW and DENY as distinct badges and announces the row count', async () => {
    renderTable('');

    const table = await screen.findByRole('table');
    const allow = within(table).getByText('ALLOW');
    const deny = within(table).getByText('DENY');
    expect(allow.dataset.slot).toBe('badge');
    expect(deny.dataset.slot).toBe('badge');
    expect(allow.className).not.toBe(deny.className);
    expect(screen.getByRole('status').textContent).toBe('2 ACLs');
  });

  it('filters rows by the toolbar search and counts what is left', async () => {
    renderTable('bob');

    const table = await screen.findByRole('table');
    expect(within(table).queryByText('User:alice')).toBeNull();
    expect(within(table).getByText('User:bob')).toBeTruthy();
    expect(screen.getByRole('status').textContent).toBe('1 of 2 ACLs');
  });

  it('offers to clear a filter that hides every row', async () => {
    const user = userEvent.setup();
    const { onClearSearch } = renderTable('nobody');

    await screen.findByText('No ACLs match “nobody”');
    expect(screen.queryByRole('table')).toBeNull();
    expect(screen.getByRole('status').textContent).toBe('0 of 2 ACLs');
    await user.click(screen.getByRole('button', { name: 'Clear filter' }));
    expect(onClearSearch).toHaveBeenCalledOnce();
  });
});
