// @vitest-environment happy-dom
import { createElement, type ReactNode } from 'react';
import type * as TanStackRouter from '@tanstack/react-router';
import { cleanup, render, screen, within } from '@testing-library/react';
import { afterEach, describe, expect, it, vi } from 'vitest';
import { GroupsTable } from './groups-table';

vi.mock('@tanstack/react-router', async (importOriginal) => {
  const actual = await importOriginal<typeof TanStackRouter>();
  return {
    ...actual,
    Link: ({ children, params }: { children: ReactNode; params: { groupId: string } }) =>
      createElement('a', { href: `/groups/${params.groupId}` }, children),
  };
});

afterEach(() => cleanup());

describe('GroupsTable', () => {
  it('shows state, assigner, members and total lag for consumer groups, with — for what is unknown', () => {
    render(
      createElement(GroupsTable, {
        kind: 'summary',
        label: 'Consumer groups',
        to: '/groups/$groupId',
        groups: [
          {
            groupId: 'billing',
            protocolType: 'consumer',
            state: 'Stable',
            assigner: 'range',
            memberCount: 2,
            totalLag: '12345',
          },
          {
            groupId: 'audit',
            protocolType: 'consumer',
            state: null,
            assigner: null,
            memberCount: null,
            totalLag: null,
          },
        ],
      }),
    );

    const table = screen.getByRole('table', { name: 'Consumer groups' });
    expect(
      within(table)
        .getAllByRole('columnheader')
        .map((header) => header.textContent),
    ).toEqual(['Group', 'State', 'Assigner', 'Members', 'Total lag']);
    const [, billing, audit] = within(table).getAllByRole('row');
    expect(
      within(billing!)
        .getAllByRole('cell')
        .map((cell) => cell.textContent),
    ).toEqual(['billing', 'Stable', 'range', '2', (12345).toLocaleString()]);
    expect(
      within(audit!)
        .getAllByRole('cell')
        .map((cell) => cell.textContent),
    ).toEqual(['audit', '—', '—', '—', '—']);
    expect(within(billing!).getByRole('link', { name: 'billing' }).getAttribute('href')).toBe('/groups/billing');
  });

  it('lists share and streams groups by id only, under a header', () => {
    render(
      createElement(GroupsTable, {
        kind: 'plain',
        label: 'Share groups',
        to: '/share-groups/$groupId',
        groups: [{ groupId: 'shares', protocolType: 'share' }],
      }),
    );

    const table = screen.getByRole('table', { name: 'Share groups' });
    expect(
      within(table)
        .getAllByRole('columnheader')
        .map((header) => header.textContent),
    ).toEqual(['Group']);
  });
});
