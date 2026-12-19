// @vitest-environment happy-dom
import { createElement } from 'react';
import { QueryClient, QueryClientProvider } from '@tanstack/react-query';
import { act, cleanup, render, screen, waitFor, within } from '@testing-library/react';
import userEvent from '@testing-library/user-event';
import { afterEach, expect, it } from 'vitest';
import { LagDiagnostics } from './lag-diagnostics';
import { profilesQueryKey } from '../../lib/profiles-api';

afterEach(() => cleanup());
it('starts a new lag history when switching between unnamed and named default profiles', async () => {
  const client = new QueryClient({ defaultOptions: { queries: { staleTime: Infinity, retry: false } } });
  const groupId = 'reader';
  const profiles = { default: {} };
  client.setQueryData(profilesQueryKey, { active: null, profiles });
  const partition = { topic: 'orders', partition: 0, committedOffset: '1', logEndOffset: '5', lag: '4' };
  client.setQueryData(['lag-diagnostics', null, groupId], { partitionLag: [partition] }, { updatedAt: 1000 });
  client.setQueryData(
    ['lag-diagnostics', 'default', groupId],
    { partitionLag: [{ ...partition, lag: '400' }] },
    { updatedAt: 2000 },
  );
  render(createElement(QueryClientProvider, { client }, createElement(LagDiagnostics, { groupId })));
  const history = () =>
    within(screen.getByRole('region', { name: 'Lag sample history', hidden: true })).getAllByRole('row', {
      hidden: true,
    });
  await waitFor(() => expect(history()).toHaveLength(2));
  act(() => {
    client.setQueryData(profilesQueryKey, { active: 'default', profiles });
  });
  await waitFor(() => {
    expect(history()).toHaveLength(2);
    expect(history()[1]?.textContent).toContain('400');
  });
  client.clear();
});

it('keeps periodic sample counts out of the live region and lets the user pause and resume sampling', async () => {
  const user = userEvent.setup();
  const client = new QueryClient({ defaultOptions: { queries: { staleTime: Infinity, retry: false } } });
  const groupId = 'reader';
  client.setQueryData(profilesQueryKey, { active: null, profiles: {} });
  client.setQueryData(
    ['lag-diagnostics', null, groupId],
    { partitionLag: [{ topic: 'orders', partition: 0, committedOffset: '1', logEndOffset: '5', lag: '4' }] },
    { updatedAt: 1000 },
  );

  render(createElement(QueryClientProvider, { client }, createElement(LagDiagnostics, { groupId })));

  const status = screen.getByRole('status');
  expect(status.textContent).toBe('');
  expect(screen.getByText('Collecting samples…').getAttribute('aria-live')).toBeNull();

  const toggle = screen.getByRole('button', { name: 'Pause sampling' });
  expect(toggle.getAttribute('aria-pressed')).toBe('false');

  await user.click(toggle);
  expect(screen.getByRole('button', { name: 'Resume sampling' }).getAttribute('aria-pressed')).toBe('true');
  expect(status.textContent).toBe('Lag sampling paused');
  expect(screen.getByText('Sampling paused · Collecting samples…')).toBeTruthy();

  await user.click(screen.getByRole('button', { name: 'Resume sampling' }));
  expect(screen.getByRole('button', { name: 'Pause sampling' }).getAttribute('aria-pressed')).toBe('false');
  expect(status.textContent).toBe('Lag sampling resumed');
  client.clear();
});

it('shows structural skeleton rows while collecting initial samples and replaces them once two samples arrive', async () => {
  const client = new QueryClient({ defaultOptions: { queries: { staleTime: Infinity, retry: false } } });
  const groupId = 'reader';
  client.setQueryData(profilesQueryKey, { active: null, profiles: {} });
  client.setQueryData(
    ['lag-diagnostics', null, groupId],
    { partitionLag: [{ topic: 'orders', partition: 0, committedOffset: '10', logEndOffset: '20', lag: '10' }] },
    { updatedAt: 1000 },
  );

  const { container } = render(
    createElement(QueryClientProvider, { client }, createElement(LagDiagnostics, { groupId })),
  );

  await waitFor(() => {
    expect(container.querySelectorAll('[data-slot="lag-diagnostics-skeleton"]')).toHaveLength(3);
  });

  act(() => {
    client.setQueryData(
      ['lag-diagnostics', null, groupId],
      { partitionLag: [{ topic: 'orders', partition: 0, committedOffset: '15', logEndOffset: '25', lag: '10' }] },
      { updatedAt: 6000 },
    );
  });

  await waitFor(() => {
    expect(container.querySelectorAll('[data-slot="lag-diagnostics-skeleton"]')).toHaveLength(0);
    expect(screen.getByText('orders / 0')).toBeTruthy();
  });
  client.clear();
});
