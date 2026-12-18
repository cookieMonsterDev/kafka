// @vitest-environment happy-dom
import { createElement, type ReactNode } from 'react';
import { cleanup, fireEvent, render, screen } from '@testing-library/react';
import { afterEach, describe, expect, it, vi } from 'vitest';
import { MessagesEmptyState, type MessagesEmptyStateProps } from './empty-state';

vi.mock('@tanstack/react-router', () => ({
  Link: ({
    to,
    search,
    children,
    ...rest
  }: {
    to: string;
    search?: Record<string, string>;
    children: ReactNode;
    [key: string]: unknown;
  }) => {
    const query = search === undefined ? '' : `?${new URLSearchParams(search).toString()}`;
    return createElement('a', { href: `${to}${query}`, ...rest }, children);
  },
}));

afterEach(() => cleanup());

function renderEmptyState(overrides: Partial<MessagesEmptyStateProps> = {}) {
  const props: MessagesEmptyStateProps = {
    topic: 'orders',
    mode: 'history',
    from: 'latest',
    partition: null,
    search: '',
    totalMessages: 0,
    onClearFilter: vi.fn(),
    onLoadFromEarliest: vi.fn(),
    onSwitchToLive: vi.fn(),
    ...overrides,
  };
  return { ...render(createElement(MessagesEmptyState, props)), props };
}

describe('MessagesEmptyState', () => {
  it('offers Clear filter when search hides loaded messages', () => {
    const { props } = renderEmptyState({ search: 'needle', totalMessages: 12 });

    expect(screen.getByText('No messages match “needle”')).toBeTruthy();
    expect(screen.getByText('None of the 12 loaded messages matched this filter.')).toBeTruthy();
    fireEvent.click(screen.getByRole('button', { name: 'Clear filter' }));
    expect(props.onClearFilter).toHaveBeenCalledOnce();
    expect(screen.queryByRole('button', { name: 'Load from earliest' })).toBeNull();
    expect(screen.queryByRole('button', { name: 'Switch to Live' })).toBeNull();
  });

  it('offers Load from earliest, Switch to Live, and Produce a message when history latest is empty', () => {
    const { props } = renderEmptyState({ mode: 'history', from: 'latest', totalMessages: 0 });

    expect(screen.getByText('No messages found')).toBeTruthy();
    expect(screen.getByText('This topic has no messages yet.')).toBeTruthy();

    fireEvent.click(screen.getByRole('button', { name: 'Load from earliest' }));
    expect(props.onLoadFromEarliest).toHaveBeenCalledOnce();

    fireEvent.click(screen.getByRole('button', { name: 'Switch to Live' }));
    expect(props.onSwitchToLive).toHaveBeenCalledOnce();

    const produceLink = screen.getByRole('link', { name: 'Produce a message' });
    expect(produceLink.getAttribute('href')).toBe('/producer?topic=orders');
  });

  it('omits Load from earliest when already reading from earliest and names the selected partition', () => {
    renderEmptyState({ mode: 'history', from: 'earliest', partition: 2, totalMessages: 0 });

    expect(screen.getByText('Partition 2 has no messages yet.')).toBeTruthy();
    expect(screen.queryByRole('button', { name: 'Load from earliest' })).toBeNull();
    expect(screen.getByRole('button', { name: 'Switch to Live' })).toBeTruthy();
    expect(screen.getByRole('link', { name: 'Produce a message' })).toBeTruthy();
  });

  it('offers Produce a message (and Clear filter when set) while waiting in Live mode', () => {
    const { props } = renderEmptyState({ mode: 'live', search: 'abc', totalMessages: 0 });

    expect(screen.getByText('Waiting for messages…')).toBeTruthy();
    expect(screen.queryByRole('button', { name: 'Load from earliest' })).toBeNull();
    expect(screen.queryByRole('button', { name: 'Switch to Live' })).toBeNull();
    expect(screen.getByRole('link', { name: 'Produce a message' }).getAttribute('href')).toBe('/producer?topic=orders');

    fireEvent.click(screen.getByRole('button', { name: 'Clear filter' }));
    expect(props.onClearFilter).toHaveBeenCalledOnce();
  });
});
