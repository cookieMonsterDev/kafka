// @vitest-environment happy-dom
import { createElement, type ReactNode } from 'react';
import type * as TanStackRouter from '@tanstack/react-router';
import { cleanup, render, screen } from '@testing-library/react';
import { afterEach, describe, expect, it, vi } from 'vitest';
import type { StudioEvent } from '../../../shared/contracts/event';
import { BoardMetrics } from './metrics';

vi.mock('@tanstack/react-router', async (importOriginal) => {
  const actual = await importOriginal<typeof TanStackRouter>();
  return {
    ...actual,
    Link: ({ to, children }: { to: string; children: ReactNode }) => createElement('a', { href: to }, children),
  };
});

afterEach(() => cleanup());

const produced: StudioEvent = {
  id: 1,
  kind: 'produce',
  topic: 'orders',
  partition: 0,
  count: 1,
  bytes: 10,
  timestamp: Date.UTC(2026, 0, 1),
};

describe('BoardMetrics', () => {
  it('says Listening, not Live, while connected with no traffic, and offers to produce a message', () => {
    render(createElement(BoardMetrics, { events: [], topicCount: 1, groupCount: 0, live: true }));

    expect(screen.getByText('Listening')).toBeDefined();
    expect(screen.queryByText('Live')).toBeNull();
    expect(screen.getByRole('link', { name: 'Produce a message' }).getAttribute('href')).toBe('/producer');
  });

  it('says Live once traffic flows', () => {
    render(createElement(BoardMetrics, { events: [produced], topicCount: 1, groupCount: 0, live: true }));

    expect(screen.getByText('Live')).toBeDefined();
    expect(screen.queryByRole('link', { name: 'Produce a message' })).toBeNull();
  });
});
