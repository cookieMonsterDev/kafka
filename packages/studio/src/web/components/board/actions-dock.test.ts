// @vitest-environment happy-dom
import { createElement, type ReactNode } from 'react';
import { cleanup, render, screen } from '@testing-library/react';
import { afterEach, describe, expect, it, vi } from 'vitest';
import { ActionsDock } from './actions-dock';
import type { BoardNode } from './layout';

vi.mock('@tanstack/react-router', () => ({
  Link: ({
    to,
    params,
    search,
    children,
    ...rest
  }: {
    to: string;
    params?: Record<string, string>;
    search?: Record<string, string>;
    children: ReactNode;
    [key: string]: unknown;
  }) => {
    const path =
      params === undefined
        ? to
        : Object.entries(params).reduce((acc, [key, value]) => acc.replace(`$${key}`, value), to);
    const query = search === undefined ? '' : `?${new URLSearchParams(search).toString()}`;
    return createElement('a', { href: `${path}${query}`, ...rest }, children);
  },
}));

afterEach(() => cleanup());

const topicNode: BoardNode = {
  id: 'topic:orders',
  kind: 'topic',
  label: 'orders',
  x: 100,
  y: 100,
  subtitle: '6 partitions',
};

const anchorRect = {
  top: 100,
  left: 100,
  width: 180,
  height: 52,
  right: 280,
  bottom: 152,
  x: 100,
  y: 100,
  toJSON: () => ({}),
} as DOMRect;

describe('ActionsDock', () => {
  it('links "Tail this topic" directly to /messages in live mode', () => {
    render(createElement(ActionsDock, { node: topicNode, anchorRect, onClose: () => undefined }));

    const tailLink = screen.getByRole('link', { name: 'Tail this topic' });
    expect(tailLink.getAttribute('href')).toBe('/messages?topic=orders&mode=live');
  });
});
