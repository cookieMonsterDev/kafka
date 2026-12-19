// @vitest-environment happy-dom
import { act, createElement } from 'react';
import { cleanup, render, screen } from '@testing-library/react';
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';
import { Toaster, toast, toastError } from './toast';

beforeEach(() => {
  vi.useFakeTimers();
});

afterEach(() => {
  cleanup();
  vi.useRealTimers();
});

describe('Toaster', () => {
  it('keeps an error toast until it is dismissed', () => {
    render(createElement(Toaster));

    act(() => toastError('Request failed', new Error('POST /api/profiles/active failed with 502')));
    act(() => {
      vi.advanceTimersByTime(60_000);
    });

    expect(screen.getByText('Request failed')).toBeDefined();
    expect(screen.getByText('POST /api/profiles/active failed with 502')).toBeDefined();
  });

  it('still auto-dismisses a non-error toast', () => {
    render(createElement(Toaster));

    act(() => toast({ title: 'Copied', variant: 'default' }));
    expect(screen.getByText('Copied')).toBeDefined();

    act(() => {
      vi.advanceTimersByTime(10_000);
    });

    expect(screen.queryByText('Copied')).toBeNull();
  });

  it('shows an error again after the earlier copy was dismissed', () => {
    render(createElement(Toaster));

    act(() => toastError('Request failed', new Error('boom')));
    act(() => screen.getByRole('button', { name: 'Dismiss' }).click());
    expect(screen.queryByText('Request failed')).toBeNull();

    act(() => toastError('Request failed', new Error('boom')));
    expect(screen.getAllByText('Request failed')).toHaveLength(1);
  });

  it('shows a repeated error once', () => {
    render(createElement(Toaster));

    act(() => toastError('Request failed', new Error('POST /api/profiles/active failed with 502')));
    act(() => toastError('Request failed', new Error('POST /api/profiles/active failed with 502')));

    expect(screen.getAllByText('Request failed')).toHaveLength(1);
  });
});
