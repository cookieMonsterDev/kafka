// @vitest-environment happy-dom
import { createElement } from 'react';
import { cleanup, render, screen } from '@testing-library/react';
import { afterEach, describe, expect, it } from 'vitest';
import { MessageFilters } from './filters';

afterEach(() => cleanup());

describe('MessageFilters', () => {
  it('labels the History default read option as Recent (latest N) rather than ambiguous Latest', () => {
    render(
      createElement(MessageFilters, {
        value: { partition: null, from: 'latest', search: '', decoder: 'utf8' },
        onChange: () => undefined,
        partitions: [0, 1],
        showFrom: true,
        historyLimit: 200,
      }),
    );

    const readFrom = screen.getByRole('combobox', { name: 'Read from' });
    expect(readFrom.textContent).toContain('Recent (latest 200)');
  });

  it('hides the Read from control when showFrom is false', () => {
    render(
      createElement(MessageFilters, {
        value: { partition: null, from: 'latest', search: '', decoder: 'utf8' },
        onChange: () => undefined,
        partitions: [0, 1],
        showFrom: false,
      }),
    );

    expect(screen.queryByRole('combobox', { name: 'Read from' })).toBeNull();
  });
});
