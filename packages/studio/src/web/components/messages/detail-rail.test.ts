// @vitest-environment happy-dom
import { createElement } from 'react';
import { QueryClient, QueryClientProvider } from '@tanstack/react-query';
import { cleanup, render, screen } from '@testing-library/react';
import userEvent from '@testing-library/user-event';
import { afterEach, describe, expect, it, vi } from 'vitest';
import type { MessageRecord } from '../../../shared/contracts/message';
import { MessageDetailRail } from './detail-rail';

const message: MessageRecord = {
  partition: 0,
  offset: '7',
  timestamp: '1765540800000',
  key: btoa('order-1'),
  value: btoa('{"total":3}'),
  headers: {},
  size: 18,
};

afterEach(() => {
  cleanup();
  vi.restoreAllMocks();
});

describe('MessageDetailRail', () => {
  it('keeps a failed copy marked next to the copy button', async () => {
    const user = userEvent.setup();
    vi.spyOn(navigator.clipboard, 'writeText').mockRejectedValue(new Error('Clipboard access denied'));
    renderRail(message);

    await user.click(screen.getByRole('button', { name: 'Copy key' }));

    expect((await screen.findByText('Could not copy')).getAttribute('role')).toBe('status');
  });

  it('closes from a named button', async () => {
    const user = userEvent.setup();
    const onClose = vi.fn();
    renderRail(message, onClose);

    await user.click(screen.getByRole('button', { name: 'Close message detail' }));

    expect(onClose).toHaveBeenCalledOnce();
  });

  it('indents a minified JSON value by default and shows the original under Raw', async () => {
    const user = userEvent.setup();
    const minified = '{"customerId":"c-1","items":[{"sku":"A"}]}';
    renderRail({ ...message, value: btoa(minified) });

    const value = screen.getByRole('region', { name: 'Message value' });
    expect(value.textContent).toBe(JSON.stringify(JSON.parse(minified), null, 2));
    expect(value.className).toContain('whitespace-pre');
    expect(value.className).not.toContain('break-all');

    await user.click(screen.getByRole('tab', { name: 'Raw' }));

    expect(screen.getByRole('region', { name: 'Message value' }).textContent).toBe(minified);
  });

  it('offers no layout switch for a payload that is not a JSON object or array', () => {
    renderRail({ ...message, value: btoa('plain text') });

    expect(screen.queryByRole('tablist', { name: 'Value layout' })).toBeNull();
    const value = screen.getByRole('region', { name: 'Message value' });
    expect(value.textContent).toBe('plain text');
    expect(value.className).toContain('whitespace-pre-wrap');
  });

  it('wraps the delete button label instead of clipping it in the narrow rail', () => {
    renderRail(message);

    const button = screen.getByRole('button', { name: 'Delete this record and everything before it' });
    expect(button.className).toContain('whitespace-normal');
    expect(button.className).not.toContain('whitespace-nowrap');
  });
});

function renderRail(record: MessageRecord, onClose: () => void = () => undefined): void {
  render(
    createElement(
      QueryClientProvider,
      { client: new QueryClient() },
      createElement(MessageDetailRail, { topic: 'orders', message: record, decoder: 'utf8', onClose }),
    ),
  );
}
