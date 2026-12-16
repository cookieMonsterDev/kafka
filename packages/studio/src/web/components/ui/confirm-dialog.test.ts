// @vitest-environment happy-dom
import { createElement } from 'react';
import { cleanup, render, screen } from '@testing-library/react';
import userEvent from '@testing-library/user-event';
import { afterEach, describe, expect, it } from 'vitest';
import { ConfirmDialog } from './confirm-dialog';

// Kafka rejects topic names longer than this.
const maxTopicNameLength = 249;

afterEach(() => cleanup());

describe('ConfirmDialog', () => {
  it('keeps the dialog within the viewport and wraps long resource names', async () => {
    const user = userEvent.setup();
    const topicName = 'a'.repeat(maxTopicNameLength);
    render(
      createElement(ConfirmDialog, {
        trigger: createElement('button', { type: 'button' }, 'Delete topic'),
        title: `Delete "${topicName}"?`,
        description: 'This cannot be undone.',
        confirmValue: topicName,
        onConfirm: () => {},
      }),
    );

    await user.click(screen.getByRole('button', { name: 'Delete topic' }));

    // happy-dom has no layout engine, so this checks the classes that bound the dialog's size,
    // scroll it internally, and let a name with no spaces break anywhere.
    const dialog = screen.getByRole('alertdialog');
    expect(dialog.className).toContain('w-[calc(100%-2rem)]');
    expect(dialog.className).toContain('max-h-[calc(100dvh-2rem)]');
    expect(dialog.className).toContain('overflow-y-auto');
    expect(dialog.className).toContain('wrap-anywhere');
  });
});
