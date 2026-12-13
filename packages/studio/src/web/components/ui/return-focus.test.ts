// @vitest-environment happy-dom
import { createElement, Fragment, useState } from 'react';
import { cleanup, render, screen, waitFor } from '@testing-library/react';
import userEvent from '@testing-library/user-event';
import { afterEach, describe, expect, it } from 'vitest';
import { Dialog, DialogContent, DialogTitle } from './dialog';
import { Sheet, SheetContent, SheetTitle } from './sheet';
import { TemplateNameDialog } from '../producer/template-name-dialog';

afterEach(() => cleanup());

/** A dialog opened from a plain button, not a Radix `Trigger`, like the command palette and Reset offsets. */
function PlainButtonDialog() {
  const [open, setOpen] = useState(false);
  return createElement(
    Fragment,
    null,
    createElement('button', { type: 'button', onClick: () => setOpen(true) }, 'Open dialog'),
    createElement(
      Dialog,
      { open, onOpenChange: setOpen },
      createElement(DialogContent, { 'aria-describedby': undefined }, createElement(DialogTitle, null, 'Dialog')),
    ),
  );
}

function PlainButtonSheet() {
  const [open, setOpen] = useState(false);
  return createElement(
    Fragment,
    null,
    createElement('button', { type: 'button', onClick: () => setOpen(true) }, 'Open menu'),
    createElement(
      Sheet,
      { open, onOpenChange: setOpen },
      createElement(SheetContent, { 'aria-describedby': undefined }, createElement(SheetTitle, null, 'Menu')),
    ),
  );
}

/** Mounted on request and focused through `autoFocus`, as the producer's payload template picker does. */
function TemplateNameOpener() {
  const [open, setOpen] = useState(false);
  return createElement(
    Fragment,
    null,
    createElement('button', { type: 'button', onClick: () => setOpen(true) }, 'Save as template'),
    open &&
      createElement(TemplateNameDialog, {
        onOpenChange: setOpen,
        title: 'Save as template',
        description: 'Stores the payload.',
        confirmLabel: 'Save',
        onSubmit: () => {},
      }),
  );
}

describe('dialog focus return', () => {
  it('returns focus to the plain button that opened a dialog', async () => {
    const user = userEvent.setup();
    render(createElement(PlainButtonDialog));
    const opener = screen.getByRole('button', { name: 'Open dialog' });

    opener.focus();
    await user.keyboard('{Enter}');
    await waitFor(() => expect(screen.getByRole('dialog').contains(document.activeElement)).toBe(true));
    await user.keyboard('{Escape}');

    await waitFor(() => expect(document.activeElement).toBe(opener));
  });

  it('returns focus to the plain button that opened a sheet', async () => {
    const user = userEvent.setup();
    render(createElement(PlainButtonSheet));
    const opener = screen.getByRole('button', { name: 'Open menu' });

    opener.focus();
    await user.keyboard('{Enter}');
    await waitFor(() => expect(screen.getByRole('dialog').contains(document.activeElement)).toBe(true));
    await user.keyboard('{Escape}');

    await waitFor(() => expect(document.activeElement).toBe(opener));
  });

  it('records the opener before an autoFocus field takes focus', async () => {
    const user = userEvent.setup();
    render(createElement(TemplateNameOpener));
    const opener = screen.getByRole('button', { name: 'Save as template' });

    opener.focus();
    await user.keyboard('{Enter}');
    await waitFor(() => expect(document.activeElement).toBe(screen.getByRole('textbox', { name: 'Name' })));
    await user.click(screen.getByRole('button', { name: 'Cancel' }));

    await waitFor(() => expect(document.activeElement).toBe(opener));
  });
});
