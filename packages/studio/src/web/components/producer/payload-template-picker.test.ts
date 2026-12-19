// @vitest-environment happy-dom
import { createElement } from 'react';
import { cleanup, render, screen } from '@testing-library/react';
import userEvent from '@testing-library/user-event';
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';
import { listSavedPayloadTemplates, savePayloadTemplate } from '../../lib/payload-templates';
import { TooltipProvider } from '../ui/tooltip';
import { PayloadTemplatePicker } from './payload-template-picker';

beforeEach(() => localStorage.clear());
afterEach(() => cleanup());

function renderPicker() {
  render(
    createElement(
      TooltipProvider,
      null,
      createElement(PayloadTemplatePicker, { currentKey: '', currentValue: '{}', onApply: vi.fn() }),
    ),
  );
}

async function chooseSavedTemplate(user: ReturnType<typeof userEvent.setup>, label: string) {
  await user.click(screen.getByRole('combobox', { name: 'Payload template' }));
  await user.click(await screen.findByRole('option', { name: label }));
}

describe('PayloadTemplatePicker', () => {
  it('asks before deleting a saved template and keeps it on Cancel', async () => {
    savePayloadTemplate({ label: 'Order created', key: 'k', value: '{}' });
    const user = userEvent.setup();
    renderPicker();
    await chooseSavedTemplate(user, 'Order created');

    await user.click(screen.getByRole('button', { name: 'Delete this saved template' }));
    expect(screen.getByRole('alertdialog', { name: 'Delete template?' }).textContent).toContain('Order created');
    await user.click(screen.getByRole('button', { name: 'Cancel' }));
    expect(listSavedPayloadTemplates()).toHaveLength(1);

    await user.click(screen.getByRole('button', { name: 'Delete this saved template' }));
    await user.click(screen.getByRole('button', { name: 'Delete' }));
    expect(listSavedPayloadTemplates()).toHaveLength(0);
    expect(screen.queryByRole('button', { name: 'Delete this saved template' })).toBeNull();
  });

  it('names every icon-only action in a tooltip', async () => {
    const user = userEvent.setup();
    renderPicker();

    await user.hover(screen.getByRole('button', { name: 'Save the current payload as a template' }));
    expect(await screen.findByRole('tooltip')).toHaveProperty('textContent', 'Save the current payload as a template');
  });
});
