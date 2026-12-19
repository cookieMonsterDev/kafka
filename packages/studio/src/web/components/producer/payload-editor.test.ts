// @vitest-environment happy-dom
import { createElement } from 'react';
import { cleanup, render, screen } from '@testing-library/react';
import userEvent from '@testing-library/user-event';
import { afterEach, describe, expect, it, vi } from 'vitest';
import { createEmptyPayloadValue } from '../../lib/payload-editor-schema';
import { PayloadEditor } from './payload-editor';

afterEach(() => cleanup());

describe('PayloadEditor value field', () => {
  it('shows an example payload and submits on ⌘↵ or Ctrl+↵, but not on a plain Enter', async () => {
    const user = userEvent.setup();
    const onSubmit = vi.fn();
    render(createElement(PayloadEditor, { value: createEmptyPayloadValue(), onChange: vi.fn(), onSubmit }));

    const value = screen.getByRole('textbox', { name: 'Value' });
    expect(value.getAttribute('placeholder')).toContain('"orderId"');
    value.focus();
    await user.keyboard('{Enter}');
    expect(onSubmit).not.toHaveBeenCalled();
    await user.keyboard('{Meta>}{Enter}{/Meta}');
    await user.keyboard('{Control>}{Enter}{/Control}');
    expect(onSubmit).toHaveBeenCalledTimes(2);
  });
});
