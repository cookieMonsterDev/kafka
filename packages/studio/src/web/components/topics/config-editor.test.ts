// @vitest-environment happy-dom
import { act, createElement } from 'react';
import { cleanup, render, screen } from '@testing-library/react';
import userEvent from '@testing-library/user-event';
import { afterEach, describe, expect, it, vi } from 'vitest';
import type { TopicConfigEntry } from '../../../shared/contracts/topic';
import { ConfigEditor, type ConfigEditorProps } from './config-editor';

afterEach(() => cleanup());

const configs: readonly TopicConfigEntry[] = [
  { name: 'segment.bytes', value: '1073741824', isDefault: true, readOnly: false, isSensitive: false },
  { name: 'segment.ms', value: '604800000', isDefault: true, readOnly: false, isSensitive: false },
];

function renderEditor() {
  const user = userEvent.setup();
  const onSave = vi.fn<ConfigEditorProps['onSave']>();
  render(createElement(ConfigEditor, { configs, onSave }));
  return {
    onSave,
    segmentBytes: screen.getByRole<HTMLInputElement>('textbox', { name: 'value for segment.bytes' }),
    segmentMs: screen.getByRole<HTMLInputElement>('textbox', { name: 'value for segment.ms' }),
    replaceValue: async (input: HTMLInputElement, value: string): Promise<void> => {
      await user.clear(input);
      await user.type(input, value);
    },
    clickSave: () => user.click(screen.getByRole('button', { name: 'Save changes' })),
    /** Stands in for the broker accepting the first save. */
    confirmSave: () => act(() => onSave.mock.calls[0]?.[1].onSuccess()),
  };
}

describe('ConfigEditor save', () => {
  it('keeps the pending edits until the save succeeds', async () => {
    const { onSave, segmentBytes, segmentMs, replaceValue, clickSave } = renderEditor();
    await replaceValue(segmentMs, '3600000');
    await replaceValue(segmentBytes, '1000');

    await clickSave();

    expect(onSave).toHaveBeenCalledWith(
      { set: { 'segment.ms': '3600000', 'segment.bytes': '1000' } },
      expect.objectContaining({ onSuccess: expect.any(Function) }),
    );
    expect(segmentMs.value).toBe('3600000');
    expect(segmentBytes.value).toBe('1000');
    expect(screen.getByText('2 pending changes')).toBeTruthy();
  });

  it('clears the submitted pending edits once the save succeeds', async () => {
    const { segmentMs, replaceValue, clickSave, confirmSave } = renderEditor();
    await replaceValue(segmentMs, '3600000');
    await clickSave();

    confirmSave();

    expect(segmentMs.value).toBe('604800000');
    expect(screen.queryByText(/pending change/)).toBeNull();
  });

  it('keeps a pending edit made while the save was in flight', async () => {
    const { segmentBytes, segmentMs, replaceValue, clickSave, confirmSave } = renderEditor();
    await replaceValue(segmentMs, '3600000');
    await clickSave();
    await replaceValue(segmentBytes, '2097152');

    confirmSave();

    expect(segmentMs.value).toBe('604800000');
    expect(segmentBytes.value).toBe('2097152');
    expect(screen.getByText('1 pending change')).toBeTruthy();
  });
});
