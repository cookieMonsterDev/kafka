import { createElement } from 'react';
import { renderToStaticMarkup } from 'react-dom/server';
import { describe, expect, it } from 'vitest';
import { Button } from './button';
import { DateTimePicker } from './date-time-picker';
import { Input } from './input';
import { Select, SelectInput, SelectTrigger, SelectValue } from './select';
import { Textarea } from './textarea';

describe('shadcn form controls', () => {
  it('renders the selected label rather than the internal dropdown value', () => {
    const html = renderToStaticMarkup(
      createElement(SelectInput, {
        value: 'json',
        onValueChange: () => {},
        'aria-label': 'Correlation value type',
        items: [
          { value: 'text', label: 'Text' },
          { value: 'json', label: 'JSON literal' },
        ],
      }),
    );
    expect(html).toContain('JSON literal');
    expect(html).toContain('role="combobox"');
    expect(html).toContain('aria-label="Correlation value type"');
    expect(html).not.toMatch(/<select(?![^>]*aria-hidden="true")/);
  });

  it('keeps an empty-string option distinct from a missing selection', () => {
    const html = renderToStaticMarkup(
      createElement(SelectInput, {
        value: '',
        onValueChange: () => {},
        items: [
          { value: '', label: 'default' },
          { value: 'staging', label: 'Staging' },
        ],
      }),
    );
    expect(html).toContain('>default<');
  });

  it('renders a named calendar trigger with the local date and no native date-time input', () => {
    const html = renderToStaticMarkup(
      createElement(DateTimePicker, {
        value: '2026-11-07T23:45',
        label: 'From time (local)',
        onChange: () => {},
      }),
    );
    expect(html).toContain('aria-label="From time (local)"');
    expect(html).toContain('23:45');
    expect(html).toContain('h-9');
    expect(html).not.toContain('h-10');
    expect(html).not.toContain('datetime-local');
  });

  it('sizes Input and Textarea at 16px on mobile and 14px from md up to avoid iOS Safari auto-zoom', () => {
    const inputHtml = renderToStaticMarkup(createElement(Input, { 'aria-label': 'Filter' }));
    expect(inputHtml).toContain('text-base');
    expect(inputHtml).toContain('md:text-sm');

    const textareaHtml = renderToStaticMarkup(createElement(Textarea, { 'aria-label': 'Payload' }));
    expect(textareaHtml).toContain('text-base');
    expect(textareaHtml).toContain('md:text-sm');
  });

  it('standardizes default (h-9) and sm (h-8) heights across Button, Input, and SelectTrigger', () => {
    const defaultButton = renderToStaticMarkup(createElement(Button, null, 'Save'));
    const smButton = renderToStaticMarkup(createElement(Button, { size: 'sm' }, 'Filter'));
    expect(defaultButton).toContain('h-9');
    expect(defaultButton).toContain('pointer-coarse:min-h-11');
    expect(smButton).toContain('h-8');

    const defaultInput = renderToStaticMarkup(createElement(Input, { 'aria-label': 'Name' }));
    const smInput = renderToStaticMarkup(createElement(Input, { size: 'sm', 'aria-label': 'Filter' }));
    expect(defaultInput).toContain('h-9');
    expect(defaultInput).toContain('pointer-coarse:min-h-11');
    expect(smInput).toContain('h-8');

    const defaultSelect = renderToStaticMarkup(
      createElement(Select, null, createElement(SelectTrigger, null, createElement(SelectValue))),
    );
    const smSelect = renderToStaticMarkup(
      createElement(Select, null, createElement(SelectTrigger, { size: 'sm' }, createElement(SelectValue))),
    );
    expect(defaultSelect).toContain('h-9');
    expect(defaultSelect).toContain('pointer-coarse:min-h-11');
    expect(defaultSelect).not.toContain('data-[size=default]:h-');
    expect(smSelect).toContain('h-8');
  });

  it('allows explicit height className overrides on SelectTrigger without specificity conflicts', () => {
    const overridden = renderToStaticMarkup(
      createElement(Select, null, createElement(SelectTrigger, { className: 'h-10' }, createElement(SelectValue))),
    );
    expect(overridden).toContain('h-10');
    expect(overridden).not.toMatch(/\bh-9\b/);
  });
});
