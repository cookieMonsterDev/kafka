// @vitest-environment happy-dom
import { createElement, useState } from 'react';
import { cleanup, render, screen } from '@testing-library/react';
import userEvent from '@testing-library/user-event';
import { afterEach, describe, expect, it } from 'vitest';
import { Tabs, TabsContent, TabsList, TabsTrigger } from './tabs';

afterEach(() => cleanup());

function SampleTabs({ size }: { readonly size?: 'default' | 'sm' }) {
  const [value, setValue] = useState('first');
  return createElement(
    Tabs,
    { value, onValueChange: setValue },
    createElement(
      TabsList,
      { 'aria-label': 'Sample sections', size },
      createElement(TabsTrigger, { value: 'first' }, 'First'),
      createElement(TabsTrigger, { value: 'second' }, 'Second'),
    ),
    createElement(TabsContent, { value: 'first' }, 'First panel'),
    createElement(TabsContent, { value: 'second', forceMount: true }, 'Second panel'),
  );
}

describe('Tabs primitive', () => {
  it('exposes tablist/tab/tabpanel semantics with keyboard navigation and neutral active fill', async () => {
    const user = userEvent.setup();
    render(createElement(SampleTabs));

    const tablist = screen.getByRole('tablist', { name: 'Sample sections' });
    const firstTab = screen.getByRole('tab', { name: 'First' });
    const secondTab = screen.getByRole('tab', { name: 'Second' });

    expect(tablist.className).toContain('min-h-9');
    expect(firstTab.getAttribute('aria-selected')).toBe('true');
    expect(firstTab.className).toContain('data-[state=active]:bg-accent');
    expect(firstTab.className).not.toContain('bg-primary');
    expect(screen.getByRole('tabpanel', { name: 'First' }).textContent).toBe('First panel');

    firstTab.focus();
    await user.keyboard('{ArrowRight}');
    expect(secondTab.getAttribute('aria-selected')).toBe('true');
    expect(screen.getByRole('tabpanel', { name: 'Second' }).textContent).toBe('Second panel');
  });

  it('propagates size="sm" from TabsList to TabsTrigger for dense toolbars', () => {
    render(createElement(SampleTabs, { size: 'sm' }));

    const tablist = screen.getByRole('tablist', { name: 'Sample sections' });
    const firstTab = screen.getByRole('tab', { name: 'First' });
    expect(tablist.className).toContain('min-h-8');
    expect(firstTab.getAttribute('data-size')).toBe('sm');
    expect(firstTab.className).toContain('h-6');
  });
});
