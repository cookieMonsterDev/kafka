// @vitest-environment happy-dom
import { createElement, useEffect } from 'react';
import { cleanup, render, screen } from '@testing-library/react';
import { afterEach, describe, expect, it, vi } from 'vitest';
import { PageLayout } from './page';

afterEach(() => {
  cleanup();
});

describe('PageLayout', () => {
  it('mounts the rail once inside a single responsive container', () => {
    const onMount = vi.fn();

    function CountingRail() {
      useEffect(() => {
        onMount();
      }, []);
      return createElement('div', { role: 'status' }, 'Live rail content');
    }

    const { container } = render(
      createElement(PageLayout, {
        toolbar: createElement('div', null, 'Toolbar'),
        railLabel: 'Cluster activity',
        rail: createElement(CountingRail),
        children: createElement('p', null, 'Main canvas'),
      }),
    );

    expect(onMount).toHaveBeenCalledTimes(1);
    expect(screen.getAllByRole('status')).toHaveLength(1);
    const asides = screen.getAllByRole('complementary', { name: 'Cluster activity' });
    expect(asides).toHaveLength(1);
    const responsiveContainer = asides[0]?.parentElement;
    expect(responsiveContainer?.className).toContain('flex-col');
    expect(responsiveContainer?.className).toContain('xl:flex-row');
    expect(container.querySelectorAll('aside')).toHaveLength(1);
  });

  it('omits the aside landmark when no rail is passed and defaults the label to Details', () => {
    const { rerender } = render(createElement(PageLayout, { children: createElement('p', null, 'Only content') }));
    expect(screen.queryByRole('complementary')).toBeNull();

    rerender(
      createElement(PageLayout, {
        rail: createElement('div', null, 'Detail body'),
        children: createElement('p', null, 'With rail'),
      }),
    );
    expect(screen.getByRole('complementary', { name: 'Details' })).toBeTruthy();
  });

  it('bounds the content to the canvas height in fill mode', () => {
    render(createElement(PageLayout, { fill: true, children: createElement('p', null, 'Main canvas') }));

    const wrapper = screen.getByText('Main canvas').parentElement;
    expect(wrapper?.className).toContain('flex-1');
    expect(wrapper?.className).toContain('min-h-0');
    expect(wrapper?.parentElement?.className).toContain('overflow-y-auto');
    expect(wrapper?.parentElement?.className).not.toContain('shrink-0');
  });
});
