// @vitest-environment happy-dom
import { createElement, createRef } from 'react';
import { cleanup, fireEvent, render, screen } from '@testing-library/react';
import { afterEach, describe, expect, it } from 'vitest';
import { HorizontalScrollRegion } from './horizontal-scroll-region';

function mockHorizontalMetrics(
  element: HTMLElement,
  metrics: { readonly clientWidth: number; readonly scrollWidth: number; scrollLeft: number },
): void {
  Object.defineProperty(element, 'clientWidth', { configurable: true, get: () => metrics.clientWidth });
  Object.defineProperty(element, 'scrollWidth', { configurable: true, get: () => metrics.scrollWidth });
  Object.defineProperty(element, 'scrollLeft', {
    configurable: true,
    get: () => metrics.scrollLeft,
    set: (value: number) => {
      metrics.scrollLeft = value;
    },
  });
}

afterEach(() => cleanup());

describe('HorizontalScrollRegion', () => {
  it('toggles left and right scroll fade cues based on horizontal overflow and scroll position', () => {
    const viewportRef = createRef<HTMLDivElement>();
    render(
      createElement(HorizontalScrollRegion, {
        label: 'Wide table',
        viewportRef,
        children: createElement(
          'table',
          null,
          createElement('tbody', null, createElement('tr', null, createElement('td', null, 'cell'))),
        ),
      }),
    );

    const region = screen.getByRole('region', { name: 'Wide table' });
    expect(viewportRef.current).toBe(region);
    expect(region.getAttribute('tabindex')).toBe('0');

    const metrics = { clientWidth: 300, scrollWidth: 600, scrollLeft: 0 };
    mockHorizontalMetrics(region, metrics);

    fireEvent.scroll(region);
    expect(region.getAttribute('data-scroll-fade-left')).toBe('false');
    expect(region.getAttribute('data-scroll-fade-right')).toBe('true');

    metrics.scrollLeft = 100;
    fireEvent.scroll(region);
    expect(region.getAttribute('data-scroll-fade-left')).toBe('true');
    expect(region.getAttribute('data-scroll-fade-right')).toBe('true');

    metrics.scrollLeft = 300;
    fireEvent.scroll(region);
    expect(region.getAttribute('data-scroll-fade-left')).toBe('true');
    expect(region.getAttribute('data-scroll-fade-right')).toBe('false');

    metrics.scrollLeft = 0;
    metrics.scrollWidth = 300;
    fireEvent.scroll(region);
    expect(region.getAttribute('data-scroll-fade-left')).toBe('false');
    expect(region.getAttribute('data-scroll-fade-right')).toBe('false');
  });

  it('uses surface-matched fade gradients and respects reduced motion', () => {
    const { container } = render(
      createElement(HorizontalScrollRegion, {
        label: 'Background table',
        surface: 'background',
        children: createElement('div', null, 'content'),
      }),
    );

    const overlays = [...container.querySelectorAll<HTMLElement>('[aria-hidden="true"]')];
    expect(overlays).toHaveLength(2);
    expect(overlays[0]?.style.background).toContain('var(--background)');
    expect(overlays[1]?.style.background).toContain('var(--background)');
    for (const overlay of overlays) {
      expect(overlay.className).toContain('pointer-events-none');
      expect(overlay.className).toContain('motion-reduce:transition-none');
    }
  });
});
