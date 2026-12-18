// @vitest-environment happy-dom
import { createElement, createRef } from 'react';
import { cleanup, render, screen } from '@testing-library/react';
import userEvent from '@testing-library/user-event';
import { afterEach, describe, expect, it } from 'vitest';
import { layoutBoard } from './layout';
import { Topology } from './topology';

afterEach(() => cleanup());

function renderTopology() {
  const layout = layoutBoard(
    [{ name: 'orders', partitionCount: 3 }],
    [{ groupId: 'billing', protocolType: 'consumer' }],
  );
  const particleGroupRef = createRef<SVGGElement>();
  const rendered = render(
    createElement(Topology, {
      layout,
      particleGroupRef,
      activeNodeId: null,
      onNodeSelect: () => {},
    }),
  );
  const svg = screen.getByRole('group', { name: 'Cluster topology' });
  const transformGroup = svg.querySelector('g[transform]');
  if (transformGroup === null) throw new Error('Expected transform group inside topology SVG');
  return { ...rendered, svg, transformGroup };
}

describe('Topology accessibility', () => {
  it('supports keyboard pan, zoom, and reset without hijacking browser modifier shortcuts', async () => {
    const user = userEvent.setup();
    const { svg, transformGroup } = renderTopology();

    expect(svg.getAttribute('tabindex')).toBe('0');
    const describedBy = svg.getAttribute('aria-describedby');
    expect(describedBy).toBeTruthy();
    expect(document.getElementById(describedBy ?? '')?.textContent).toContain('arrow keys');

    svg.focus();
    await user.keyboard('{ArrowRight}');
    expect(transformGroup.getAttribute('transform')).toBe('translate(-80 0) scale(1)');

    await user.keyboard('{ArrowDown}');
    expect(transformGroup.getAttribute('transform')).toBe('translate(-80 -80) scale(1)');

    await user.keyboard('{ArrowLeft}{ArrowUp}');
    expect(transformGroup.getAttribute('transform')).toBe('translate(0 0) scale(1)');

    await user.keyboard('+');
    expect(transformGroup.getAttribute('transform')).toBe('translate(0 0) scale(1.2)');

    // Browser zoom/reset chords must not be intercepted by the canvas.
    await user.keyboard('{Control>}0{/Control}');
    expect(transformGroup.getAttribute('transform')).toBe('translate(0 0) scale(1.2)');

    await user.keyboard('-');
    expect(transformGroup.getAttribute('transform')).toBe('translate(0 0) scale(1)');

    await user.keyboard('{ArrowRight}0');
    expect(transformGroup.getAttribute('transform')).toBe('translate(0 0) scale(1)');
  });

  it('provides single-pointer directional pan, zoom, and reset controls and high-contrast edges', async () => {
    const user = userEvent.setup();
    const { svg, transformGroup } = renderTopology();

    expect(svg.querySelector('g.stroke-border-strong')).not.toBeNull();

    await user.click(screen.getByRole('button', { name: 'Pan right' }));
    expect(transformGroup.getAttribute('transform')).toBe('translate(-80 0) scale(1)');

    await user.click(screen.getByRole('button', { name: 'Pan down' }));
    expect(transformGroup.getAttribute('transform')).toBe('translate(-80 -80) scale(1)');

    await user.click(screen.getByRole('button', { name: 'Pan left' }));
    await user.click(screen.getByRole('button', { name: 'Pan up' }));
    expect(transformGroup.getAttribute('transform')).toBe('translate(0 0) scale(1)');

    await user.click(screen.getByRole('button', { name: 'Zoom in' }));
    expect(transformGroup.getAttribute('transform')).toBe('translate(0 0) scale(1.2)');

    await user.click(screen.getByRole('button', { name: 'Reset view' }));
    expect(transformGroup.getAttribute('transform')).toBe('translate(0 0) scale(1)');
  });
});
