// @vitest-environment happy-dom
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';
import type { StudioEvent } from '../../../shared/contracts/event';
import { RingBuffer } from '../../lib/ring-buffer';
import { CARD_HEIGHT, CARD_WIDTH, findNode, layoutBoard } from './layout';
import { attachParticleLayer, type ParticleLayerHandle } from './particles';

const SVG_NAMESPACE = 'http://www.w3.org/2000/svg';

const layout = layoutBoard([{ name: 'orders', partitionCount: 6 }], []);
let nextEventId = 1;

function produceEvent(topic = 'orders'): StudioEvent {
  const id = nextEventId;
  nextEventId += 1;
  return { id, kind: 'produce', topic, partition: 0, count: 1, bytes: 10, timestamp: 0 };
}

function circles(group: SVGGElement): SVGCircleElement[] {
  return [...group.querySelectorAll('circle')];
}

function centerX(circle: SVGCircleElement | undefined): number {
  return Number(circle?.getAttribute('cx'));
}

describe('attachParticleLayer', () => {
  let group: SVGGElement;
  let events: RingBuffer<StudioEvent>;
  let handle: ParticleLayerHandle | undefined;

  beforeEach(() => {
    nextEventId = 1;
    vi.useFakeTimers({ toFake: ['requestAnimationFrame', 'cancelAnimationFrame', 'performance'] });
    group = document.createElementNS(SVG_NAMESPACE, 'g');
    events = new RingBuffer<StudioEvent>(50);
  });

  afterEach(() => {
    handle?.destroy();
    vi.useRealTimers();
  });

  it('draws a particle for each new event along its edge, never hidden under a card', () => {
    handle = attachParticleLayer(group, { layout, events, reducedMotion: false });
    events.push(produceEvent());

    const studio = findNode(layout, 'studio');
    const topic = findNode(layout, 'topic:orders');
    for (let frame = 0; frame < 20; frame++) {
      vi.advanceTimersByTime(50);
      const particle = circles(group)[0];
      if (particle === undefined) break;
      const point = { x: centerX(particle), y: Number(particle.getAttribute('cy')) };
      expect(point.x).toBeGreaterThan(studio?.x ?? Number.NaN);
      expect(point.x).toBeLessThan(topic?.x ?? Number.NaN);
      const underCard = layout.nodes.some(
        (node) => Math.abs(point.x - node.x) < CARD_WIDTH / 2 && Math.abs(point.y - node.y) < CARD_HEIGHT / 2,
      );
      expect(underCard).toBe(false);
    }
  });

  it('ignores events buffered before it attached', () => {
    events.push(produceEvent());
    handle = attachParticleLayer(group, { layout, events, reducedMotion: false });
    vi.advanceTimersByTime(100);

    expect(circles(group)).toHaveLength(0);
  });

  it('keeps particles in place while paused and skips events that arrived meanwhile', () => {
    handle = attachParticleLayer(group, { layout, events, reducedMotion: false });
    events.push(produceEvent());
    vi.advanceTimersByTime(200);
    const pausedAt = centerX(circles(group)[0]);

    handle.setPaused(true);
    events.push(produceEvent());
    vi.advanceTimersByTime(500);
    expect(circles(group)).toHaveLength(1);
    expect(centerX(circles(group)[0])).toBe(pausedAt);

    handle.setPaused(false);
    vi.advanceTimersByTime(50);
    expect(circles(group)).toHaveLength(1);
    expect(centerX(circles(group)[0])).toBeGreaterThan(pausedAt);
  });

  it('spaces out a burst on one path instead of stacking it', () => {
    handle = attachParticleLayer(group, { layout, events, reducedMotion: false });
    events.push(produceEvent());
    events.push(produceEvent());
    events.push(produceEvent());
    vi.advanceTimersByTime(400);

    const positions = circles(group).map(centerX);
    expect(positions).toHaveLength(3);
    expect(new Set(positions).size).toBe(3);
  });

  it('removes a particle once it reaches the end of its path, and every particle on destroy', () => {
    handle = attachParticleLayer(group, { layout, events, reducedMotion: false });
    events.push(produceEvent());
    vi.advanceTimersByTime(5000);
    expect(circles(group)).toHaveLength(0);

    events.push(produceEvent());
    vi.advanceTimersByTime(100);
    expect(circles(group)).toHaveLength(1);
    handle.destroy();
    expect(circles(group)).toHaveLength(0);
  });

  it('never starts under reduced motion', () => {
    handle = attachParticleLayer(group, { layout, events, reducedMotion: true });
    events.push(produceEvent());
    vi.advanceTimersByTime(300);

    expect(circles(group)).toHaveLength(0);
  });
});
