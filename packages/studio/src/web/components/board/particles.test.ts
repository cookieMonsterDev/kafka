// @vitest-environment happy-dom
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';
import type { StudioEvent } from '../../../shared/contracts/event';
import { RingBuffer } from '../../lib/ring-buffer';
import { CARD_HEIGHT, CARD_WIDTH, findNode, layoutBoard } from './layout';
import { attachParticleLayer, type ParticleLayerHandle } from './particles';

const SVG_NAMESPACE = 'http://www.w3.org/2000/svg';
const TRANSLATE3D_PATTERN = /^translate3d\(([-\d.eE]+)px,\s*([-\d.eE]+)px,\s*0(?:px)?\)$/;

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

function position(circle: SVGCircleElement | undefined): { x: number; y: number } {
  const match = TRANSLATE3D_PATTERN.exec(circle?.style.transform ?? '');
  if (match === null) return { x: Number.NaN, y: Number.NaN };
  return { x: Number(match[1]), y: Number(match[2]) };
}

function centerX(circle: SVGCircleElement | undefined): number {
  return position(circle).x;
}

describe('attachParticleLayer', () => {
  let group: SVGGElement;
  let events: RingBuffer<StudioEvent>;
  let handle: ParticleLayerHandle | undefined;
  let visibilityState: DocumentVisibilityState;

  beforeEach(() => {
    nextEventId = 1;
    visibilityState = 'visible';
    Object.defineProperty(document, 'visibilityState', {
      configurable: true,
      get: () => visibilityState,
    });
    vi.useFakeTimers({ toFake: ['requestAnimationFrame', 'cancelAnimationFrame', 'performance'] });
    group = document.createElementNS(SVG_NAMESPACE, 'g');
    events = new RingBuffer<StudioEvent>(50);
  });

  afterEach(() => {
    handle?.destroy();
    handle = undefined;
    vi.unstubAllGlobals();
    vi.restoreAllMocks();
    vi.useRealTimers();
  });

  it('draws a particle for each new event using translate3d along its edge, never hidden under a card', () => {
    handle = attachParticleLayer(group, { layout, events, reducedMotion: false });
    events.push(produceEvent());

    const studio = findNode(layout, 'studio');
    const topic = findNode(layout, 'topic:orders');
    let observed = 0;
    for (let frame = 0; frame < 20; frame++) {
      vi.advanceTimersByTime(50);
      const particle = circles(group)[0];
      if (particle === undefined) break;
      observed += 1;
      expect(particle.getAttribute('cx')).toBeNull();
      expect(particle.getAttribute('cy')).toBeNull();
      const point = position(particle);
      expect(point.x).toBeGreaterThan(studio?.x ?? Number.NaN);
      expect(point.x).toBeLessThan(topic?.x ?? Number.NaN);
      const underCard = layout.nodes.some(
        (node) => Math.abs(point.x - node.x) < CARD_WIDTH / 2 && Math.abs(point.y - node.y) < CARD_HEIGHT / 2,
      );
      expect(underCard).toBe(false);
    }
    expect(observed).toBeGreaterThan(0);
  });

  it('does not schedule animation frames while idle and stops once all particles finish', () => {
    const rafSpy = vi.spyOn(globalThis, 'requestAnimationFrame');
    handle = attachParticleLayer(group, { layout, events, reducedMotion: false });

    vi.advanceTimersByTime(1000);
    expect(rafSpy).not.toHaveBeenCalled();

    events.push(produceEvent());
    expect(rafSpy).toHaveBeenCalledTimes(1);

    vi.advanceTimersByTime(5000);
    expect(circles(group)).toHaveLength(0);

    const callsAfterFinish = rafSpy.mock.calls.length;
    vi.advanceTimersByTime(1000);
    expect(rafSpy.mock.calls.length).toBe(callsAfterFinish);
  });

  it('ignores events buffered before it attached', () => {
    const rafSpy = vi.spyOn(globalThis, 'requestAnimationFrame');
    events.push(produceEvent());
    handle = attachParticleLayer(group, { layout, events, reducedMotion: false });
    vi.advanceTimersByTime(100);

    expect(circles(group)).toHaveLength(0);
    expect(rafSpy).not.toHaveBeenCalled();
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

  it('pauses when the document is hidden and resumes when visible again', () => {
    const rafSpy = vi.spyOn(globalThis, 'requestAnimationFrame');
    handle = attachParticleLayer(group, { layout, events, reducedMotion: false });
    events.push(produceEvent());
    vi.advanceTimersByTime(200);
    const pausedAt = centerX(circles(group)[0]);

    visibilityState = 'hidden';
    document.dispatchEvent(new Event('visibilitychange'));
    const callsWhileHidden = rafSpy.mock.calls.length;
    events.push(produceEvent());
    vi.advanceTimersByTime(500);
    expect(rafSpy.mock.calls.length).toBe(callsWhileHidden);
    expect(circles(group)).toHaveLength(1);
    expect(centerX(circles(group)[0])).toBe(pausedAt);

    visibilityState = 'visible';
    document.dispatchEvent(new Event('visibilitychange'));
    vi.advanceTimersByTime(50);
    expect(circles(group)).toHaveLength(1);
    expect(centerX(circles(group)[0])).toBeGreaterThan(pausedAt);
  });

  it('pauses when off-screen via IntersectionObserver and observes the enclosing SVG', () => {
    let observerCallback: IntersectionObserverCallback | undefined;
    const observe = vi.fn();
    const disconnect = vi.fn();
    class FakeIntersectionObserver {
      constructor(callback: IntersectionObserverCallback) {
        observerCallback = callback;
      }
      observe = observe;
      disconnect = disconnect;
      unobserve = vi.fn();
      takeRecords = vi.fn(() => []);
      readonly root = null;
      readonly rootMargin = '';
      readonly thresholds = [];
    }
    vi.stubGlobal('IntersectionObserver', FakeIntersectionObserver);

    const svg = document.createElementNS(SVG_NAMESPACE, 'svg');
    svg.append(group);

    const rafSpy = vi.spyOn(globalThis, 'requestAnimationFrame');
    handle = attachParticleLayer(group, { layout, events, reducedMotion: false });
    expect(observe).toHaveBeenCalledWith(svg);

    events.push(produceEvent());
    vi.advanceTimersByTime(200);
    const pausedAt = centerX(circles(group)[0]);

    observerCallback?.([{ isIntersecting: false } as IntersectionObserverEntry], {} as IntersectionObserver);
    const callsOffScreen = rafSpy.mock.calls.length;
    events.push(produceEvent());
    vi.advanceTimersByTime(500);
    expect(rafSpy.mock.calls.length).toBe(callsOffScreen);
    expect(circles(group)).toHaveLength(1);
    expect(centerX(circles(group)[0])).toBe(pausedAt);

    observerCallback?.([{ isIntersecting: true } as IntersectionObserverEntry], {} as IntersectionObserver);
    vi.advanceTimersByTime(50);
    expect(circles(group)).toHaveLength(1);
    expect(centerX(circles(group)[0])).toBeGreaterThan(pausedAt);

    handle.destroy();
    expect(disconnect).toHaveBeenCalledTimes(1);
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
    const rafSpy = vi.spyOn(globalThis, 'requestAnimationFrame');
    handle = attachParticleLayer(group, { layout, events, reducedMotion: true });
    events.push(produceEvent());
    vi.advanceTimersByTime(300);

    expect(circles(group)).toHaveLength(0);
    expect(rafSpy).not.toHaveBeenCalled();
  });
});
