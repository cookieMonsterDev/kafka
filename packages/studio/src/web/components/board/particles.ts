import type { StudioEvent } from '../../../shared/contracts/event';
import type { RingBuffer } from '../../lib/ring-buffer';
import { samplePath, type PathSampler, type Point } from './curve';
import type { BoardLayout } from './layout';
import { CARD_HEIGHT, CARD_WIDTH, findNode, pathForTopic } from './layout';

const SVG_NAMESPACE = 'http://www.w3.org/2000/svg';
/** Board-virtual units per millisecond at 1× speed, counting only the stretches between cards. */
const PARTICLE_SPEED = 0.3;
const PARTICLE_RADIUS = 3.5;
/** Distance over which a particle fades in after leaving its first card and out before reaching its last. */
const FADE_DISTANCE = 12;
/** Several events on one path in the same frame leave this far apart, so a burst reads as a stream instead of one stacked dot. */
const SPAWN_GAP_MS = 90;
/** An event that would wait longer than this behind a busy path is dropped, so heavy traffic can't build an ever-growing queue. */
const MAX_SPAWN_DELAY_MS = 1500;

/** One event route (`kind` and topic): its sampled path, and when its most recently queued particle sets off. */
interface Route {
  readonly sampler: PathSampler | null;
  lastStartAtVirtualMs: number | undefined;
}

interface Particle {
  readonly sampler: PathSampler;
  readonly startedAtVirtualMs: number;
  readonly element: SVGCircleElement;
}

export interface ParticleLayerHandle {
  setPaused(paused: boolean): void;
  setSpeed(multiplier: number): void;
  destroy(): void;
}

export interface ParticleLayerOptions {
  readonly layout: BoardLayout;
  readonly events: RingBuffer<StudioEvent>;
  /** `prefers-reduced-motion`: the loop never starts at all — paused, not merely slowed, and nothing repaints on an interval. */
  readonly reducedMotion: boolean;
}

function latestEventId(events: readonly StudioEvent[]): number {
  return events.at(-1)?.id ?? 0;
}

/** Whether `point` lies under any node card — `foreignObject` cards are opaque, so a particle there can't be seen. */
function isUnderCard(layout: BoardLayout, point: Point): boolean {
  return layout.nodes.some(
    (node) => Math.abs(point.x - node.x) < CARD_WIDTH / 2 && Math.abs(point.y - node.y) < CARD_HEIGHT / 2,
  );
}

function fadeAt(distance: number, length: number): number {
  return Math.max(0, Math.min(1, distance / FADE_DISTANCE, (length - distance) / FADE_DISTANCE));
}

/**
 * Draws message-flow particles into `group` from the board's real activity firehose — every
 * particle traces an event that actually happened (a produce or a tail delivery), spawned the
 * moment it appears in `events`. `group` sits inside the topology's pan/zoom transform, between
 * the edges and the node cards, so particles share the board's coordinate space (they stay on
 * their edge through any pan or zoom, paused or not) and pass beneath the cards instead of over
 * them; the time a particle would spend hidden under a card is skipped. Runs its own
 * `requestAnimationFrame` loop entirely outside React.
 *
 * Events already buffered when the layer attaches, or that arrive while it is paused, are skipped:
 * replaying them would release a burst of particles that never matched live traffic.
 */
export function attachParticleLayer(group: SVGGElement, options: ParticleLayerOptions): ParticleLayerHandle {
  const routes = new Map<string, Route>();
  let particles: Particle[] = [];
  let lastSeenEventId = latestEventId(options.events.getSnapshot());
  let paused = options.reducedMotion;
  let speed = 1;
  let virtualNow = 0;
  let lastRealTime = performance.now();
  let frame = 0;
  let destroyed = false;

  function routeFor(event: StudioEvent): Route {
    const key = `${event.kind}:${event.topic}`;
    const cached = routes.get(key);
    if (cached !== undefined) return cached;

    const topicPath = pathForTopic(options.layout, event.topic);
    const nodeIds = event.kind === 'consume' ? [...topicPath].reverse() : topicPath;
    const points = nodeIds.flatMap((id) => findNode(options.layout, id) ?? []);
    const route: Route = {
      sampler: samplePath(points, (point) => isUnderCard(options.layout, point)),
      lastStartAtVirtualMs: undefined,
    };
    routes.set(key, route);
    return route;
  }

  function spawnFromEvent(event: StudioEvent): void {
    const route = routeFor(event);
    if (route.sampler === null) return;

    const previousStart = route.lastStartAtVirtualMs;
    const startAt = previousStart === undefined ? virtualNow : Math.max(virtualNow, previousStart + SPAWN_GAP_MS);
    if (startAt - virtualNow > MAX_SPAWN_DELAY_MS) return;
    route.lastStartAtVirtualMs = startAt;

    const element = document.createElementNS(SVG_NAMESPACE, 'circle');
    element.setAttribute('r', String(PARTICLE_RADIUS));
    element.setAttribute('opacity', '0');
    group.append(element);
    particles.push({ sampler: route.sampler, startedAtVirtualMs: startAt, element });
  }

  function render(): void {
    const remaining: Particle[] = [];
    for (const particle of particles) {
      const distance = (virtualNow - particle.startedAtVirtualMs) * PARTICLE_SPEED;
      if (distance >= particle.sampler.length) {
        particle.element.remove();
        continue;
      }
      remaining.push(particle);
      // Queued behind an earlier particle on the same path: keep it hidden until its turn.
      if (distance < 0) continue;

      const point = particle.sampler.pointAt(distance);
      particle.element.setAttribute('cx', String(point.x));
      particle.element.setAttribute('cy', String(point.y));
      particle.element.setAttribute('opacity', String(fadeAt(distance, particle.sampler.length)));
    }
    particles = remaining;
  }

  function tick(): void {
    // A paused loop stops scheduling itself entirely rather than looping empty. The particles stay
    // where they are inside the board's transform, so panning or zooming still moves them with it.
    if (destroyed || paused) return;
    frame = requestAnimationFrame(tick);

    const realNow = performance.now();
    virtualNow += (realNow - lastRealTime) * speed;
    lastRealTime = realNow;

    const recent = options.events.getSnapshot();
    for (const event of recent) {
      if (event.id > lastSeenEventId) spawnFromEvent(event);
    }
    lastSeenEventId = latestEventId(recent);

    render();
  }

  if (!paused) frame = requestAnimationFrame(tick);

  return {
    setPaused(next) {
      const wasPaused = paused;
      paused = next;
      if (wasPaused && !next && !destroyed) {
        lastRealTime = performance.now();
        lastSeenEventId = latestEventId(options.events.getSnapshot());
        // A frame requested before the pause may still be pending; one loop must not become two.
        cancelAnimationFrame(frame);
        frame = requestAnimationFrame(tick);
      }
    },
    setSpeed(multiplier) {
      speed = multiplier;
    },
    destroy() {
      destroyed = true;
      cancelAnimationFrame(frame);
      for (const particle of particles) particle.element.remove();
      particles = [];
    },
  };
}
