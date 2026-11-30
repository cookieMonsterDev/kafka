export interface Point {
  readonly x: number;
  readonly y: number;
}

export interface CubicEdge {
  readonly p0: Point;
  readonly p1: Point;
  readonly p2: Point;
  readonly p3: Point;
}

/**
 * The one curve shape every board edge uses: a horizontal S-curve between two points, control
 * points pulled to the midpoint x. Both the SVG edges (as a `path` string) and the particle layer
 * (sampled point-by-point) build their curve from this same function — a particle computed from
 * anything else would visibly cut the corner the SVG line actually curves through.
 */
export function edgeCurve(from: Point, to: Point): CubicEdge {
  const controlX = (from.x + to.x) / 2;
  return {
    p0: from,
    p1: { x: controlX, y: from.y },
    p2: { x: controlX, y: to.y },
    p3: to,
  };
}

export function edgePathString(curve: CubicEdge): string {
  const { p0, p1, p2, p3 } = curve;
  return `M ${String(p0.x)} ${String(p0.y)} C ${String(p1.x)} ${String(p1.y)}, ${String(p2.x)} ${String(p2.y)}, ${String(p3.x)} ${String(p3.y)}`;
}

/** A point on the curve at `t` (0 = start, 1 = end) — the standard cubic Bézier formula. */
export function pointOnCurve(curve: CubicEdge, t: number): Point {
  const { p0, p1, p2, p3 } = curve;
  const mt = 1 - t;
  const a = mt * mt * mt;
  const b = 3 * mt * mt * t;
  const c = 3 * mt * t * t;
  const d = t * t * t;
  return {
    x: a * p0.x + b * p1.x + c * p2.x + d * p3.x,
    y: a * p0.y + b * p1.y + c * p2.y + d * p3.y,
  };
}

/** Enough straight-line samples per edge that the polyline matches the curve, and its card edges, at any zoom level the board allows. */
const SAMPLES_PER_EDGE = 64;

export interface PathSampler {
  /** Total visible arc length, in board-virtual units. */
  readonly length: number;
  /** The point `distance` units along the visible path, clamped to its ends. */
  pointAt(distance: number): Point;
}

/**
 * Samples a chain of board edges (an {@link edgeCurve} between each consecutive pair of points) by
 * arc length rather than by Bézier `t`. A particle driven by distance moves at one steady speed
 * along the whole chain; one driven by `t` speeds up and slows down along each S-curve, and giving
 * every edge an equal share of the trip makes a short edge look slower than a long one.
 *
 * Stretches where `isHidden` holds take up no distance, so a particle crosses them instantly: it
 * sinks into one side of a node card and comes straight out of the other, instead of spending most
 * of its trip out of sight. Returns `null` when no visible stretch is left to travel.
 */
export function samplePath(
  points: readonly Point[],
  isHidden: (point: Point) => boolean = () => false,
): PathSampler | null {
  const samples: Point[] = [];
  const distances: number[] = [];
  let total = 0;
  /** The last visible sample, or `undefined` right after a hidden stretch — the jump across it adds no distance. */
  let previousVisible: Point | undefined;

  function visit(point: Point): void {
    if (isHidden(point)) {
      previousVisible = undefined;
      return;
    }
    if (previousVisible !== undefined) total += Math.hypot(point.x - previousVisible.x, point.y - previousVisible.y);
    samples.push(point);
    distances.push(total);
    previousVisible = point;
  }

  const [first, ...rest] = points;
  if (first === undefined) return null;
  visit(first);
  let from = first;
  for (const to of rest) {
    const curve = edgeCurve(from, to);
    for (let step = 1; step <= SAMPLES_PER_EDGE; step++) visit(pointOnCurve(curve, step / SAMPLES_PER_EDGE));
    from = to;
  }

  const lastSample = samples.at(-1);
  if (lastSample === undefined || total === 0) return null;

  return {
    length: total,
    pointAt(distance) {
      const target = Math.min(Math.max(distance, 0), total);
      const endIndex = distances.findIndex((sampleDistance) => sampleDistance >= target);
      const end = samples[endIndex] ?? lastSample;
      const endDistance = distances[endIndex] ?? total;
      const start = samples[endIndex - 1];
      const startDistance = distances[endIndex - 1];
      // The first sample, or the far side of a hidden stretch (both sides sit at the same distance).
      if (start === undefined || startDistance === undefined || endDistance === startDistance) return end;

      const ratio = (target - startDistance) / (endDistance - startDistance);
      return { x: start.x + (end.x - start.x) * ratio, y: start.y + (end.y - start.y) * ratio };
    },
  };
}
