import { describe, expect, it } from 'vitest';
import { edgeCurve, edgePathString, pointOnCurve, samplePath } from './curve';

describe('pointOnCurve', () => {
  it('starts exactly at the first point and ends exactly at the second', () => {
    const curve = edgeCurve({ x: 0, y: 0 }, { x: 100, y: 40 });
    expect(pointOnCurve(curve, 0)).toEqual({ x: 0, y: 0 });
    expect(pointOnCurve(curve, 1)).toEqual({ x: 100, y: 40 });
  });

  it('sampling the reverse-direction curve traces the same line backward', () => {
    const forward = edgeCurve({ x: 0, y: 0 }, { x: 100, y: 40 });
    const backward = edgeCurve({ x: 100, y: 40 }, { x: 0, y: 0 });
    const t = 0.3;
    const forwardPoint = pointOnCurve(forward, t);
    const backwardPoint = pointOnCurve(backward, 1 - t);
    expect(backwardPoint.x).toBeCloseTo(forwardPoint.x);
    expect(backwardPoint.y).toBeCloseTo(forwardPoint.y);
  });
});

describe('edgePathString', () => {
  it('renders a cubic Bézier path with control points at the midpoint x', () => {
    const curve = edgeCurve({ x: 0, y: 0 }, { x: 100, y: 40 });
    expect(edgePathString(curve)).toBe('M 0 0 C 50 0, 50 40, 100 40');
  });
});

function requirePath(...points: { x: number; y: number }[]) {
  const sampler = samplePath(points);
  if (sampler === null) throw new Error('expected at least one edge');
  return sampler;
}

describe('samplePath', () => {
  it('returns null when there is no edge to travel', () => {
    expect(samplePath([])).toBeNull();
    expect(samplePath([{ x: 0, y: 0 }])).toBeNull();
  });

  it('measures a straight edge by its length and moves along it at a constant rate', () => {
    const sampler = requirePath({ x: 0, y: 0 }, { x: 100, y: 0 });
    expect(sampler.length).toBeCloseTo(100);
    expect(sampler.pointAt(25).x).toBeCloseTo(25);
    expect(sampler.pointAt(50).x).toBeCloseTo(50);
    expect(sampler.pointAt(75).x).toBeCloseTo(75);
  });

  it('clamps distances outside the path to its ends', () => {
    const sampler = requirePath({ x: 0, y: 0 }, { x: 100, y: 40 });
    expect(sampler.pointAt(-10)).toEqual({ x: 0, y: 0 });
    expect(sampler.pointAt(10_000)).toEqual({ x: 100, y: 40 });
  });

  it('chains edges so a short edge takes a proportionally short share of the trip', () => {
    const sampler = requirePath({ x: 0, y: 0 }, { x: 100, y: 0 }, { x: 400, y: 0 });
    expect(sampler.length).toBeCloseTo(400);
    expect(sampler.pointAt(100).x).toBeCloseTo(100);
    expect(sampler.pointAt(250).x).toBeCloseTo(250);
  });

  it('stays on the drawn curve between the end points', () => {
    const curve = edgeCurve({ x: 0, y: 0 }, { x: 200, y: 80 });
    const sampler = requirePath(curve.p0, curve.p3);
    // The S-curve is point-symmetric, so half its arc length lands on its t = 0.5 midpoint.
    const midpoint = sampler.pointAt(sampler.length / 2);
    expect(midpoint.x).toBeCloseTo(pointOnCurve(curve, 0.5).x, 1);
    expect(midpoint.y).toBeCloseTo(pointOnCurve(curve, 0.5).y, 1);
  });

  it('skips hidden stretches, jumping straight across them', () => {
    const sampler = samplePath(
      [
        { x: 0, y: 0 },
        { x: 300, y: 0 },
      ],
      (point) => point.x > 100 && point.x < 200,
    );
    // Each boundary is resolved to the nearest sample, a few units either side of x = 100 and 200.
    expect(sampler?.length).toBeGreaterThan(185);
    expect(sampler?.length).toBeLessThanOrEqual(200);
    expect(sampler?.pointAt(50).x).toBeCloseTo(50, 0);
    expect(sampler?.pointAt(120).x).toBeGreaterThanOrEqual(200);
  });

  it('returns null when every stretch is hidden', () => {
    expect(
      samplePath(
        [
          { x: 0, y: 0 },
          { x: 100, y: 0 },
        ],
        () => true,
      ),
    ).toBeNull();
  });
});
