import { describe, expect, it } from 'vitest';
import { clampScale, MAX_SCALE, MIN_SCALE, svgGroupTransform } from './viewport';

describe('clampScale', () => {
  it('leaves an in-range scale untouched', () => {
    expect(clampScale(1)).toBe(1);
  });

  it('clamps to the minimum and maximum', () => {
    expect(clampScale(0)).toBe(MIN_SCALE);
    expect(clampScale(10)).toBe(MAX_SCALE);
  });
});

describe('svgGroupTransform', () => {
  it('renders a translate-then-scale transform string', () => {
    expect(svgGroupTransform({ x: 10, y: -5, scale: 1.5 })).toBe('translate(10 -5) scale(1.5)');
  });
});
