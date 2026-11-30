export interface Viewport {
  /** Pan offset, in the SVG's own (pre-fit-scale) units — same units the `viewBox` itself is defined in. */
  readonly x: number;
  readonly y: number;
  readonly scale: number;
}

export const DEFAULT_VIEWPORT: Viewport = { x: 0, y: 0, scale: 1 };
export const MIN_SCALE = 0.5;
export const MAX_SCALE = 2.5;

export function clampScale(scale: number): number {
  return Math.min(MAX_SCALE, Math.max(MIN_SCALE, scale));
}

/** The `<g>` the SVG skeleton wraps its nodes in — `translate` before `scale` so panning stays a constant screen distance regardless of zoom level. */
export function svgGroupTransform(viewport: Viewport): string {
  return `translate(${String(viewport.x)} ${String(viewport.y)}) scale(${String(viewport.scale)})`;
}
