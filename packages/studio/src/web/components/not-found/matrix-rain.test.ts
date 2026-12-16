// @vitest-environment happy-dom
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';
import { attachMatrixRain, CELL_SIZE_PX, type MatrixRainHandle } from './matrix-rain';

const COLUMN_COUNT = 4;
const ROW_COUNT = 3;

interface DrawnGlyph {
  readonly x: number;
  readonly y: number;
}

/** One `requestAnimationFrame` step of the fake timers. */
const FRAME_STEP_MS = 16;

let observedSize: { width: number; height: number };
let reportObservedSize: (() => void) | undefined;

/**
 * Reports `observedSize` as soon as it observes, as a browser's observer reports the initial
 * size, and again on each {@link resizeCanvas}.
 */
class StubResizeObserver {
  readonly #callback: ResizeObserverCallback;

  constructor(callback: ResizeObserverCallback) {
    this.#callback = callback;
  }

  observe(): void {
    reportObservedSize = () => {
      const contentRect = DOMRect.fromRect(observedSize);
      this.#callback([{ contentRect } as ResizeObserverEntry], this as unknown as ResizeObserver);
    };
    reportObservedSize();
  }

  disconnect(): void {
    reportObservedSize = undefined;
  }
}

function resizeCanvas(width: number, height: number): void {
  observedSize = { width, height };
  reportObservedSize?.();
}

/**
 * A canvas whose 2D context records every `fillText` and `drawImage`; happy-dom has no canvas
 * rendering of its own. Every canvas gets this context, including the copy the rain makes on resize.
 */
function createRecordingCanvas(): {
  readonly canvas: HTMLCanvasElement;
  readonly drawn: DrawnGlyph[];
  readonly drawImage: ReturnType<typeof vi.fn>;
} {
  const drawn: DrawnGlyph[] = [];
  const drawImage = vi.fn();
  const context = {
    fillText: (_glyph: string, x: number, y: number) => drawn.push({ x, y }),
    fillRect: () => undefined,
    setTransform: () => undefined,
    drawImage,
  } as unknown as CanvasRenderingContext2D;
  vi.spyOn(HTMLCanvasElement.prototype, 'getContext').mockReturnValue(context);
  return { canvas: document.createElement('canvas'), drawn, drawImage };
}

function rowsDrawnInColumn(drawn: readonly DrawnGlyph[], column: number): number[] {
  // `Math.abs` turns the starting row's `-0` into `0`, which `toEqual` tells apart.
  return drawn.filter((glyph) => glyph.x === column * CELL_SIZE_PX).map((glyph) => Math.abs(glyph.y / CELL_SIZE_PX));
}

/** Advances frame by frame until `isDone`, failing instead of hanging if it never is. */
function advanceUntil(isDone: () => boolean, maxMs = 2000): void {
  for (let elapsedMs = 0; !isDone(); elapsedMs += FRAME_STEP_MS) {
    if (elapsedMs > maxMs) throw new Error(`still not done after ${String(maxMs)} ms`);
    vi.advanceTimersByTime(FRAME_STEP_MS);
  }
}

describe('attachMatrixRain', () => {
  let rain: MatrixRainHandle | undefined;

  beforeEach(() => {
    vi.useFakeTimers({ toFake: ['requestAnimationFrame', 'cancelAnimationFrame', 'performance'] });
    vi.stubGlobal('ResizeObserver', StubResizeObserver);
    observedSize = { width: COLUMN_COUNT * CELL_SIZE_PX, height: ROW_COUNT * CELL_SIZE_PX };
  });

  afterEach(() => {
    rain?.destroy();
    rain = undefined;
    vi.useRealTimers();
    vi.unstubAllGlobals();
    vi.restoreAllMocks();
  });

  it('drops one glyph per column each frame and restarts a column once it reaches the bottom', () => {
    const { canvas, drawn } = createRecordingCanvas();
    // Always 0: every column starts at the top edge and restarts as soon as it reaches the bottom.
    rain = attachMatrixRain(canvas, { reducedMotion: false, random: () => 0 });

    vi.advanceTimersByTime(1000);

    expect(rowsDrawnInColumn(drawn, 0).slice(0, 6)).toEqual([0, 1, 2, 0, 1, 2]);
    const columns = new Set(drawn.map((glyph) => glyph.x / CELL_SIZE_PX));
    expect([...columns].sort()).toEqual([0, 1, 2, 3]);
  });

  it('keeps each column falling and its trails drawn when the canvas resizes', () => {
    const { canvas, drawn, drawImage } = createRecordingCanvas();
    rain = attachMatrixRain(canvas, { reducedMotion: false, random: () => 0 });
    advanceUntil(() => rowsDrawnInColumn(drawn, 0).length === 2);

    const widerColumnCount = COLUMN_COUNT + 2;
    resizeCanvas(widerColumnCount * CELL_SIZE_PX, ROW_COUNT * CELL_SIZE_PX);
    advanceUntil(() => rowsDrawnInColumn(drawn, 0).length === 3);

    // Column 0 carries on to its third row instead of starting over at the top.
    expect(rowsDrawnInColumn(drawn, 0)).toEqual([0, 1, 2]);
    // The new columns start falling too.
    expect(rowsDrawnInColumn(drawn, widerColumnCount - 1)).toEqual([0]);
    // The drawing is copied out of the canvas, then drawn back into it.
    const drawnImages = drawImage.mock.calls.map(([image]: readonly unknown[]) => image);
    expect(drawnImages).toContain(canvas);
    expect(drawnImages.some((image) => image !== canvas)).toBe(true);
  });

  it('restarts a column from the top once the canvas grows taller than where it waits', () => {
    const { canvas, drawn } = createRecordingCanvas();
    // Never restarts on its own: a column that passes the bottom waits there, below the edge.
    rain = attachMatrixRain(canvas, { reducedMotion: false, random: () => 0.5 });
    advanceUntil(() => rowsDrawnInColumn(drawn, 0).length === ROW_COUNT);
    vi.advanceTimersByTime(500);

    resizeCanvas(COLUMN_COUNT * CELL_SIZE_PX, 4 * ROW_COUNT * CELL_SIZE_PX);
    advanceUntil(() => rowsDrawnInColumn(drawn, 0).length === ROW_COUNT + 1);

    expect(rowsDrawnInColumn(drawn, 0).at(-1)).toBe(0);
  });

  it('keeps the still frame and only fills the new cells when the canvas resizes under reduced motion', () => {
    const { canvas, drawn } = createRecordingCanvas();
    rain = attachMatrixRain(canvas, { reducedMotion: true, random: () => 0 });
    const stillFrameGlyphs = drawn.length;

    resizeCanvas((COLUMN_COUNT + 2) * CELL_SIZE_PX, ROW_COUNT * CELL_SIZE_PX);

    const newGlyphs = drawn.slice(stillFrameGlyphs);
    expect(newGlyphs).toHaveLength(2 * ROW_COUNT);
    expect(newGlyphs.every((glyph) => glyph.x >= COLUMN_COUNT * CELL_SIZE_PX)).toBe(true);
  });

  it('draws one still frame and never animates under reduced motion', () => {
    const { canvas, drawn } = createRecordingCanvas();
    rain = attachMatrixRain(canvas, { reducedMotion: true, random: () => 0 });
    const stillFrameGlyphs = drawn.length;

    vi.advanceTimersByTime(1000);

    expect(stillFrameGlyphs).toBe(COLUMN_COUNT * ROW_COUNT);
    expect(drawn).toHaveLength(stillFrameGlyphs);
  });

  it('stops drawing once destroyed', () => {
    const { canvas, drawn } = createRecordingCanvas();
    rain = attachMatrixRain(canvas, { reducedMotion: false, random: () => 0 });
    vi.advanceTimersByTime(200);
    rain.destroy();
    const drawnBeforeDestroy = drawn.length;

    vi.advanceTimersByTime(1000);

    expect(drawnBeforeDestroy).toBeGreaterThan(0);
    expect(drawn).toHaveLength(drawnBeforeDestroy);
  });

  it('does nothing when the canvas has no 2D context', () => {
    const canvas = document.createElement('canvas');
    vi.spyOn(canvas, 'getContext').mockReturnValue(null);

    expect(() => attachMatrixRain(canvas, { reducedMotion: false }).destroy()).not.toThrow();
  });
});
