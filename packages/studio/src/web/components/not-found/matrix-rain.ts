/** Half-width katakana, digits, and hex: the classic rain, with characters that also read as offsets and keys. */
const GLYPHS = 'ｱｲｳｴｵｶｷｸｹｺｻｼｽｾｿﾀﾁﾂﾃﾄﾅﾆﾇﾈﾉﾊﾋﾌﾍﾎﾏﾐﾑﾒﾓﾔﾕﾖﾗﾘﾙﾚﾛﾜﾝ0123456789ABCDEF';
export const CELL_SIZE_PX = 16;
/** About 20 frames a second: fast enough to read as falling, slow enough to stay in the background. */
const FRAME_INTERVAL_MS = 50;
/** Alpha erased from every pixel each frame, so each glyph leaves a trail that fades out. */
const TRAIL_FADE_ALPHA = 0.08;
/** Chance per frame that a column that has reached the bottom starts over, so columns fall out of step. */
const RESTART_CHANCE = 0.025;
/** Share of cells that show a glyph in the still frame drawn under `prefers-reduced-motion`. */
const STILL_GLYPH_DENSITY = 0.12;
/** Still-frame glyphs get a random alpha in `[MIN, MIN + RANGE)`, so the frame keeps some depth. */
const STILL_GLYPH_MIN_ALPHA = 0.2;
const STILL_GLYPH_ALPHA_RANGE = 0.6;

export interface MatrixRainOptions {
  /** `prefers-reduced-motion`: draws one still frame and never starts the animation loop. */
  readonly reducedMotion: boolean;
  readonly random?: () => number;
}

export interface MatrixRainHandle {
  destroy(): void;
}

/**
 * Draws falling glyph columns into `canvas`, sized to its CSS box and redrawn on resize. Glyphs
 * take the canvas's computed `color`, so a text color class sets the theme. Runs its own
 * `requestAnimationFrame` loop outside React; the browser pauses it in background tabs.
 */
export function attachMatrixRain(canvas: HTMLCanvasElement, options: MatrixRainOptions): MatrixRainHandle {
  const context = canvas.getContext('2d');
  if (context === null) return { destroy() {} };

  const random = options.random ?? Math.random;
  /** Per column, the row its leading glyph is drawn at next; negative rows are still above the top edge. */
  let leadRowByColumn: number[] = [];
  let rowCount = 0;
  let frame = 0;
  let lastFrameAtMs = Number.NEGATIVE_INFINITY;
  // Holds the drawing while the canvas resizes. Made once and reused: a window drag can resize the
  // canvas every frame.
  const drawingCopy = document.createElement('canvas');
  const drawingCopyContext = drawingCopy.getContext('2d');

  const randomGlyph = (): string => GLYPHS.charAt(Math.floor(random() * GLYPHS.length));

  /** Draws still-frame glyphs in every cell outside the first `keptColumnCount` × `keptRowCount`, which already show theirs. */
  const drawStill = (keptColumnCount: number, keptRowCount: number): void => {
    for (let column = 0; column < leadRowByColumn.length; column++) {
      for (let row = 0; row < rowCount; row++) {
        if (column < keptColumnCount && row < keptRowCount) continue;
        if (random() >= STILL_GLYPH_DENSITY) continue;
        context.globalAlpha = STILL_GLYPH_MIN_ALPHA + random() * STILL_GLYPH_ALPHA_RANGE;
        context.fillText(randomGlyph(), column * CELL_SIZE_PX, row * CELL_SIZE_PX);
      }
    }
    context.globalAlpha = 1;
  };

  const drawStep = (): void => {
    // `destination-out` erases by the source alpha alone, so the glyph `fillStyle` can stay set.
    context.globalCompositeOperation = 'destination-out';
    context.globalAlpha = TRAIL_FADE_ALPHA;
    context.fillRect(0, 0, canvas.width, canvas.height);
    context.globalCompositeOperation = 'source-over';
    context.globalAlpha = 1;

    leadRowByColumn = leadRowByColumn.map((row, column) => {
      const isOnScreen = row >= 0 && row < rowCount;
      if (isOnScreen) context.fillText(randomGlyph(), column * CELL_SIZE_PX, row * CELL_SIZE_PX);
      const hasReachedBottom = row >= rowCount - 1;
      if (hasReachedBottom && random() < RESTART_CHANCE) return 0;
      return row + 1;
    });
  };

  /**
   * Copies the drawing into `drawingCopy`. False when there is nothing to keep: before the first
   * sizing, at zero size, or when the copy has no 2D context.
   */
  const copyDrawing = (): boolean => {
    if (drawingCopyContext === null || rowCount === 0 || canvas.width === 0 || canvas.height === 0) return false;
    drawingCopy.width = canvas.width;
    drawingCopy.height = canvas.height;
    drawingCopyContext.drawImage(canvas, 0, 0);
    return true;
  };

  const resize = ([entry]: readonly ResizeObserverEntry[]): void => {
    if (entry === undefined) return;
    const { width, height } = entry.contentRect;
    const previousColumnCount = leadRowByColumn.length;
    const previousRowCount = rowCount;

    // Assigning the size clears the canvas and resets the context state. The drawing is copied
    // first and drawn back pixel for pixel, before the transform, font, and color are set again.
    const hasDrawingCopy = copyDrawing();
    const pixelRatio = window.devicePixelRatio || 1;
    canvas.width = Math.round(width * pixelRatio);
    canvas.height = Math.round(height * pixelRatio);
    if (hasDrawingCopy) context.drawImage(drawingCopy, 0, 0);
    context.setTransform(pixelRatio, 0, 0, pixelRatio, 0, 0);
    context.font = `${String(CELL_SIZE_PX)}px ui-monospace, monospace`;
    context.textBaseline = 'top';
    context.fillStyle = getComputedStyle(canvas).color;

    rowCount = Math.ceil(height / CELL_SIZE_PX);
    // A column still falling on screen carries on where it was. A new column, or one waiting below
    // the old bottom edge, starts somewhere above the top edge, so the rain arrives staggered.
    leadRowByColumn = Array.from({ length: Math.ceil(width / CELL_SIZE_PX) }, (_, column) => {
      const leadRow = leadRowByColumn[column];
      const isStillFalling = leadRow !== undefined && leadRow < previousRowCount;
      return isStillFalling ? leadRow : -Math.floor(random() * rowCount);
    });
    if (!options.reducedMotion) return;
    if (hasDrawingCopy) drawStill(previousColumnCount, previousRowCount);
    else drawStill(0, 0);
  };

  const tick = (nowMs: number): void => {
    frame = requestAnimationFrame(tick);
    if (nowMs - lastFrameAtMs < FRAME_INTERVAL_MS) return;
    lastFrameAtMs = nowMs;
    drawStep();
  };

  // The observer reports the initial size as soon as it starts observing, which sets up the grid.
  const resizeObserver = new ResizeObserver(resize);
  resizeObserver.observe(canvas);
  if (!options.reducedMotion) frame = requestAnimationFrame(tick);

  return {
    destroy() {
      cancelAnimationFrame(frame);
      resizeObserver.disconnect();
    },
  };
}
