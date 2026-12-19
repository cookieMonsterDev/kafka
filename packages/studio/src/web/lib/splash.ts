/**
 * Removes the splash markup that `web/index.html` paints before the bundle loads.
 *
 * The dismissal is tied to the app actually mounting rather than a fixed timer, so the splash covers
 * only the real wait. Keep `FADE_MS` in step with the splash's `transition` in `web/index.html`.
 */
const FADE_MS = 180;

export function dismissSplash(): void {
  const splash = document.getElementById('studio-splash');
  if (splash === null) return;

  if (window.matchMedia('(prefers-reduced-motion: reduce)').matches) {
    splash.remove();
    return;
  }
  splash.setAttribute('data-leaving', '');
  // Removed on a timer rather than `transitionend`, which never fires if the element is hidden (a
  // background tab) and would leave the overlay stuck over the app.
  window.setTimeout(() => {
    splash.remove();
  }, FADE_MS);
}
