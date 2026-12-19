/**
 * Shared enter and exit motion for overlays. Entering is a transition from `@starting-style`, so it
 * can be cut short without a jump. Leaving is a short keyframe animation, because Radix keeps
 * closed content mounted only while an animation runs, not a transition. `app.css` collapses both
 * under `prefers-reduced-motion`.
 */

/** The dimmed backdrop behind a modal. */
export const SCRIM_MOTION =
  'transition-opacity duration-200 ease-out starting:opacity-0 data-closed:animate-out data-closed:fade-out-0 data-closed:duration-150';

/** Content that grows out of its anchor or the screen centre: dialogs, popovers, menus. */
export const POP_MOTION =
  'transition-[opacity,scale] duration-200 ease-out starting:scale-95 starting:opacity-0 data-closed:animate-out data-closed:fade-out-0 data-closed:zoom-out-95 data-closed:duration-150';
