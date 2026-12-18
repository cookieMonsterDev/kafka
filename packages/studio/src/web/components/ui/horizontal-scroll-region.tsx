import { useEffect, useRef, type ReactNode, type RefObject } from 'react';
import { cn } from '../../lib/utils';

export type ScrollFadeSurface = 'card' | 'background';

export interface HorizontalScrollRegionProps {
  /** Accessible name for the keyboard-scrollable region (`role="region"`). */
  readonly label: string;
  readonly children: ReactNode;
  /** Surface color that the edge fade cues blend into. Defaults to `'card'`. */
  readonly surface?: ScrollFadeSurface;
  /** Classes on the outer positioning wrapper (e.g. margin, rounded border). */
  readonly className?: string;
  /** Classes on the inner scrollable viewport (e.g. `max-h-112 overflow-auto`). */
  readonly viewportClassName?: string;
  /** Optional ref owned by the caller (e.g. for a virtualizer's `getScrollElement`). */
  readonly viewportRef?: RefObject<HTMLDivElement | null>;
}

function syncScrollFade(element: HTMLElement): void {
  const left = element.scrollLeft > 1 ? 'true' : 'false';
  const right = element.scrollLeft + element.clientWidth < element.scrollWidth - 1 ? 'true' : 'false';
  if (element.dataset.scrollFadeLeft !== left) element.dataset.scrollFadeLeft = left;
  if (element.dataset.scrollFadeRight !== right) element.dataset.scrollFadeRight = right;
}

/**
 * Keyboard-focusable horizontal scroll container that adds subtle left/right edge fade cues
 * whenever its content overflows horizontally, so clipped table columns stay discoverable.
 */
export function HorizontalScrollRegion({
  label,
  children,
  surface = 'card',
  className,
  viewportClassName,
  viewportRef,
}: HorizontalScrollRegionProps) {
  const internalRef = useRef<HTMLDivElement>(null);
  const scrollRef = viewportRef ?? internalRef;

  useEffect(() => {
    const element = scrollRef.current;
    if (element === null) return;
    const sync = () => syncScrollFade(element);
    sync();

    if (typeof ResizeObserver === 'function') {
      const observer = new ResizeObserver(sync);
      observer.observe(element);
      if (element.firstElementChild !== null) observer.observe(element.firstElementChild);
      return () => observer.disconnect();
    }

    window.addEventListener('resize', sync);
    return () => window.removeEventListener('resize', sync);
  }, [scrollRef]);

  const color = surface === 'background' ? 'var(--background)' : 'var(--card)';

  return (
    <div className={cn('relative min-w-0', className)}>
      <div
        ref={scrollRef}
        tabIndex={0}
        role="region"
        aria-label={label}
        onScroll={(event) => syncScrollFade(event.currentTarget)}
        data-scroll-fade-left="false"
        data-scroll-fade-right="false"
        className={cn(
          'peer overflow-x-auto focus-visible:outline-2 focus-visible:-outline-offset-2 focus-visible:outline-ring',
          viewportClassName,
        )}
      >
        {children}
      </div>
      <div
        aria-hidden="true"
        style={{ background: `linear-gradient(to right, ${color}, transparent)` }}
        className="pointer-events-none absolute top-0 bottom-2 left-0 z-20 w-8 opacity-0 transition-opacity duration-150 peer-data-[scroll-fade-left=true]:opacity-100 motion-reduce:transition-none"
      />
      <div
        aria-hidden="true"
        style={{ background: `linear-gradient(to left, ${color}, transparent)` }}
        className="pointer-events-none absolute top-0 right-0 bottom-2 z-20 w-8 opacity-0 transition-opacity duration-150 peer-data-[scroll-fade-right=true]:opacity-100 motion-reduce:transition-none"
      />
    </div>
  );
}
