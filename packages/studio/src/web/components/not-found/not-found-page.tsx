import { useEffect, useRef } from 'react';
import { Link, useLocation } from '@tanstack/react-router';
import { usePrefersReducedMotion } from '../../lib/use-prefers-reduced-motion';
import { Button } from '../ui/button';
import { attachMatrixRain } from './matrix-rain';

/** Shown for any URL no route matches, over a decorative glyph rain. */
export function NotFoundPage() {
  const pathname = useLocation({ select: (location) => location.pathname });
  const reducedMotion = usePrefersReducedMotion();
  const canvasRef = useRef<HTMLCanvasElement>(null);

  useEffect(() => {
    const canvas = canvasRef.current;
    if (canvas === null) return;
    const rain = attachMatrixRain(canvas, { reducedMotion });
    return () => rain.destroy();
  }, [reducedMotion]);

  return (
    <section
      aria-labelledby="not-found-title"
      className="relative isolate flex min-h-0 flex-1 items-center justify-center overflow-hidden p-6"
    >
      <canvas
        ref={canvasRef}
        aria-hidden="true"
        className="pointer-events-none absolute inset-0 -z-10 size-full text-primary opacity-40 mask-[radial-gradient(ellipse_at_center,transparent_10%,black_75%)]"
      />
      <div className="flex max-w-md flex-col items-center gap-3 rounded-xl border border-border bg-background/85 px-8 py-10 text-center shadow-lg backdrop-blur-sm">
        <p aria-hidden="true" className="font-mono text-6xl font-semibold tracking-tight text-primary">
          404
        </p>
        <h1 id="not-found-title" className="text-xl font-semibold">
          Page not found
        </h1>
        <p className="text-sm text-muted-foreground">
          Nothing in the studio lives at{' '}
          <code translate="no" className="rounded bg-muted px-1.5 py-0.5 font-mono break-all text-foreground">
            {pathname}
          </code>
        </p>
        <Button asChild size="lg" className="mt-2">
          <Link to="/">Back to the cluster overview</Link>
        </Button>
      </div>
    </section>
  );
}
