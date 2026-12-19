import type { ReactNode } from 'react';
import { cn } from '../../lib/utils';

interface PageLayoutProps {
  /** Control row directly under the top bar — filters, view switchers, page-level actions. */
  readonly toolbar?: ReactNode;
  /**
   * Page-local detail rail. Beside the content on `xl`, stacked underneath below it — the rail is
   * never the only place a piece of information lives.
   */
  readonly rail?: ReactNode;
  readonly railLabel?: string;
  /** Lets the content stretch to the canvas height on `xl` (a board, a map) instead of sizing to its own content. */
  readonly fill?: boolean;
  readonly children: ReactNode;
}

/**
 * The work canvas: optional toolbar, scrolling content, optional detail rail. Routes compose
 * this instead of re-deriving the grid, so the three-column shape stays consistent.
 */
export function PageLayout({ toolbar, rail, railLabel, fill = false, children }: PageLayoutProps) {
  return (
    <div className="flex min-h-0 min-w-0 flex-1 flex-col">
      {toolbar !== undefined && (
        <div className="flex min-h-14 shrink-0 flex-wrap items-center justify-between border-b gap-3 p-4 lg:px-6">
          {toolbar}
        </div>
      )}
      <div className="flex min-h-0 min-w-0 flex-1 flex-col overflow-y-auto scrollbar-gutter-stable xl:flex-row xl:overflow-hidden">
        <div
          className={cn(
            'min-w-0 shrink-0 overflow-y-auto p-4 max-xl:overflow-y-visible lg:p-6 xl:flex-1 xl:shrink xl:scrollbar-gutter-stable',
            fill && 'xl:flex xl:flex-col',
          )}
        >
          <div className={cn('mx-auto w-full max-w-[110rem]', fill && 'xl:flex xl:min-h-0 xl:flex-1 xl:flex-col')}>
            {children}
          </div>
        </div>
        {rail !== undefined && (
          <aside
            aria-label={railLabel ?? 'Details'}
            className="flex shrink-0 flex-col gap-4 overflow-y-auto px-4 pt-2 pb-4 max-xl:overflow-y-visible lg:px-6 lg:pt-0 lg:pb-6 xl:w-80 xl:bg-sidebar xl:p-4 xl:scrollbar-gutter-stable"
          >
            {rail}
          </aside>
        )}
      </div>
    </div>
  );
}
