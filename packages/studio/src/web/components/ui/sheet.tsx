import * as React from 'react';
import { X } from 'lucide-react';
import { Dialog as SheetPrimitive } from 'radix-ui';

import { cn } from '../../lib/utils';
import { SCRIM_MOTION } from './overlay-motion';
import { useReturnFocus } from './return-focus';

const Sheet = SheetPrimitive.Root;
const SheetTrigger = SheetPrimitive.Trigger;
const SheetClose = SheetPrimitive.Close;
const SheetPortal = SheetPrimitive.Portal;

function SheetOverlay({ className, ...props }: React.ComponentProps<typeof SheetPrimitive.Overlay>) {
  return (
    <SheetPrimitive.Overlay
      data-slot="sheet-overlay"
      className={cn('fixed inset-0 z-50 bg-scrim', SCRIM_MOTION, className)}
      {...props}
    />
  );
}

const SHEET_SIDE_CLASSNAME = {
  left: 'inset-y-0 left-0 h-full w-full max-w-xs border-r starting:-translate-x-full data-closed:slide-out-to-left',
  right: 'inset-y-0 right-0 h-full w-full max-w-xs border-l starting:translate-x-full data-closed:slide-out-to-right',
  top: 'inset-x-0 top-0 h-auto max-h-[80dvh] border-b starting:-translate-y-full data-closed:slide-out-to-top',
  bottom: 'inset-x-0 bottom-0 h-auto max-h-[80dvh] border-t starting:translate-y-full data-closed:slide-out-to-bottom',
} as const;

type SheetSide = keyof typeof SHEET_SIDE_CLASSNAME;

function SheetContent({
  className,
  children,
  side = 'right',
  showClose = true,
  onCloseAutoFocus,
  ...props
}: React.ComponentProps<typeof SheetPrimitive.Content> & { side?: SheetSide; showClose?: boolean }) {
  const returnFocus = useReturnFocus(onCloseAutoFocus);
  return (
    <SheetPortal>
      <SheetOverlay />
      <SheetPrimitive.Content
        data-slot="sheet-content"
        className={cn(
          'fixed z-50 flex flex-col gap-4 overscroll-contain border-border bg-card p-4 text-card-foreground shadow-lg outline-none',
          'transition-[translate] duration-300 ease-drawer data-closed:animate-out data-closed:duration-200',
          SHEET_SIDE_CLASSNAME[side],
          className,
        )}
        onCloseAutoFocus={returnFocus.onCloseAutoFocus}
        {...props}
      >
        {returnFocus.captureOpener}
        {children}
        {showClose && (
          <SheetPrimitive.Close
            className="absolute top-2.5 right-2.5 flex size-11 items-center justify-center rounded-lg text-muted-foreground hover:text-foreground focus-visible:outline-2 focus-visible:outline-offset-2 focus-visible:outline-ring"
            aria-label="Close"
          >
            <X className="size-4" aria-hidden="true" />
          </SheetPrimitive.Close>
        )}
      </SheetPrimitive.Content>
    </SheetPortal>
  );
}

function SheetHeader({ className, ...props }: React.ComponentProps<'div'>) {
  return <div data-slot="sheet-header" className={cn('flex flex-col gap-1.5', className)} {...props} />;
}

function SheetTitle({ className, ...props }: React.ComponentProps<typeof SheetPrimitive.Title>) {
  return <SheetPrimitive.Title data-slot="sheet-title" className={cn('text-sm font-semibold', className)} {...props} />;
}

function SheetDescription({ className, ...props }: React.ComponentProps<typeof SheetPrimitive.Description>) {
  return (
    <SheetPrimitive.Description
      data-slot="sheet-description"
      className={cn('text-sm text-muted-foreground', className)}
      {...props}
    />
  );
}

export { Sheet, SheetClose, SheetContent, SheetDescription, SheetHeader, SheetOverlay, SheetTitle, SheetTrigger };
