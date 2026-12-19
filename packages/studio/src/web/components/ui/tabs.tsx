import * as React from 'react';
import { cva, type VariantProps } from 'class-variance-authority';
import { Tabs as TabsPrimitive } from 'radix-ui';

import { cn } from '../../lib/utils';

type TabsSize = 'default' | 'sm';

const TabsSizeContext = React.createContext<TabsSize>('default');

const tabsListVariants = cva(
  'inline-flex flex-wrap items-center gap-1 rounded-lg border border-border-strong/45 bg-muted/40 text-muted-foreground',
  {
    variants: {
      size: {
        default: 'min-h-9 pointer-coarse:min-h-11 p-[3px]',
        sm: 'min-h-8 p-[3px]',
      },
    },
    defaultVariants: {
      size: 'default',
    },
  },
);

const tabsTriggerVariants = cva(
  "inline-flex items-center justify-center gap-1.5 rounded-md font-medium whitespace-nowrap text-muted-foreground transition-colors select-none hover:text-foreground focus-visible:outline-2 focus-visible:outline-offset-2 focus-visible:outline-ring disabled:pointer-events-none disabled:opacity-50 data-[state=active]:bg-accent data-[state=active]:text-accent-foreground [&_svg]:pointer-events-none [&_svg]:shrink-0 [&_svg:not([class*='size-'])]:size-3.5",
  {
    variants: {
      size: {
        default: 'h-7 pointer-coarse:min-h-9 px-3 text-sm',
        sm: 'h-6 px-2.5 text-sm',
      },
    },
    defaultVariants: {
      size: 'default',
    },
  },
);

function Tabs({ className, ...props }: React.ComponentProps<typeof TabsPrimitive.Root>) {
  return <TabsPrimitive.Root data-slot="tabs" className={cn('flex flex-col', className)} {...props} />;
}

function TabsList({
  className,
  size = 'default',
  ...props
}: React.ComponentProps<typeof TabsPrimitive.List> & VariantProps<typeof tabsListVariants>) {
  const resolvedSize: TabsSize = size ?? 'default';
  return (
    <TabsSizeContext.Provider value={resolvedSize}>
      <TabsPrimitive.List
        data-slot="tabs-list"
        data-size={resolvedSize}
        className={cn(tabsListVariants({ size: resolvedSize, className }))}
        {...props}
      />
    </TabsSizeContext.Provider>
  );
}

function TabsTrigger({
  className,
  size,
  ...props
}: React.ComponentProps<typeof TabsPrimitive.Trigger> & VariantProps<typeof tabsTriggerVariants>) {
  const contextSize = React.useContext(TabsSizeContext);
  const resolvedSize: TabsSize = size ?? contextSize;
  return (
    <TabsPrimitive.Trigger
      data-slot="tabs-trigger"
      data-size={resolvedSize}
      className={cn(tabsTriggerVariants({ size: resolvedSize, className }))}
      {...props}
    />
  );
}

function TabsContent({ className, ...props }: React.ComponentProps<typeof TabsPrimitive.Content>) {
  return (
    <TabsPrimitive.Content
      data-slot="tabs-content"
      className={cn(
        'outline-none focus-visible:outline-2 focus-visible:outline-offset-2 focus-visible:outline-ring data-[state=inactive]:hidden',
        className,
      )}
      {...props}
    />
  );
}

export { Tabs, TabsContent, TabsList, tabsListVariants, TabsTrigger, tabsTriggerVariants };
