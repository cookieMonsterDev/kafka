import * as React from 'react';
import { cva, type VariantProps } from 'class-variance-authority';

import { cn } from '../../lib/utils';

const inputVariants = cva(
  'flex w-full min-w-0 rounded-lg border border-input/50 bg-secondary/40 py-1 text-base transition-[color,border-color,box-shadow] selection:bg-primary selection:text-primary-foreground placeholder:text-muted-foreground hover:border-input/65 disabled:pointer-events-none disabled:cursor-not-allowed disabled:opacity-50 md:text-sm focus-visible:border-ring focus-visible:outline-2 focus-visible:outline-offset-2 focus-visible:outline-ring aria-invalid:border-destructive aria-invalid:ring-2 aria-invalid:ring-destructive',
  {
    variants: {
      size: {
        default: 'h-9 pointer-coarse:min-h-11 px-3',
        sm: 'h-8 px-2.5',
      },
    },
    defaultVariants: {
      size: 'default',
    },
  },
);

function Input({
  className,
  type,
  size = 'default',
  ...props
}: Omit<React.ComponentProps<'input'>, 'size'> & VariantProps<typeof inputVariants>) {
  return (
    <input
      type={type}
      data-slot="input"
      data-size={size}
      className={cn(inputVariants({ size, className }))}
      {...props}
    />
  );
}

export { Input, inputVariants };
