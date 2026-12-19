import * as React from 'react';
import { cn } from '../../lib/utils';

export function dataTableHeadClass(numeric = false, className?: string): string {
  return cn(
    'px-3 py-2 text-xs font-medium whitespace-nowrap text-muted-foreground',
    numeric && 'text-right',
    className,
  );
}

export function dataTableCellClass(numeric = false, className?: string): string {
  return cn('px-3 py-2', numeric && 'text-right whitespace-nowrap tabular-nums', className);
}

function DataTable({ className, ...props }: React.ComponentProps<'table'>) {
  return <table data-slot="data-table" className={cn('w-full border-collapse text-sm', className)} {...props} />;
}

function DataTableHeader({ className, ...props }: React.ComponentProps<'thead'>) {
  return <thead data-slot="data-table-header" className={cn(className)} {...props} />;
}

function DataTableBody({ className, ...props }: React.ComponentProps<'tbody'>) {
  return <tbody data-slot="data-table-body" className={cn(className)} {...props} />;
}

function DataTableFooter({ className, ...props }: React.ComponentProps<'tfoot'>) {
  return <tfoot data-slot="data-table-footer" className={cn(className)} {...props} />;
}

function DataTableHeaderRow({ className, ...props }: React.ComponentProps<'tr'>) {
  return (
    <tr
      data-slot="data-table-header-row"
      className={cn('border-b border-border text-left text-xs text-muted-foreground', className)}
      {...props}
    />
  );
}

function DataTableRow({ className, ...props }: React.ComponentProps<'tr'>) {
  return <tr data-slot="data-table-row" className={cn('border-b border-border last:border-0', className)} {...props} />;
}

function DataTableHead({
  className,
  numeric = false,
  scope = 'col',
  ...props
}: React.ComponentProps<'th'> & { readonly numeric?: boolean }) {
  return <th data-slot="data-table-head" scope={scope} className={dataTableHeadClass(numeric, className)} {...props} />;
}

function DataTableCell({
  className,
  numeric = false,
  ...props
}: React.ComponentProps<'td'> & { readonly numeric?: boolean }) {
  return <td data-slot="data-table-cell" className={dataTableCellClass(numeric, className)} {...props} />;
}

export {
  DataTable,
  DataTableBody,
  DataTableCell,
  DataTableFooter,
  DataTableHead,
  DataTableHeader,
  DataTableHeaderRow,
  DataTableRow,
};
