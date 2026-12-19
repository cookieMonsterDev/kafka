import { createElement } from 'react';
import { renderToStaticMarkup } from 'react-dom/server';
import { describe, expect, it } from 'vitest';
import {
  DataTable,
  DataTableBody,
  DataTableCell,
  DataTableHead,
  DataTableHeader,
  DataTableHeaderRow,
  DataTableRow,
} from './data-table';

describe('DataTable primitives', () => {
  it('renders bordered header/body structure with right-aligned tabular-nums for numeric columns', () => {
    const html = renderToStaticMarkup(
      createElement(
        DataTable,
        null,
        createElement(
          DataTableHeader,
          null,
          createElement(
            DataTableHeaderRow,
            null,
            createElement(DataTableHead, null, 'Topic'),
            createElement(DataTableHead, { numeric: true }, 'Lag'),
          ),
        ),
        createElement(
          DataTableBody,
          null,
          createElement(
            DataTableRow,
            null,
            createElement(DataTableCell, null, 'orders'),
            createElement(DataTableCell, { numeric: true }, '42'),
          ),
        ),
      ),
    );

    expect(html).toContain('border-b border-border');
    expect(html).toMatch(/<th[^>]*scope="col"[^>]*class="[^"]*text-right[^"]*"[^>]*>Lag<\/th>/);
    expect(html).toMatch(/<td[^>]*class="[^"]*text-right[^"]*tabular-nums[^"]*"[^>]*>42<\/td>/);
    expect(html).toMatch(/<th[^>]*scope="col"[^>]*>Topic<\/th>/);
  });
});
