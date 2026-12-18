import { readFileSync } from 'node:fs';
import { describe, expect, it } from 'vitest';

describe('theme.css', () => {
  it('declares @property --scrollbar-alpha as non-inherited to avoid descendant style recalculation', () => {
    const css = readFileSync(new URL('../src/web/styles/theme.css', import.meta.url), 'utf8');
    const block = /@property\s+--scrollbar-alpha\s*\{([^}]*)\}/.exec(css)?.[1];
    expect(block).toBeDefined();
    expect(block).toMatch(/\binherits:\s*false;/);
  });
});
