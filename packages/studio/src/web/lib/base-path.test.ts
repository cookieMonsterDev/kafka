import { afterEach, describe, expect, it, vi } from 'vitest';
import { apiUrl, assetUrl, getBasePath } from './base-path';

afterEach(() => {
  vi.unstubAllGlobals();
});

function stubMeta(content: string | null): void {
  vi.stubGlobal('document', {
    querySelector: (selector: string) => {
      if (selector !== 'meta[name="studio-base-path"]' || content === null) return null;
      return { getAttribute: (name: string) => (name === 'content' ? content : null) };
    },
  });
}

describe('base-path helpers', () => {
  it('returns empty base path when no meta tag is present', () => {
    expect(getBasePath()).toBe('');
    expect(apiUrl('/api/health')).toBe('/api/health');
  });

  it('normalizes the injected studio-base-path meta value and prefixes API and asset paths', () => {
    stubMeta('/kafka/');
    expect(getBasePath()).toBe('/kafka');
    expect(apiUrl('/api/topics')).toBe('/kafka/api/topics');
    expect(assetUrl('/logo-mark.svg')).toBe('/kafka/logo-mark.svg');
  });

  it('handles root base path injected by the server', () => {
    stubMeta('');
    expect(getBasePath()).toBe('');
    expect(apiUrl('/api/health')).toBe('/api/health');
    expect(assetUrl('/logo-mark.svg')).toBe('/logo-mark.svg');
  });
});
