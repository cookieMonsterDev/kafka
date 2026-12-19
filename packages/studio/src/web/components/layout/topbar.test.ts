import { describe, expect, it } from 'vitest';
import { getPageInfo } from './topbar';

describe('getPageInfo', () => {
  it('titles a topic or group detail page with its decoded name', () => {
    expect(getPageInfo('/topics/orders.json').title).toBe('orders.json');
    expect(getPageInfo('/groups/team%2Fbilling').title).toBe('team/billing');
    expect(getPageInfo('/streams-groups/word-count').title).toBe('word-count');
  });

  it('gives a path deeper than one name no title, so the not-found page owns the heading', () => {
    expect(getPageInfo('/topics/orders/extra')).toEqual({ title: null, crumbs: [] });
    expect(getPageInfo('/groups/billing/extra')).toEqual({ title: null, crumbs: [] });
  });

  it('titles /terminal as Terminal so the breadcrumb matches the sidebar and terminal header', () => {
    expect(getPageInfo('/terminal')).toEqual({ title: 'Terminal', crumbs: [{ label: 'Terminal' }] });
  });

  it('titles /security as Security & quotas to match the sidebar', () => {
    expect(getPageInfo('/security')).toEqual({ title: 'Security & quotas', crumbs: [{ label: 'Security & quotas' }] });
  });
});
