// @vitest-environment happy-dom
import { createMemoryHistory } from '@tanstack/react-router';
import { describe, expect, it } from 'vitest';
import { createStudioRouter } from './router';

describe('createStudioRouter', () => {
  it('redirects the legacy /settings path to /security', async () => {
    const router = createStudioRouter(createMemoryHistory({ initialEntries: ['/settings'] }));
    await router.load();
    expect(router.state.location.pathname).toBe('/security');
  });
});
