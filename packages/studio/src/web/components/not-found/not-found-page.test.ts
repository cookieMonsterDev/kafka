// @vitest-environment happy-dom
import { createElement } from 'react';
import { cleanup, render, screen } from '@testing-library/react';
import { createMemoryHistory, createRootRoute, createRouter, RouterProvider } from '@tanstack/react-router';
import { afterEach, describe, expect, it } from 'vitest';
import { NotFoundPage } from './not-found-page';

afterEach(() => cleanup());

function renderAt(pathname: string) {
  const router = createRouter({
    routeTree: createRootRoute({ notFoundComponent: NotFoundPage }),
    history: createMemoryHistory({ initialEntries: [pathname] }),
  });
  // The app registers its own route tree; this one-route router only needs to render the page.
  return render(createElement(RouterProvider, { router } as unknown as Parameters<typeof RouterProvider>[0]));
}

describe('NotFoundPage', () => {
  it('names the missing path and links back to the cluster overview', async () => {
    const { container } = renderAt('/no-such-page');

    expect(await screen.findByRole('heading', { level: 1, name: 'Page not found' })).toBeTruthy();
    expect(screen.getByText('/no-such-page').tagName).toBe('CODE');
    expect(screen.getByRole('link', { name: 'Back to the cluster overview' }).getAttribute('href')).toBe('/');
    expect(container.querySelector('canvas')?.getAttribute('aria-hidden')).toBe('true');
  });
});
