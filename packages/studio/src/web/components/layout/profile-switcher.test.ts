// @vitest-environment happy-dom
import { createElement } from 'react';
import { QueryClient, QueryClientProvider } from '@tanstack/react-query';
import { cleanup, render, screen } from '@testing-library/react';
import userEvent from '@testing-library/user-event';
import { afterEach, describe, expect, it, vi } from 'vitest';
import { profilesQueryKey, type ProfilesResponse } from '../../lib/profiles-api';
import { TooltipProvider } from '../ui/tooltip';
import { ProfileSwitcher } from './profile-switcher';

const profiles: ProfilesResponse = { active: 'local', profiles: { local: {}, staging: {} } };

function renderSwitcher(collapsed: boolean) {
  const queryClient = new QueryClient({ defaultOptions: { queries: { staleTime: Infinity } } });
  queryClient.setQueryData(profilesQueryKey, profiles);
  return render(
    createElement(
      QueryClientProvider,
      { client: queryClient },
      createElement(TooltipProvider, null, createElement(ProfileSwitcher, { collapsed })),
    ),
  );
}

afterEach(() => {
  cleanup();
  vi.unstubAllGlobals();
});

function failProfileSwitch(): void {
  vi.stubGlobal(
    'fetch',
    vi.fn(() => Promise.resolve(new Response('bad gateway', { status: 502 }))),
  );
}

describe('ProfileSwitcher', () => {
  it('opens the profile list from the collapsed sidebar rail', async () => {
    const user = userEvent.setup();
    renderSwitcher(true);

    await user.click(screen.getByRole('combobox', { name: 'Environment: local' }));

    expect(await screen.findByRole('option', { name: 'staging' })).toBeDefined();
    expect(screen.getByRole('option', { name: 'Direct connection' })).toBeDefined();
  });

  it.each([
    { collapsed: false, trigger: 'Active connection profile' },
    { collapsed: true, trigger: 'Environment: local' },
  ])('keeps a failed switch visible next to the switcher (collapsed: $collapsed)', async ({ collapsed, trigger }) => {
    failProfileSwitch();
    const user = userEvent.setup();
    renderSwitcher(collapsed);

    const button = screen.getByRole('combobox', { name: trigger });
    await user.click(button);
    await user.click(await screen.findByRole('option', { name: 'staging' }));

    const alert = await screen.findByRole('alert');
    expect(alert.textContent).toBe('Could not switch profile: POST /api/profiles/active failed with 502');
    // In the collapsed rail an open tooltip adds its own id to the list.
    expect(button.getAttribute('aria-describedby')?.split(' ')).toContain(alert.id);
  });
});
