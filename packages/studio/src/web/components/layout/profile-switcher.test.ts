// @vitest-environment happy-dom
import { createElement } from 'react';
import { QueryClient, QueryClientProvider } from '@tanstack/react-query';
import { cleanup, render, screen } from '@testing-library/react';
import userEvent from '@testing-library/user-event';
import { afterEach, describe, expect, it } from 'vitest';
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

afterEach(() => cleanup());

describe('ProfileSwitcher', () => {
  it('opens the profile list from the collapsed sidebar rail', async () => {
    const user = userEvent.setup();
    renderSwitcher(true);

    await user.click(screen.getByRole('combobox', { name: 'Environment: local' }));

    expect(await screen.findByRole('option', { name: 'staging' })).toBeDefined();
    expect(screen.getByRole('option', { name: 'Direct connection' })).toBeDefined();
  });
});
