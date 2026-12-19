import { useMutation, useQueryClient } from '@tanstack/react-query';
import { apiGet, apiSend, clusterQueryKey } from './api';

export interface ProfilesResponse {
  readonly active: string | null;
  readonly profiles: Readonly<Record<string, unknown>>;
}

export const profilesQueryKey = ['profiles'] as const;
export const fetchProfiles = (): Promise<ProfilesResponse> => apiGet<ProfilesResponse>('/api/profiles');

const setActiveProfile = (profile: string | null): Promise<ProfilesResponse> =>
  apiSend<ProfilesResponse>('POST', '/api/profiles/active', { profile });

/** Switches the profile the server connects with; `null` is the direct connection. Shared by the sidebar switcher and the command palette. */
export function useSetActiveProfile() {
  const queryClient = useQueryClient();
  return useMutation({
    mutationFn: setActiveProfile,
    onSuccess: (result) => {
      queryClient.setQueryData(profilesQueryKey, result);
      void queryClient.invalidateQueries({ queryKey: clusterQueryKey });
    },
  });
}
