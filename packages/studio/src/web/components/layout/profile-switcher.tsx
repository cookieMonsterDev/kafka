import { Server } from 'lucide-react';
import { Select as SelectPrimitive } from 'radix-ui';
import { useMutation, useQuery, useQueryClient } from '@tanstack/react-query';
import { Button } from '../ui/button';
import { Select, SelectContent, SelectItem, SelectTrigger, SelectValue } from '../ui/select';
import { Tooltip, TooltipContent, TooltipTrigger } from '../ui/tooltip';
import { apiSend, clusterQueryKey } from '../../lib/api';
import { fetchProfiles, profilesQueryKey, type ProfilesResponse } from '../../lib/profiles-api';
import { cn } from '../../lib/utils';

const setActiveProfile = (profile: string | null): Promise<ProfilesResponse> =>
  apiSend<ProfilesResponse>('POST', '/api/profiles/active', { profile });

/** `Select` values must be non-empty strings, so "no profile" needs a sentinel of its own. */
const DIRECT_CONNECTION = '__direct__';

export interface ProfileSwitcherProps {
  /** Icon-only sidebar rail: the trigger shrinks to an icon button that opens the same list beside the rail. */
  readonly collapsed?: boolean;
  readonly className?: string;
}

/**
 * Lists the profiles configured under `cli.profiles` and lets the operator switch which one the
 * server connects with. Renders nothing when no profiles are configured — there's nothing to
 * switch between yet.
 */
export function ProfileSwitcher({ collapsed = false, className }: ProfileSwitcherProps) {
  const queryClient = useQueryClient();
  const { data } = useQuery({ queryKey: profilesQueryKey, queryFn: fetchProfiles });
  const mutation = useMutation({
    mutationFn: setActiveProfile,
    onSuccess: (result) => {
      queryClient.setQueryData(profilesQueryKey, result);
      void queryClient.invalidateQueries({ queryKey: clusterQueryKey });
    },
  });

  const names = data ? Object.keys(data.profiles) : [];
  if (names.length === 0) return null;

  const activeLabel = data?.active ?? 'Direct connection';
  const selectedValue = data?.active ?? DIRECT_CONNECTION;
  const options = (
    <>
      <SelectItem value={DIRECT_CONNECTION}>Direct connection</SelectItem>
      {names.map((name) => (
        <SelectItem key={name} value={name}>
          {name}
        </SelectItem>
      ))}
    </>
  );

  function selectProfile(value: string): void {
    mutation.mutate(value === DIRECT_CONNECTION ? null : value);
  }

  if (collapsed) {
    return (
      <Select value={selectedValue} disabled={mutation.isPending} onValueChange={selectProfile}>
        <Tooltip>
          <TooltipTrigger asChild>
            <SelectPrimitive.Trigger asChild>
              <Button
                type="button"
                variant="ghost"
                aria-label={`Environment: ${activeLabel}`}
                className={cn('h-10 w-full text-muted-foreground', className)}
              >
                <Server className="size-[18px]" aria-hidden="true" />
              </Button>
            </SelectPrimitive.Trigger>
          </TooltipTrigger>
          <TooltipContent side="right">Environment: {activeLabel}</TooltipContent>
        </Tooltip>
        <SelectContent position="popper" side="right" align="start">
          {options}
        </SelectContent>
      </Select>
    );
  }

  return (
    <div className={className}>
      <p className="px-3 pb-1.5 text-[0.6875rem] font-medium tracking-[0.1em] text-muted-foreground uppercase">
        Environment
      </p>
      <Select value={selectedValue} disabled={mutation.isPending} onValueChange={selectProfile}>
        {/* Radix's `Select.Value` drops `className`, so the value span is stretched from the trigger;
            without it the trigger's `justify-between` centres the label between the dot and chevron. */}
        <SelectTrigger
          aria-label="Active connection profile"
          className="h-10 w-full gap-2 rounded-lg *:data-[slot=select-value]:min-w-0 *:data-[slot=select-value]:flex-1"
        >
          <span aria-hidden="true" className="size-2 shrink-0 rounded-full bg-primary" />
          <SelectValue />
        </SelectTrigger>
        <SelectContent>{options}</SelectContent>
      </Select>
    </div>
  );
}
