import { useId } from 'react';
import { Server, TriangleAlert } from 'lucide-react';
import { Select as SelectPrimitive } from 'radix-ui';
import { useMutation, useQuery, useQueryClient } from '@tanstack/react-query';
import { Button } from '../ui/button';
import { Select, SelectContent, SelectItem, SelectTrigger, SelectValue } from '../ui/select';
import { Tooltip, TooltipContent, TooltipTrigger } from '../ui/tooltip';
import { apiSend, clusterQueryKey } from '../../lib/api';
import { fetchProfiles, profilesQueryKey, type ProfilesResponse } from '../../lib/profiles-api';
import { errorMessage } from '../../lib/error-message';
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
  const errorId = useId();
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

  // The mutation cache also raises a toast, but the switcher keeps showing the old profile after a
  // failure, so the reason has to stay next to it until the next attempt.
  const switchError = mutation.isError
    ? `Could not switch profile: ${errorMessage(mutation.error) ?? 'request failed'}`
    : undefined;
  const describedBy = switchError !== undefined ? errorId : undefined;
  // The collapsed rail has no room for text: there the message is announced, and shown in the tooltip.
  const errorAlert = switchError !== undefined && (
    <p
      id={errorId}
      role="alert"
      className={collapsed ? 'sr-only' : 'mt-1.5 px-3 text-sm wrap-break-word text-destructive'}
    >
      {switchError}
    </p>
  );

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
                aria-describedby={describedBy}
                className={cn('relative h-10 w-full text-muted-foreground', className)}
              >
                <Server className="size-[18px]" aria-hidden="true" />
                {switchError !== undefined && (
                  <TriangleAlert className="absolute top-1 right-1 size-3.5 text-destructive" aria-hidden="true" />
                )}
              </Button>
            </SelectPrimitive.Trigger>
          </TooltipTrigger>
          <TooltipContent side="right">
            Environment: {activeLabel}
            {switchError !== undefined && <span className="block text-destructive">{switchError}</span>}
          </TooltipContent>
        </Tooltip>
        {errorAlert}
        <SelectContent position="popper" side="right" align="start">
          {options}
        </SelectContent>
      </Select>
    );
  }

  return (
    <div className={className}>
      <p className="px-3 pb-1.5 text-[0.6875rem] font-medium tracking-widest text-muted-foreground uppercase">
        Environment
      </p>
      <Select value={selectedValue} disabled={mutation.isPending} onValueChange={selectProfile}>
        {/* Radix's `Select.Value` drops `className`, so the value span is stretched from the trigger;
            without it the trigger's `justify-between` centres the label between the dot and chevron. */}
        <SelectTrigger
          aria-label="Active connection profile"
          aria-describedby={describedBy}
          className="h-10 w-full gap-2 rounded-lg *:data-[slot=select-value]:min-w-0 *:data-[slot=select-value]:flex-1"
        >
          <span aria-hidden="true" className="size-2 shrink-0 rounded-full bg-primary" />
          <SelectValue />
        </SelectTrigger>
        <SelectContent>{options}</SelectContent>
      </Select>
      {errorAlert}
    </div>
  );
}
