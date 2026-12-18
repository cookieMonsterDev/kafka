import { Inbox, Play, SearchX, Send } from 'lucide-react';
import { Link } from '@tanstack/react-router';
import type { MessagesMode } from '../../routes/messages';
import { Button } from '../ui/button';
import { EmptyState } from '../ui/empty-state';
import type { MessagesFrom } from './filters';

export interface MessagesEmptyStateProps {
  readonly topic: string;
  readonly mode: MessagesMode;
  readonly from: MessagesFrom;
  readonly partition: number | null;
  readonly search: string;
  readonly totalMessages: number;
  readonly onClearFilter: () => void;
  readonly onLoadFromEarliest: () => void;
  readonly onSwitchToLive: () => void;
}

/** Context-aware empty state for the messages table, offering direct recovery actions for whichever condition produced zero rows. */
export function MessagesEmptyState({
  topic,
  mode,
  from,
  partition,
  search,
  totalMessages,
  onClearFilter,
  onLoadFromEarliest,
  onSwitchToLive,
}: MessagesEmptyStateProps) {
  const hasSearch = search.trim() !== '';

  if (hasSearch && totalMessages > 0) {
    const noun = totalMessages === 1 ? 'message' : 'messages';
    const loadedVerb = mode === 'live' ? 'received' : 'loaded';
    return (
      <EmptyState
        icon={SearchX}
        title={`No messages match “${search}”`}
        description={`None of the ${String(totalMessages)} ${loadedVerb} ${noun} matched this filter.`}
        action={
          <Button type="button" variant="outline" size="sm" onClick={onClearFilter}>
            Clear filter
          </Button>
        }
      />
    );
  }

  if (mode === 'live') {
    return (
      <EmptyState
        icon={Inbox}
        title="Waiting for messages…"
        description="New messages produced to this topic will appear here."
        action={
          <div className="flex flex-wrap items-center justify-center gap-2">
            {hasSearch && (
              <Button type="button" variant="outline" size="sm" onClick={onClearFilter}>
                Clear filter
              </Button>
            )}
            <Button asChild variant="outline" size="sm">
              <Link to="/producer" search={{ topic }}>
                <Send className="size-4" aria-hidden="true" />
                Produce a message
              </Link>
            </Button>
          </div>
        }
      />
    );
  }

  const description =
    partition !== null ? `Partition ${String(partition)} has no messages yet.` : 'This topic has no messages yet.';

  return (
    <EmptyState
      icon={Inbox}
      title="No messages found"
      description={description}
      action={
        <div className="flex flex-wrap items-center justify-center gap-2">
          {hasSearch && (
            <Button type="button" variant="outline" size="sm" onClick={onClearFilter}>
              Clear filter
            </Button>
          )}
          {from !== 'earliest' && (
            <Button type="button" variant="outline" size="sm" onClick={onLoadFromEarliest}>
              Load from earliest
            </Button>
          )}
          <Button type="button" variant="outline" size="sm" onClick={onSwitchToLive}>
            <Play className="size-4" aria-hidden="true" />
            Switch to Live
          </Button>
          <Button asChild variant="outline" size="sm">
            <Link to="/producer" search={{ topic }}>
              <Send className="size-4" aria-hidden="true" />
              Produce a message
            </Link>
          </Button>
        </div>
      }
    />
  );
}
