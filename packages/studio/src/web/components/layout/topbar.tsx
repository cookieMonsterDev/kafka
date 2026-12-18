import { useEffect, useSyncExternalStore } from 'react';
import { Menu, PanelLeft, RefreshCw, Terminal, User } from 'lucide-react';
import { useIsFetching, useQueryClient } from '@tanstack/react-query';
import { Link, useLocation } from '@tanstack/react-router';
import { getSessionSnapshot, subscribeToSession } from '../../lib/auth';
import { Button } from '../ui/button';
import { Separator } from '../ui/separator';
import { cn } from '../../lib/utils';
import { useAppShell } from './app-shell';
import { useTerminal } from '../terminal/terminal-context';
import { CommandPalette } from './command-palette';

interface Crumb {
  readonly label: string;
  readonly to?: '/topics' | '/messages' | '/groups';
}

/** Detail pages of the group kinds listed on `/groups`. */
const GROUP_DETAIL_PREFIXES = ['/groups/', '/streams-groups/'];

/**
 * The decoded path segment right after `prefix`, or `undefined` unless the path is exactly one
 * segment deeper. A deeper path matches no route, so the not-found page owns the heading there.
 * Router pathnames keep `/` inside a name encoded as `%2F`.
 */
function detailName(pathname: string, prefix: string): string | undefined {
  if (!pathname.startsWith(prefix)) return undefined;
  const segment = pathname.slice(prefix.length);
  if (segment === '' || segment.includes('/')) return undefined;
  return decodeURIComponent(segment);
}

/** `title: null` means no specific page — falls back to the bare app title, no third segment. */
export function getPageInfo(pathname: string): { readonly title: string | null; readonly crumbs: readonly Crumb[] } {
  if (pathname === '/') return { title: 'Overview', crumbs: [{ label: 'Cluster' }, { label: 'Overview' }] };
  if (pathname === '/topics') return { title: 'Topics', crumbs: [{ label: 'Topics' }] };
  if (pathname === '/producer') return { title: 'Producer', crumbs: [{ label: 'Producer' }] };
  if (pathname === '/messages') return { title: 'Messages', crumbs: [{ label: 'Messages' }] };
  if (pathname === '/debug') return { title: 'Debugger', crumbs: [{ label: 'Debugger' }] };
  if (pathname === '/board') return { title: 'Board', crumbs: [{ label: 'Board' }] };
  if (pathname === '/groups') return { title: 'Consumer groups', crumbs: [{ label: 'Consumer groups' }] };
  if (pathname === '/terminal') return { title: 'Terminal', crumbs: [{ label: 'Terminal' }] };
  if (pathname === '/settings') return { title: 'Settings', crumbs: [{ label: 'Settings' }] };
  const topicName = detailName(pathname, '/topics/');
  if (topicName !== undefined) {
    return {
      title: topicName,
      crumbs: [{ label: 'Topics', to: '/topics' }, { label: topicName }],
    };
  }
  const groupId = GROUP_DETAIL_PREFIXES.map((prefix) => detailName(pathname, prefix)).find(
    (name) => name !== undefined,
  );
  if (groupId !== undefined) {
    return {
      title: groupId,
      crumbs: [{ label: 'Consumer groups', to: '/groups' }, { label: groupId }],
    };
  }
  return { title: null, crumbs: [] };
}

/**
 * Sidebar toggle, the breadcrumb trail (which doubles as the page heading), the command palette,
 * and refresh. There is deliberately no global search box: each list filters itself in its own
 * toolbar, and a second search field in the chrome would just be a jump-by-exact-name shortcut
 * with nowhere to go. The command palette is a different thing — keyboard navigation between
 * pages, not a filter over any one list — which is why it's a `⌘K` dialog, not a text field.
 */
export function Topbar() {
  const { toggle: toggleTerminal, mode: terminalMode } = useTerminal();
  const { isMobile, collapsed, toggleCollapsed, openMobileNav } = useAppShell();
  const pathname = useLocation({ select: (location) => location.pathname });
  const session = useSyncExternalStore(subscribeToSession, getSessionSnapshot);
  const queryClient = useQueryClient();
  const fetching = useIsFetching();
  const { title, crumbs } = getPageInfo(pathname);
  const lastCrumbIndex = crumbs.length - 1;

  useEffect(() => {
    document.title = title === null ? 'Kafka Studio' : `Kafka Studio | ${title}`;
  }, [title]);

  return (
    <header className="sticky top-0 z-30 flex h-16 shrink-0 items-center justify-between gap-3 border-b border-border bg-background/80 px-4 shadow-[0_8px_16px_-12px_rgba(0,0,0,0.6)] backdrop-blur lg:px-6">
      <div className="flex min-w-0 items-center gap-2">
        {isMobile ? (
          <Button
            type="button"
            variant="ghost"
            size="icon-lg"
            onClick={openMobileNav}
            aria-label="Open navigation menu"
          >
            <Menu className="size-5" aria-hidden="true" />
          </Button>
        ) : (
          <Button
            type="button"
            variant="ghost"
            size="icon-lg"
            onClick={toggleCollapsed}
            aria-label={collapsed ? 'Expand sidebar' : 'Collapse sidebar'}
            aria-pressed={collapsed}
          >
            <PanelLeft className="size-5" aria-hidden="true" />
          </Button>
        )}
        <Separator orientation="vertical" className="h-6" />
        {/*
          Visual breadcrumb trail. The semantic `h1` lives inside `<main id="main-content">` in
          `AppShell` so "Skip to content" lands before the page heading; both read from `getPageInfo`.
        */}
        <nav aria-label="Breadcrumb" className="ml-1 min-w-0">
          <ol className="flex min-w-0 items-center gap-2 text-lg">
            {crumbs.map((crumb, index) => (
              <li
                key={crumb.label}
                className={cn('flex min-w-0 items-center gap-2', index < lastCrumbIndex && 'max-sm:hidden')}
              >
                {index > 0 && (
                  <span aria-hidden="true" className="text-muted-foreground/60 max-sm:hidden">
                    /
                  </span>
                )}
                {index === lastCrumbIndex ? (
                  <span className="min-w-0 truncate font-semibold" aria-current="page">
                    {crumb.label}
                  </span>
                ) : crumb.to === undefined ? (
                  <span className="truncate text-muted-foreground">{crumb.label}</span>
                ) : (
                  <Link
                    to={crumb.to}
                    className="truncate rounded-sm text-muted-foreground hover:text-foreground hover:underline focus-visible:outline-2 focus-visible:outline-offset-2 focus-visible:outline-ring"
                  >
                    {crumb.label}
                  </Link>
                )}
              </li>
            ))}
          </ol>
        </nav>
      </div>
      <div className="flex shrink-0 items-center gap-2">
        {session.user !== null && (
          <span className="inline-flex max-w-28 items-center gap-1.5 rounded-md border border-border bg-muted/40 px-2.5 py-1.5 text-xs text-muted-foreground sm:max-w-44">
            <User className="size-3.5 shrink-0" aria-hidden="true" />
            <span className="sr-only">Signed in as </span>
            <span className="truncate">{session.user}</span>
          </span>
        )}
        <Button
          type="button"
          variant="outline"
          size="icon"
          className="size-9"
          id="terminal-toggle"
          title="Terminal"
          aria-label="Toggle terminal"
          aria-expanded={terminalMode !== 'hidden'}
          aria-controls="terminal-panel"
          onClick={toggleTerminal}
        >
          <Terminal className="size-4" aria-hidden="true" />
        </Button>
        <CommandPalette />
        <Button
          type="button"
          variant="outline"
          size="lg"
          onClick={() => void queryClient.invalidateQueries()}
          aria-label="Refresh data"
        >
          <RefreshCw className={cn('size-4', fetching > 0 && 'animate-spin')} aria-hidden="true" />
          <span className="max-sm:sr-only">Refresh</span>
        </Button>
      </div>
    </header>
  );
}
