import { lazy, Suspense, useEffect, useRef, useState } from 'react';
import { Command, Hash, Plus, Server, Terminal, Users, type LucideIcon } from 'lucide-react';
import { useQuery } from '@tanstack/react-query';
import { useLocation, useNavigate } from '@tanstack/react-router';
import { Button } from '../ui/button';
import { Dialog, DialogContent, DialogDescription, DialogTitle } from '../ui/dialog';
import { groupQueryKeys, listGroups } from '../../lib/groups-api';
import { fetchProfiles, profilesQueryKey, useSetActiveProfile } from '../../lib/profiles-api';
import { listTopics, topicQueryKeys } from '../../lib/topics-api';
import { cn } from '../../lib/utils';
import { TERMINAL_ROUTE, useOptionalTerminal } from '../terminal/terminal-context';
import { WORKSPACE_PAGES, type WorkspacePage } from './workspace-pages';

// The palette is in the shell, on every page; the topic form and its schemas load only when used.
const CreateTopicDialog = lazy(() =>
  import('../topics/create-topic-dialog').then((module) => ({ default: module.CreateTopicDialog })),
);

const SECTION_ORDER = ['Pages', 'Actions', 'Topics', 'Consumer groups', 'Profiles'] as const;
type PaletteSection = (typeof SECTION_ORDER)[number];

/** Topics, groups and profiles can number in the thousands; the palette shows the first matches and filtering narrows them. */
const SECTION_LIMIT = 8;
const UNCAPPED_SECTIONS: ReadonlySet<PaletteSection> = new Set(['Pages', 'Actions']);

/** Where focus goes once the palette closes: back to the opener, nowhere (the next view takes it), or the page. */
type CloseFocus = 'restore' | 'skip' | 'main';

interface PaletteItem {
  readonly id: string;
  readonly section: PaletteSection;
  readonly label: string;
  readonly hint?: string;
  readonly icon: LucideIcon;
  readonly run: () => void;
}

/** Keeps the items whose label contains `needle`, at most {@link SECTION_LIMIT} per data section, in section order. */
export function filterPaletteItems<T extends Pick<PaletteItem, 'section' | 'label'>>(
  items: readonly T[],
  query: string,
): T[] {
  const needle = query.trim().toLowerCase();
  const counts = new Map<PaletteSection, number>();
  const kept: T[] = [];
  for (const section of SECTION_ORDER) {
    for (const item of items) {
      if (item.section !== section || !item.label.toLowerCase().includes(needle)) continue;
      const count = counts.get(section) ?? 0;
      if (!UNCAPPED_SECTIONS.has(section) && count >= SECTION_LIMIT) break;
      counts.set(section, count + 1);
      kept.push(item);
    }
  }
  return kept;
}

/**
 * A keyboard-first way to jump anywhere — `⌘K`/`Ctrl+K`, or the trigger button for anyone who
 * never learns the shortcut. Besides the pages it lists the cluster's topics, consumer groups and
 * profiles, and a few quick actions. Distinct from the per-list search boxes on individual pages:
 * this never filters a page's data, it only navigates or acts.
 */
export function CommandPalette() {
  const [open, setOpen] = useState(false);
  const [createTopicOpen, setCreateTopicOpen] = useState(false);
  const [query, setQuery] = useState('');
  const [activeIndex, setActiveIndex] = useState(0);
  const inputRef = useRef<HTMLInputElement>(null);
  const closeFocusAction = useRef<CloseFocus>('restore');
  const listRef = useRef<HTMLDivElement>(null);
  const navigate = useNavigate();
  const pathname = useLocation({ select: (location) => location.pathname });
  const terminal = useOptionalTerminal();
  const setActiveProfile = useSetActiveProfile();

  // Fetched only while the palette is open; whatever another page already cached shows at once.
  const topics = useQuery({ queryKey: topicQueryKeys.list(), queryFn: listTopics, enabled: open });
  const groups = useQuery({ queryKey: groupQueryKeys.list(), queryFn: listGroups, enabled: open });
  const profiles = useQuery({ queryKey: profilesQueryKey, queryFn: fetchProfiles, enabled: open });

  function close(focus: CloseFocus): void {
    closeFocusAction.current = focus;
    setOpen(false);
  }

  function goToPage(item: WorkspacePage): void {
    if (item.to !== pathname) {
      close('skip');
    } else if (item.to === TERMINAL_ROUTE) {
      terminal?.open('expanded');
      close('skip');
    } else if (terminal?.mode === 'expanded') {
      terminal.collapseExpanded();
      close('main');
    } else {
      close('restore');
    }
    void navigate({ to: item.to });
  }

  function buildItems(): PaletteItem[] {
    const all: PaletteItem[] = WORKSPACE_PAGES.map((page) => ({
      id: `page:${page.to}`,
      section: 'Pages',
      label: page.label,
      icon: page.icon,
      run: () => goToPage(page),
    }));
    all.push({
      id: 'action:create-topic',
      section: 'Actions',
      label: 'Create topic',
      icon: Plus,
      run: () => {
        // The palette's own dialog closes first; focus then goes to the create dialog, not the opener.
        close('skip');
        setCreateTopicOpen(true);
      },
    });
    if (terminal !== null) {
      const visible = terminal.mode !== 'hidden';
      all.push({
        id: 'action:toggle-terminal',
        section: 'Actions',
        label: visible ? 'Hide terminal' : 'Open terminal',
        icon: Terminal,
        run: () => {
          close(visible ? 'restore' : 'skip');
          terminal.toggle();
        },
      });
    }
    for (const topic of topics.data?.topics ?? []) {
      all.push({
        id: `topic:${topic.name}`,
        section: 'Topics',
        label: topic.name,
        hint: `${String(topic.partitionCount)} partition${topic.partitionCount === 1 ? '' : 's'}`,
        icon: Hash,
        run: () => {
          close('skip');
          void navigate({ to: '/topics/$name', params: { name: topic.name } });
        },
      });
    }
    for (const group of groups.data?.groups ?? []) {
      all.push({
        id: `group:${group.groupId}`,
        section: 'Consumer groups',
        label: group.groupId,
        icon: Users,
        run: () => {
          close('skip');
          void navigate({ to: '/groups/$groupId', params: { groupId: group.groupId } });
        },
      });
    }
    const profileNames = Object.keys(profiles.data?.profiles ?? {});
    if (profileNames.length > 0) {
      for (const name of [null, ...profileNames]) {
        all.push({
          id: `profile:${name ?? ''}`,
          section: 'Profiles',
          label: name ?? 'Direct connection',
          ...(profiles.data?.active === name ? { hint: 'Active' } : {}),
          icon: Server,
          run: () => {
            close('restore');
            if (profiles.data?.active !== name) setActiveProfile.mutate(name);
          },
        });
      }
    }
    return all;
  }

  // Built only while open: the palette stays mounted on every page, and the topic list can be long.
  const filtered = open ? filterPaletteItems(buildItems(), query) : [];

  // `query` and `activeIndex` reset together, driven directly by the event that opens the
  // dialog — not by a second effect reacting to the first one's state.
  function openPalette(): void {
    closeFocusAction.current = 'restore';
    setQuery('');
    setActiveIndex(0);
    setOpen(true);
  }

  function handleOpenChange(next: boolean): void {
    if (next) {
      openPalette();
    } else {
      setOpen(false);
    }
  }

  // Arrow keys move the active option past the list's scroll height; keep it in view.
  useEffect(() => {
    if (!open) return;
    listRef.current
      ?.querySelector(`#command-palette-item-${String(activeIndex)}`)
      ?.scrollIntoView?.({ block: 'nearest' });
  }, [open, activeIndex]);

  useEffect(() => {
    function onKeyDown(event: KeyboardEvent): void {
      if (!(event.metaKey || event.ctrlKey) || event.key.toLowerCase() !== 'k') return;
      event.preventDefault();
      handleOpenChange(!open);
    }
    window.addEventListener('keydown', onKeyDown);
    return () => window.removeEventListener('keydown', onKeyDown);
  }, [open]);

  return (
    <>
      <Button type="button" variant="outline" className="max-lg:w-9 max-lg:gap-0 max-lg:px-0" onClick={openPalette}>
        <Command className="size-4" aria-hidden="true" />
        <span className="max-lg:sr-only">Jump to…</span>
        <kbd
          aria-hidden="true"
          className="ml-1 hidden rounded border border-border bg-muted px-1.5 py-0.5 text-xs text-muted-foreground lg:inline-block"
        >
          ⌘K
        </kbd>
      </Button>
      <Dialog open={open} onOpenChange={handleOpenChange}>
        <DialogContent
          showClose={false}
          // Opened many times a session to jump somewhere, so it appears and leaves at once.
          instant
          className="top-[20%] max-w-lg translate-y-0 gap-0 p-0"
          // The WAI-ARIA dialog pattern moves focus onto the dialog's primary control when it opens
          // (a modal the user just explicitly opened is supposed to be ready for input immediately),
          // implemented through Radix's own focus-management hook rather than a plain `autoFocus`
          // attribute, since Radix already owns where focus goes when this dialog opens.
          onOpenAutoFocus={(event) => {
            event.preventDefault();
            inputRef.current?.focus();
          }}
          onCloseAutoFocus={(event) => {
            const action = closeFocusAction.current;
            closeFocusAction.current = 'restore';
            if (action === 'restore') return;
            event.preventDefault();
            if (action === 'main') {
              document.getElementById('main-content')?.focus({ preventScroll: true });
            }
          }}
        >
          <DialogTitle className="sr-only">Command palette</DialogTitle>
          <DialogDescription className="sr-only">
            Jump to a page, topic or consumer group, switch profile, or run a quick action.
          </DialogDescription>
          <div className="flex items-center gap-2 rounded-t-xl border-b border-border px-4 py-3 focus-within:outline-2 focus-within:-outline-offset-2 focus-within:outline-ring">
            <Command className="size-4 shrink-0 text-muted-foreground" aria-hidden="true" />
            <input
              ref={inputRef}
              aria-label="Search pages, topics, groups and actions"
              value={query}
              onChange={(event) => {
                setQuery(event.target.value);
                setActiveIndex(0);
              }}
              onKeyDown={(event) => {
                if (event.key === 'ArrowDown') {
                  event.preventDefault();
                  setActiveIndex((index) => Math.min(index + 1, filtered.length - 1));
                } else if (event.key === 'ArrowUp') {
                  event.preventDefault();
                  setActiveIndex((index) => Math.max(index - 1, 0));
                } else if (event.key === 'Enter') {
                  event.preventDefault();
                  filtered[activeIndex]?.run();
                }
              }}
              role="combobox"
              aria-expanded="true"
              aria-controls="command-palette-list"
              aria-activedescendant={filtered[activeIndex] ? `command-palette-item-${String(activeIndex)}` : undefined}
              placeholder="Jump to a page, topic, group or action…"
              className="w-full bg-transparent text-base outline-none placeholder:text-muted-foreground md:text-sm"
            />
          </div>
          {/* A `listbox` may hold `group`s of `option`s; each group is named by its visible heading. */}
          <div
            ref={listRef}
            id="command-palette-list"
            role="listbox"
            aria-label="Results"
            className="max-h-96 overflow-y-auto overscroll-contain p-2"
          >
            {filtered.length === 0 && <p className="px-3 py-6 text-center text-sm text-muted-foreground">No matches</p>}
            {SECTION_ORDER.map((section) => {
              const sectionItems = filtered.filter((item) => item.section === section);
              if (sectionItems.length === 0) return null;
              const headingId = `command-palette-section-${section.replaceAll(' ', '-').toLowerCase()}`;
              return (
                <div key={section} role="group" aria-labelledby={headingId} className="not-first:mt-2">
                  <div
                    id={headingId}
                    role="presentation"
                    className="px-3 pt-1 pb-1.5 text-xs font-medium tracking-widest text-muted-foreground uppercase"
                  >
                    {section}
                  </div>
                  {sectionItems.map((item) => {
                    const index = filtered.indexOf(item);
                    const Icon = item.icon;
                    return (
                      <button
                        key={item.id}
                        id={`command-palette-item-${String(index)}`}
                        type="button"
                        role="option"
                        aria-selected={index === activeIndex}
                        onMouseEnter={() => setActiveIndex(index)}
                        onClick={item.run}
                        className={cn(
                          'flex w-full items-center gap-3 rounded-lg px-3 py-2 text-left text-sm focus-visible:outline-2 focus-visible:-outline-offset-2 focus-visible:outline-ring',
                          index === activeIndex
                            ? 'bg-accent text-foreground'
                            : 'text-muted-foreground hover:bg-muted/50',
                        )}
                      >
                        <Icon className="size-4 shrink-0" aria-hidden="true" />
                        <span className="min-w-0 flex-1 truncate">{item.label}</span>
                        {item.hint !== undefined && (
                          <span className="shrink-0 text-xs text-muted-foreground">{item.hint}</span>
                        )}
                      </button>
                    );
                  })}
                </div>
              );
            })}
          </div>
        </DialogContent>
      </Dialog>
      {createTopicOpen && (
        <Suspense>
          <CreateTopicDialog
            open
            onOpenChange={setCreateTopicOpen}
            onCreated={(topic) => void navigate({ to: '/topics/$name', params: { name: topic } })}
          />
        </Suspense>
      )}
    </>
  );
}
