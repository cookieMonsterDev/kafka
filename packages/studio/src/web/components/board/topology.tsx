import { useId, useMemo, useRef, useState } from 'react';
import type * as React from 'react';
import {
  ArrowDown,
  ArrowLeft,
  ArrowRight,
  ArrowUp,
  Database,
  Hash,
  Minus,
  Plus,
  RotateCcw,
  Server,
  Users,
} from 'lucide-react';
import { Button } from '../ui/button';
import { cn } from '../../lib/utils';
import { topicAccentClass } from '../../lib/topic-accent';
import { edgeCurve, edgePathString } from './curve';
import type { BoardEdge, BoardLayout, BoardNode } from './layout';
import { CARD_HEIGHT, CARD_WIDTH, connectedEdgeIds, VIEWBOX_HEIGHT, VIEWBOX_WIDTH } from './layout';
import { clampScale, DEFAULT_VIEWPORT, svgGroupTransform, type Viewport } from './viewport';

const ZOOM_STEP = 1.2;
const PAN_STEP = 80;

function edgePath(nodes: readonly BoardNode[], edge: BoardEdge): string {
  const from = nodes.find((node) => node.id === edge.from);
  const to = nodes.find((node) => node.id === edge.to);
  if (from === undefined || to === undefined) return '';
  return edgePathString(edgeCurve(from, to));
}

const NODE_LABEL: Record<BoardNode['kind'], string> = {
  studio: 'This studio',
  cluster: 'Cluster',
  topic: 'Topic',
  group: 'Consumer group',
};

const NODE_ICON: Record<BoardNode['kind'], React.ComponentType<{ className?: string }>> = {
  studio: Server,
  cluster: Database,
  topic: Hash,
  group: Users,
};

/**
 * A glowing outline square, not a solid fill — a wireframe icon on a tinted, translucent
 * background reads as "live signal" the way the studio's own brand mark does. Written as fully
 * literal class strings (never `` `bg-${token}` `` template interpolation) because Tailwind finds
 * utility classes by scanning source text, not by evaluating it — an interpolated class name never
 * makes it into the generated CSS.
 */
const CHART_ICON_CLASSES: Record<string, string> = {
  'chart-1': 'bg-chart-1/10 text-chart-1 ring-1 ring-chart-1/40',
  'chart-2': 'bg-chart-2/10 text-chart-2 ring-1 ring-chart-2/40',
  'chart-3': 'bg-chart-3/10 text-chart-3 ring-1 ring-chart-3/40',
  'chart-4': 'bg-chart-4/10 text-chart-4 ring-1 ring-chart-4/40',
  'chart-5': 'bg-chart-5/10 text-chart-5 ring-1 ring-chart-5/40',
};
const PRIMARY_ICON_CLASSES = 'bg-primary/10 text-primary ring-1 ring-primary/40';
const NEUTRAL_ICON_CLASSES = 'bg-muted-foreground/10 text-muted-foreground ring-1 ring-muted-foreground/30';

const CHART_BORDER_CLASSES: Record<string, string> = {
  'chart-1': 'border-chart-1/40',
  'chart-2': 'border-chart-2/40',
  'chart-3': 'border-chart-3/40',
  'chart-4': 'border-chart-4/40',
  'chart-5': 'border-chart-5/40',
};
const PRIMARY_BORDER_CLASSES = 'border-primary/40';
const NEUTRAL_BORDER_CLASSES = 'border-muted-foreground/30';

/** A topic keeps the same categorical accent it has everywhere else in the studio (`topicAccentClass` returns `bg-chart-N`). */
/** A path on the highlighted route is tinted; while one is highlighted the others fade back. */
function edgeStrokeClass(highlighted: boolean, anyHighlighted: boolean): string {
  if (highlighted) return 'stroke-primary';
  return anyHighlighted ? 'stroke-muted-foreground/30' : 'stroke-muted-foreground/70';
}

function iconClassName(node: BoardNode): string {
  if (node.kind === 'topic') {
    const token = topicAccentClass(node.label).replace('bg-', '');
    return CHART_ICON_CLASSES[token] ?? NEUTRAL_ICON_CLASSES;
  }
  if (node.kind === 'cluster' || node.kind === 'studio') return PRIMARY_ICON_CLASSES;
  return NEUTRAL_ICON_CLASSES;
}

/** The card's own border always echoes its icon's accent — not just on hover/active — so the tint reads as this node's identity, not a transient state. */
function borderClassName(node: BoardNode): string {
  if (node.kind === 'topic') {
    const token = topicAccentClass(node.label).replace('bg-', '');
    return CHART_BORDER_CLASSES[token] ?? NEUTRAL_BORDER_CLASSES;
  }
  if (node.kind === 'cluster' || node.kind === 'studio') return PRIMARY_BORDER_CLASSES;
  return NEUTRAL_BORDER_CLASSES;
}

interface NodeCardProps {
  readonly node: BoardNode;
  readonly active: boolean;
  readonly onSelect: (node: BoardNode, rect: DOMRect) => void;
  /** Called with the node's id while the pointer or keyboard focus is on it, and `null` when it leaves. */
  readonly onHighlight: (nodeId: string | null) => void;
}

/**
 * A rounded card rendered through `foreignObject` — icon square, title, and a real fact as the
 * subtitle (partition count, protocol), the same shape the rest of the studio already uses for a
 * "what is this" summary. `foreignObject` content scales and pans with the surrounding `<g>` like
 * any other SVG child, so this costs nothing over hand-drawn shapes.
 */
function NodeCard({ node, active, onSelect, onHighlight }: NodeCardProps) {
  const interactive = node.kind === 'topic' || node.kind === 'group';
  const Icon = NODE_ICON[node.kind];

  const card = (
    <div
      className={cn(
        'flex h-full w-full items-center gap-2.5 rounded-xl border bg-card px-3 text-card-foreground shadow-sm transition-colors',
        active ? 'border-primary ring-2 ring-primary/40' : borderClassName(node),
        interactive && 'cursor-pointer hover:border-primary/50',
      )}
    >
      <span className={cn('flex size-9 shrink-0 items-center justify-center rounded-lg', iconClassName(node))}>
        <Icon className="size-4.5" aria-hidden="true" />
      </span>
      <span className="min-w-0 flex-1">
        <span className="block truncate text-sm font-semibold">{node.label}</span>
        {node.subtitle !== undefined && (
          <span className="block truncate text-xs text-muted-foreground">{node.subtitle}</span>
        )}
      </span>
    </div>
  );

  return (
    <g transform={`translate(${String(node.x - CARD_WIDTH / 2)} ${String(node.y - CARD_HEIGHT / 2)})`}>
      <foreignObject
        width={CARD_WIDTH}
        height={CARD_HEIGHT}
        onPointerEnter={() => onHighlight(node.id)}
        onPointerLeave={() => onHighlight(null)}
        onFocus={() => onHighlight(node.id)}
        onBlur={() => onHighlight(null)}
        {...(interactive
          ? {
              role: 'button',
              tabIndex: 0,
              'aria-label': `${NODE_LABEL[node.kind]} ${node.label}`,
              'aria-pressed': active,
              onClick: (event: React.MouseEvent<SVGForeignObjectElement>) =>
                onSelect(node, event.currentTarget.getBoundingClientRect()),
              onKeyDown: (event: React.KeyboardEvent<SVGForeignObjectElement>) => {
                if (event.key === 'Enter' || event.key === ' ') {
                  event.preventDefault();
                  onSelect(node, event.currentTarget.getBoundingClientRect());
                }
              },
            }
          : {})}
      >
        {card}
      </foreignObject>
    </g>
  );
}

export interface TopologyProps {
  readonly layout: BoardLayout;
  /** The `<g>` the particle layer (`particles.ts`) draws into — inside the pan/zoom transform, between the edges and the node cards. */
  readonly particleGroupRef: React.Ref<SVGGElement>;
  readonly activeNodeId: string | null;
  readonly onNodeSelect: (node: BoardNode, rect: DOMRect) => void;
}

/**
 * The board's skeleton: an SVG rendered from {@link layoutBoard}'s fixed coordinates, with pan
 * (drag or single-finger touch) and zoom (wheel, pinch, or the on-screen buttons) applied to a
 * `<g>` element directly — not through React state — so dragging doesn't re-render the whole tree
 * every pointer move. The particle group lives inside that same `<g>`, so particles move with the
 * board without reading the viewport themselves.
 */
export function Topology({ layout, particleGroupRef, activeNodeId, onNodeSelect }: TopologyProps) {
  const helpId = useId();
  const groupRef = useRef<SVGGElement>(null);
  const viewportRef = useRef<Viewport>(DEFAULT_VIEWPORT);
  const containerRef = useRef<HTMLDivElement>(null);
  const pointers = useRef(new Map<number, { x: number; y: number }>());
  const pinchStartDistance = useRef<number | null>(null);
  const pinchStartScale = useRef(1);
  const [hoveredNodeId, setHoveredNodeId] = useState<string | null>(null);

  // The hovered (or focused) node wins over the selected one, so pointing at another node previews its path.
  const highlightedNodeId = hoveredNodeId ?? activeNodeId;
  const highlightedEdges = useMemo(
    () => (highlightedNodeId === null ? null : connectedEdgeIds(layout, highlightedNodeId)),
    [layout, highlightedNodeId],
  );
  // Highlighted edges are drawn last, so they cross over the dimmed ones instead of under them.
  const orderedEdges = useMemo(
    () =>
      highlightedEdges === null
        ? layout.edges
        : layout.edges.toSorted((a, b) => Number(highlightedEdges.has(a.id)) - Number(highlightedEdges.has(b.id))),
    [layout, highlightedEdges],
  );

  function applyViewport(next: Viewport): void {
    viewportRef.current = next;
    groupRef.current?.setAttribute('transform', svgGroupTransform(next));
  }

  function panBy(dx: number, dy: number): void {
    const current = viewportRef.current;
    applyViewport({ ...current, x: current.x + dx, y: current.y + dy });
  }

  function zoomBy(factor: number): void {
    const current = viewportRef.current;
    applyViewport({ ...current, scale: clampScale(current.scale * factor) });
  }

  function handleKeyDown(event: React.KeyboardEvent<SVGSVGElement>): void {
    if (event.metaKey || event.ctrlKey || event.altKey) return;
    switch (event.key) {
      case 'ArrowLeft':
        event.preventDefault();
        panBy(PAN_STEP, 0);
        break;
      case 'ArrowRight':
        event.preventDefault();
        panBy(-PAN_STEP, 0);
        break;
      case 'ArrowUp':
        event.preventDefault();
        panBy(0, PAN_STEP);
        break;
      case 'ArrowDown':
        event.preventDefault();
        panBy(0, -PAN_STEP);
        break;
      case '+':
      case '=':
        event.preventDefault();
        zoomBy(ZOOM_STEP);
        break;
      case '-':
      case '_':
        event.preventDefault();
        zoomBy(1 / ZOOM_STEP);
        break;
      case '0':
        event.preventDefault();
        applyViewport(DEFAULT_VIEWPORT);
        break;
    }
  }

  function handlePointerDown(event: React.PointerEvent<SVGSVGElement>): void {
    if (event.target instanceof Element && event.target.closest('[role="button"]')) return;
    event.currentTarget.setPointerCapture(event.pointerId);
    pointers.current.set(event.pointerId, { x: event.clientX, y: event.clientY });
    if (pointers.current.size === 2) {
      const [a, b] = [...pointers.current.values()];
      if (a && b) {
        pinchStartDistance.current = Math.hypot(a.x - b.x, a.y - b.y);
        pinchStartScale.current = viewportRef.current.scale;
      }
    }
  }

  function handlePointerMove(event: React.PointerEvent<SVGSVGElement>): void {
    const previous = pointers.current.get(event.pointerId);
    if (previous === undefined) return;
    const current = { x: event.clientX, y: event.clientY };
    pointers.current.set(event.pointerId, current);

    if (pointers.current.size === 2 && pinchStartDistance.current !== null) {
      const [a, b] = [...pointers.current.values()];
      if (a && b) {
        const distance = Math.hypot(a.x - b.x, a.y - b.y);
        const scale = clampScale(pinchStartScale.current * (distance / pinchStartDistance.current));
        applyViewport({ ...viewportRef.current, scale });
      }
      return;
    }

    if (pointers.current.size === 1) {
      const dx = current.x - previous.x;
      const dy = current.y - previous.y;
      const bounds = containerRef.current?.getBoundingClientRect();
      const fitScale = bounds ? Math.min(bounds.width / VIEWBOX_WIDTH, bounds.height / VIEWBOX_HEIGHT) : 1;
      const viewport = viewportRef.current;
      applyViewport({ ...viewport, x: viewport.x + dx / fitScale, y: viewport.y + dy / fitScale });
    }
  }

  function handlePointerUp(event: React.PointerEvent<SVGSVGElement>): void {
    pointers.current.delete(event.pointerId);
    if (pointers.current.size < 2) pinchStartDistance.current = null;
  }

  function handleWheel(event: React.WheelEvent<SVGSVGElement>): void {
    event.preventDefault();
    zoomBy(event.deltaY < 0 ? ZOOM_STEP : 1 / ZOOM_STEP);
  }

  return (
    <div
      ref={containerRef}
      className="relative h-full min-h-96 w-full overflow-hidden rounded-xl border border-border bg-card"
    >
      <p id={helpId} className="sr-only">
        Use arrow keys to pan, plus and minus to zoom, and 0 to reset the view.
      </p>
      <svg
        viewBox={`0 0 ${String(VIEWBOX_WIDTH)} ${String(VIEWBOX_HEIGHT)}`}
        tabIndex={0}
        className="h-full w-full touch-none focus-visible:outline-2 focus-visible:-outline-offset-2 focus-visible:outline-ring"
        role="group"
        aria-label="Cluster topology"
        aria-describedby={helpId}
        onPointerDown={handlePointerDown}
        onPointerMove={handlePointerMove}
        onPointerUp={handlePointerUp}
        onPointerCancel={handlePointerUp}
        onWheel={handleWheel}
        onKeyDown={handleKeyDown}
      >
        <g ref={groupRef} transform={svgGroupTransform(DEFAULT_VIEWPORT)}>
          {/* `--muted-foreground` at 70% keeps 3:1 against the card, as a graphic needs. A highlighted
              path is thicker as well as tinted, so it never relies on color alone. */}
          <g data-slot="board-edges" fill="none">
            {orderedEdges.map((edge) => {
              const highlighted = highlightedEdges?.has(edge.id) === true;
              return (
                <path
                  key={edge.id}
                  d={edgePath(layout.nodes, edge)}
                  strokeWidth={highlighted ? 2.5 : 1.5}
                  className={cn(
                    'transition-colors motion-reduce:transition-none',
                    edgeStrokeClass(highlighted, highlightedEdges !== null),
                  )}
                />
              );
            })}
          </g>
          <g ref={particleGroupRef} aria-hidden="true" className="pointer-events-none fill-primary" />
          {layout.nodes.map((node) => (
            <NodeCard
              key={node.id}
              node={node}
              active={node.id === activeNodeId}
              onSelect={onNodeSelect}
              onHighlight={setHoveredNodeId}
            />
          ))}
        </g>
      </svg>

      <div className="absolute right-3 bottom-3 flex items-end gap-2">
        <div
          role="group"
          aria-label="Pan controls"
          className="grid grid-cols-3 gap-0.5 rounded-lg border border-border-strong bg-card/95 p-1 shadow-sm"
        >
          <Button
            type="button"
            variant="ghost"
            size="icon-sm"
            className="col-start-2"
            aria-label="Pan up"
            onClick={() => panBy(0, PAN_STEP)}
          >
            <ArrowUp className="size-4" aria-hidden="true" />
          </Button>
          <Button
            type="button"
            variant="ghost"
            size="icon-sm"
            className="col-start-1 row-start-2"
            aria-label="Pan left"
            onClick={() => panBy(PAN_STEP, 0)}
          >
            <ArrowLeft className="size-4" aria-hidden="true" />
          </Button>
          <Button
            type="button"
            variant="ghost"
            size="icon-sm"
            className="col-start-2 row-start-2"
            aria-label="Reset view"
            onClick={() => applyViewport(DEFAULT_VIEWPORT)}
          >
            <RotateCcw className="size-4" aria-hidden="true" />
          </Button>
          <Button
            type="button"
            variant="ghost"
            size="icon-sm"
            className="col-start-3 row-start-2"
            aria-label="Pan right"
            onClick={() => panBy(-PAN_STEP, 0)}
          >
            <ArrowRight className="size-4" aria-hidden="true" />
          </Button>
          <Button
            type="button"
            variant="ghost"
            size="icon-sm"
            className="col-start-2 row-start-3"
            aria-label="Pan down"
            onClick={() => panBy(0, -PAN_STEP)}
          >
            <ArrowDown className="size-4" aria-hidden="true" />
          </Button>
        </div>

        <div
          role="group"
          aria-label="Zoom controls"
          className="flex flex-col gap-1 rounded-lg border border-border-strong bg-card/95 p-1 shadow-sm"
        >
          <Button type="button" variant="ghost" size="icon-sm" aria-label="Zoom in" onClick={() => zoomBy(ZOOM_STEP)}>
            <Plus className="size-4" aria-hidden="true" />
          </Button>
          <Button
            type="button"
            variant="ghost"
            size="icon-sm"
            aria-label="Zoom out"
            onClick={() => zoomBy(1 / ZOOM_STEP)}
          >
            <Minus className="size-4" aria-hidden="true" />
          </Button>
        </div>
      </div>
    </div>
  );
}
