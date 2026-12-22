// The graph of a workflow run as a drawing: one card for each node, and an
// edge from each node to the nodes that wait for it. A card opens the run of
// its node, and the failed nodes are one click away.

import { useMemo, useRef, useState, type CSSProperties, type ReactNode } from 'react';

import {
  Background,
  Controls,
  Handle,
  Position,
  ReactFlow,
  type Edge,
  type Node,
  type NodeProps,
  type ReactFlowInstance,
} from '@xyflow/react';
import { ChevronLeft, ChevronRight, Layers, Search, TriangleAlert } from 'lucide-react';

import '@xyflow/react/dist/style.css';

import { Button } from '@/components/ui/button';
import { Hint } from '@/components/ui/hint';
import { Drawing, runOfStep, STEP_MARKS, stepKey } from '@/components/views/marks';
import type { RunToOpen } from '@/components/views/run-trail';
import { markStyle, type KeyItem } from '@/components/views/shared';
import { dueText } from '@/components/views/step-table';
import { useNow } from '@/hooks/use-now';
import { formatMilliseconds } from '@/lib/format-duration';
import { layoutGraph, NODE_HEIGHT, NODE_WIDTH, type GraphLayout } from '@/lib/graph-layout';
import { statusLabel } from '@/lib/status-utils';
import { instantMs } from '@/lib/time-text';
import type { GraphNode, Step } from '@/types/api';

/** The height of the drawing, in px: that of its layout at the zoom that shows
 * it whole, between these two. */
const LEAST_HEIGHT = 180;
const MOST_HEIGHT = 520;
/** The free space above and below the layout, in px. */
const MARGIN = 40;
/** Layout tuning: a larger graph draws only the cards that are in view. A
 * lower number makes the first draw of a middle graph faster and a pan
 * slower. */
const DRAWS_ALL_UP_TO = 300;
/** The colours of the zoom buttons, from the theme of the page. */
const CONTROL_COLORS = {
  '--xy-controls-button-background-color': 'var(--card)',
  '--xy-controls-button-background-color-hover': 'var(--surface-muted)',
  '--xy-controls-button-color': 'var(--foreground)',
  '--xy-controls-button-color-hover': 'var(--foreground)',
  '--xy-controls-button-border-color': 'var(--hairline-strong)',
} as CSSProperties;
/** The zoom and the time of a jump to a node. */
const JUMP = { zoom: 1, duration: 400 };

// ---- the words of a card ----

/** The time of a step for its card: how long it ran, how long it runs now, or
 * when its wait ends. `null`: it did not start. */
export function cardTime(step: Step, nowMs: number): string | null {
  if (step.started_at === null) {
    return null;
  }
  const startedMs = instantMs(step.started_at);
  if (step.ended_at !== null) {
    return formatMilliseconds(instantMs(step.ended_at) - startedMs);
  }
  return dueText(step) ?? `${formatMilliseconds(Math.max(0, nowMs - startedMs))} so far`;
}

/** What a card says in words: the node, its state, its error and what a click
 * does. */
export function cardWords(node: GraphNode, step: Step | null, nowMs: number): string {
  if (step === null) {
    return `${node.node_id}: ${statusLabel(node.kind)}, no step yet`;
  }
  const time = cardTime(step, nowMs);
  const parts = [
    `${node.node_id}: ${statusLabel(node.kind)}`,
    STEP_MARKS[step.state].label,
    ...(step.error_code === null ? [] : [`error ${step.error_code}`]),
    ...(time === null ? [] : [time]),
  ];
  return parts.join(', ');
}

// ---- the edges ----

/** What an edge says: the node behind it waits, may go on, or cannot go on by
 * this edge. */
export type EdgeState = 'open' | 'met' | 'not met';

/** The state of an edge from the step `from`. Pure. */
export function edgeState(from: Step | null, allowFailure: boolean): EdgeState {
  if (from === null) {
    return 'open';
  }
  switch (from.state) {
    case 'PENDING':
    case 'READY':
    case 'STARTED':
    case 'RELEASED':
      return 'open';
    case 'SUCCEEDED':
      return 'met';
    case 'FAILED':
    case 'SKIPPED':
    case 'CANCELLED':
      return allowFailure ? 'met' : 'not met';
  }
}

/** Weaker than the text, so many edges do not cover the cards. */
const MET_COLOR = 'color-mix(in oklab, var(--muted-foreground) 55%, transparent)';

const EDGE_COLOR: Record<EdgeState, string> = {
  open: 'var(--hairline-strong)',
  met: MET_COLOR,
  'not met': 'var(--error)',
};

const NEEDS_SUCCESS: KeyItem = {
  label: 'needs success',
  color: MET_COLOR,
  style: 'line',
  hint: 'The next node counts this node only when it succeeds.',
};
const ACCEPTS_FAILURE: KeyItem = {
  label: 'accepts a failure',
  color: MET_COLOR,
  style: 'dashed line',
  hint: 'The next node counts this node when it ends in any way.',
};
const NOT_MET: KeyItem = {
  label: 'not met',
  color: 'var(--error)',
  style: 'line',
  hint: 'The node ended with no success, and the next node needs one.',
};

/** The key of the edges that the drawing has. */
export function edgeKey(graph: GraphNode[], stepOf: ReadonlyMap<number, Step>): KeyItem[] {
  const edges = graph.flatMap(node => node.depends_on);
  const isNotMet = edges.some(
    edge => edgeState(stepOf.get(edge.from_step_seq) ?? null, edge.allow_failure) === 'not met'
  );
  return [
    ...(edges.some(edge => !edge.allow_failure) ? [NEEDS_SUCCESS] : []),
    ...(edges.some(edge => edge.allow_failure) ? [ACCEPTS_FAILURE] : []),
    ...(isNotMet ? [NOT_MET] : []),
  ];
}

function edgesOf(graph: GraphNode[], stepOf: ReadonlyMap<number, Step>): Edge[] {
  return graph.flatMap(node =>
    node.depends_on.map(edge => ({
      id: `${edge.from_step_seq}-${node.step_seq}`,
      source: String(edge.from_step_seq),
      target: String(node.step_seq),
      style: {
        stroke: EDGE_COLOR[edgeState(stepOf.get(edge.from_step_seq) ?? null, edge.allow_failure)],
        strokeWidth: 1.5,
        ...(edge.allow_failure ? { strokeDasharray: '6 4' } : {}),
      },
    }))
  );
}

// ---- the cards ----

interface CardData extends Record<string, unknown> {
  node: GraphNode;
  step: Step | null;
  /** The jump stands on this card. */
  isFocused: boolean;
  /** A search is on, and it does not find this card. */
  isFaded: boolean;
  nowMs: number;
  onOpen: (run: RunToOpen) => void;
}

type CardNode = Node<CardData, 'card'>;

const HANDLE_CLASS = '!h-1.5 !w-1.5 !border-0 !bg-hairline-strong';

function CardText({ node, step, nowMs }: { node: GraphNode; step: Step | null; nowMs: number }): ReactNode {
  const time = step === null ? null : cardTime(step, nowMs);
  return (
    <>
      <span className="flex items-center gap-1.5">
        {step !== null && (
          <span className="size-3 shrink-0 rounded-sm" style={markStyle(STEP_MARKS[step.state])} aria-hidden />
        )}
        <span className="min-w-0 flex-1 truncate text-left text-13 font-medium">{node.node_id}</span>
        {node.kind === 'CHILD_WORKFLOW' && <Layers className="size-3.5 shrink-0 text-muted-foreground" aria-hidden />}
      </span>
      <span className="flex items-center gap-1.5 text-10 text-muted-foreground">
        <span className="min-w-0 flex-1 truncate text-left">
          {step?.error_code ?? statusLabel(node.kind)}
        </span>
        {time !== null && <span className="shrink-0 font-mono">{time}</span>}
      </span>
    </>
  );
}

/** One node: the mark of its state, its name, its time. A node that works
 * through a run of its own is a button that opens the run. */
function Card({ data }: NodeProps<CardNode>): ReactNode {
  const { node, step, isFocused, isFaded, nowMs, onOpen } = data;
  const run = step === null ? null : runOfStep(step);
  const words = cardWords(node, step, nowMs);
  const className = 'content-surface relative flex flex-col justify-center gap-0.5 rounded-xl px-3';
  const style = {
    width: NODE_WIDTH,
    height: NODE_HEIGHT,
    opacity: isFaded ? 0.35 : 1,
    ...(isFocused ? { outline: '2px solid var(--ring)', outlineOffset: 2 } : {}),
  };
  return (
    <>
      <Handle type="target" position={Position.Left} className={HANDLE_CLASS} isConnectable={false} />
      <Hint text={run === null ? words : `${words}. Click to open its run.`} className="block">
        {run === null ? (
          <span role="img" aria-label={words} className={className} style={style} data-state={step?.state}>
            <CardText node={node} step={step} nowMs={nowMs} />
          </span>
        ) : (
          <button
            type="button"
            aria-label={`${words}, open its run`}
            className={`nodrag nopan ${className} cursor-pointer hover:brightness-95 focus-visible:outline-2 focus-visible:outline-offset-2 focus-visible:outline-ring`}
            style={style}
            data-state={step?.state}
            onClick={() => onOpen(run)}
          >
            <CardText node={node} step={step} nowMs={nowMs} />
          </button>
        )}
      </Hint>
      <Handle type="source" position={Position.Right} className={HANDLE_CLASS} isConnectable={false} />
    </>
  );
}

const NODE_TYPES = { card: Card };

function cardsOf(
  graph: GraphNode[],
  stepOf: ReadonlyMap<number, Step>,
  layout: GraphLayout,
  look: { focused: number | null; found: ReadonlySet<number> | null; nowMs: number },
  onOpen: (run: RunToOpen) => void
): CardNode[] {
  return graph.map(node => ({
    id: String(node.step_seq),
    type: 'card',
    position: layout.positions.get(node.step_seq)!,
    width: NODE_WIDTH,
    height: NODE_HEIGHT,
    draggable: false,
    selectable: false,
    focusable: false,
    data: {
      node,
      step: stepOf.get(node.step_seq) ?? null,
      isFocused: node.step_seq === look.focused,
      isFaded: look.found !== null && !look.found.has(node.step_seq),
      nowMs: look.nowMs,
      onOpen,
    },
  }));
}

// ---- the jumps ----

/** The place of a jump in a list that goes round. */
export const wrapped = (at: number, count: number): number => ((at % count) + count) % count;

/** Steps through `targets` one by one: the count, and a button for each
 * direction. Nothing shows for no target. */
function Jumps({
  what,
  targets,
  icon,
  color,
  onJump,
}: {
  what: string;
  targets: number[];
  icon: ReactNode;
  color: string;
  onJump: (stepSeq: number) => void;
}): ReactNode {
  const [at, setAt] = useState<number | null>(null);
  if (targets.length === 0) {
    return null;
  }
  const jump = (to: number): void => {
    const place = wrapped(to, targets.length);
    setAt(place);
    onJump(targets[place]!);
  };
  const place = at === null ? null : wrapped(at, targets.length);
  return (
    <span className="inline-flex items-center gap-1 text-xs">
      <span className="inline-flex items-center gap-1.5 font-medium" style={{ color }}>
        {icon}
        {targets.length} {what}
      </span>
      <Button variant="ghost" size="icon" className="size-6" aria-label={`Previous ${what} node`} onClick={() => jump((place ?? 0) - 1)}>
        <ChevronLeft />
      </Button>
      <span className="text-muted-foreground tabular-nums">
        {place === null ? '–' : place + 1}/{targets.length}
      </span>
      <Button variant="ghost" size="icon" className="size-6" aria-label={`Next ${what} node`} onClick={() => jump(place === null ? 0 : place + 1)}>
        <ChevronRight />
      </Button>
    </span>
  );
}

// ---- the drawing ----

/** The nodes whose name holds `text`; `null` for no search. */
export function foundNodes(graph: GraphNode[], text: string): number[] | null {
  const wanted = text.trim().toLowerCase();
  return wanted === ''
    ? null
    : graph.filter(node => node.node_id.toLowerCase().includes(wanted)).map(node => node.step_seq);
}

export function RunGraph({
  graph,
  steps,
  onOpen,
}: {
  graph: GraphNode[];
  steps: Step[];
  onOpen: (run: RunToOpen) => void;
}): ReactNode {
  const flow = useRef<ReactFlowInstance<CardNode> | null>(null);
  const [focused, setFocused] = useState<number | null>(null);
  const [search, setSearch] = useState('');
  const nowMs = useNow();
  const stepOf = useMemo(() => new Map(steps.map(step => [step.step_seq, step])), [steps]);
  const layout = useMemo(() => layoutGraph(graph), [graph]);
  const edges = useMemo(() => edgesOf(graph, stepOf), [graph, stepOf]);
  const found = useMemo(() => foundNodes(graph, search), [graph, search]);
  const cards = useMemo(
    () => cardsOf(graph, stepOf, layout, { focused, found: found === null ? null : new Set(found), nowMs }, onOpen),
    [graph, stepOf, layout, focused, found, nowMs, onOpen]
  );
  const failed = steps.filter(step => step.state === 'FAILED').map(step => step.step_seq);
  const jumpTo = (stepSeq: number): void => {
    setFocused(stepSeq);
    const position = layout.positions.get(stepSeq);
    if (position !== undefined) {
      void flow.current?.setCenter(position.x + NODE_WIDTH / 2, position.y + NODE_HEIGHT / 2, JUMP);
    }
  };
  return (
    <div className="flex flex-col gap-2">
      <div className="flex min-h-8 flex-wrap items-center gap-4">
        <span className="text-xs font-medium">{graph.length === 1 ? '1 node' : `${graph.length} nodes`}</span>
        <Jumps
          what="failed"
          targets={failed}
          icon={<TriangleAlert className="size-3.5" aria-hidden />}
          color="var(--error)"
          onJump={jumpTo}
        />
        <span className="ml-auto inline-flex items-center gap-2">
          {found !== null && (
            <Jumps what="found" targets={found} icon={null} color="var(--foreground)" onJump={jumpTo} key={search} />
          )}
          {found?.length === 0 && <span className="text-xs text-muted-foreground">no node has this name</span>}
          <Search className="size-3.5 text-muted-foreground" aria-hidden />
          <input
            type="search"
            value={search}
            onChange={event => setSearch(event.target.value)}
            placeholder="Find a node"
            aria-label="Find a node by its name"
            className="h-7 w-40 rounded-md border border-hairline-strong bg-transparent px-2 text-xs placeholder:text-muted-foreground"
          />
        </span>
      </div>
      <Drawing legend={[...stepKey(steps), ...edgeKey(graph, stepOf)]}>
        <div
          className="overflow-hidden rounded-xl border border-hairline bg-glass-inset"
          style={{ height: Math.min(MOST_HEIGHT, Math.max(LEAST_HEIGHT, layout.height * layout.zoom + 2 * MARGIN)) }}
          role="group"
          aria-label="The graph of the run"
        >
          <ReactFlow<CardNode>
            nodes={cards}
            edges={edges}
            nodeTypes={NODE_TYPES}
            onInit={instance => {
              flow.current = instance;
            }}
            nodesDraggable={false}
            nodesConnectable={false}
            nodesFocusable={false}
            edgesFocusable={false}
            elementsSelectable={false}
            onlyRenderVisibleElements={graph.length > DRAWS_ALL_UP_TO}
            preventScrolling={false}
            fitView
            fitViewOptions={{ padding: 0.1, maxZoom: 1 }}
            minZoom={0.05}
            proOptions={{ hideAttribution: true }}
            style={CONTROL_COLORS}
          >
            <Background color="var(--hairline)" gap={26} />
            <Controls showInteractive={false} />
          </ReactFlow>
        </div>
      </Drawing>
    </div>
  );
}
