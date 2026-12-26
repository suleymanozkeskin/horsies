// The graph of a workflow run as a drawing: one card for each node, and an
// edge from each node to the nodes that wait for it. A click selects a node, and
// the failed nodes are one click away.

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
import { Drawing, STEP_MARKS } from '@/components/views/marks';
import { TIMELINE_MARKS } from '@/components/views/run-timeline';
import { markStyle, type KeyItem } from '@/components/views/shared';
import { StepMark } from '@/components/views/state-mark';
import { dueText } from '@/components/views/step-table';
import { logDomain, logPct, type LogDomain } from '@/lib/duration-axis';
import { formatMilliseconds } from '@/lib/format-duration';
import { layoutGraph, NODE_HEIGHT, NODE_WIDTH, type GraphLayout } from '@/lib/graph-layout';
import { spansMs, TIMELINE_PHASES, type Span } from '@/lib/run-timeline';
import { statusLabel } from '@/lib/status-utils';
import { instantMs } from '@/lib/time-text';
import { cn } from '@/lib/utils';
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
    case 'KEPT_RUNNING':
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

const LONGEST_CHAIN: KeyItem = {
  label: 'longest chain',
  color: 'var(--longest-chain)',
  style: 'line',
  hint: 'The nodes that decided when the run ended: each one is the last that the next one waited for.',
};

/** The key of the phases that the cards have. */
function phaseKey(spansOf: ReadonlyMap<number, Span[]>): KeyItem[] {
  const present = new Set([...spansOf.values()].flatMap(spans => spans.map(({ phase }) => phase)));
  return TIMELINE_PHASES.filter(phase => present.has(phase)).map(phase => TIMELINE_MARKS[phase]);
}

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

function edgesOf(graph: GraphNode[], stepOf: ReadonlyMap<number, Step>, chain: readonly number[]): Edge[] {
  const nextOf = new Map(chain.slice(0, -1).map((from, place) => [from, chain[place + 1]!]));
  return graph.flatMap(node =>
    node.depends_on.map(edge => {
      const state = edgeState(stepOf.get(edge.from_step_seq) ?? null, edge.allow_failure);
      const isOnChain = nextOf.get(edge.from_step_seq) === node.step_seq;
      return {
        id: `${edge.from_step_seq}-${node.step_seq}`,
        source: String(edge.from_step_seq),
        target: String(node.step_seq),
        zIndex: isOnChain ? 1 : 0,
        style: {
          stroke: isOnChain && state !== 'not met' ? LONGEST_CHAIN.color : EDGE_COLOR[state],
          strokeWidth: isOnChain ? 2.4 : 1.4,
          ...(edge.allow_failure ? { strokeDasharray: '6 4' } : {}),
        },
      };
    })
  );
}

// ---- the cards ----

interface CardData extends Record<string, unknown> {
  node: GraphNode;
  step: Step | null;
  /** The phases of the node, without its wait for other nodes. */
  spans: Span[];
  domain: LogDomain;
  isSelected: boolean;
  /** A search is on, and it does not find this card. */
  isFaded: boolean;
  nowMs: number;
  onSelect: (stepSeq: number) => void;
}

type CardNode = Node<CardData, 'card'>;

const HANDLE_CLASS = '!h-1.5 !w-1.5 !border-0 !bg-hairline-strong';

/** The phases of a node: the length of the bar is the time on a log scale,
 * and each part of it is the share of a phase. */
function PhaseBar({ spans, domain }: { spans: Span[]; domain: LogDomain }): ReactNode {
  const wholeMs = spansMs(spans);
  return (
    <span className="flex h-1 min-w-0 flex-1" aria-hidden>
      <span className="flex h-full overflow-hidden rounded-xs" style={{ width: `${logPct(wholeMs, domain)}%` }}>
        {spans.map(span => (
          <span key={span.fromMs} className="block h-full" style={{ width: `${(spansMs([span]) / wholeMs) * 100}%`, ...markStyle(TIMELINE_MARKS[span.phase]) }} />
        ))}
      </span>
    </span>
  );
}

/** The second line of a card: the error, the retries, or what the node does. */
function cardNote(node: GraphNode, step: Step | null, spans: Span[]): string {
  if (step !== null && step.error_code !== null) {
    return step.error_code;
  }
  const attempts = 1 + spans.filter(({ phase }) => phase === 'retry wait').length;
  return attempts > 1 ? `${attempts} attempts` : (step?.name ?? statusLabel(node.kind));
}

function CardText({ node, step, spans, domain, nowMs }: CardData): ReactNode {
  const time = step === null ? null : cardTime(step, nowMs);
  return (
    <>
      <span className="flex items-center gap-1.5">
        {step !== null && <StepMark state={step.state} />}
        <span className="min-w-0 flex-1 truncate text-left text-xs font-semibold">{node.node_id}</span>
        {node.kind === 'CHILD_WORKFLOW' && <Layers className="size-3.5 shrink-0 text-muted-foreground" aria-hidden />}
      </span>
      <span
        className={cn('truncate text-left text-10 text-muted-foreground', step?.error_code != null && 'border-l-2 border-error bg-surface-muted pl-1 font-mono')}
      >
        {cardNote(node, step, spans)}
      </span>
      <span className="flex h-3 items-center gap-1.5 text-10 text-muted-foreground">
        {spans.length > 0 && <PhaseBar spans={spans} domain={domain} />}
        {time !== null && <span className="ml-auto shrink-0 truncate font-mono">{time}</span>}
      </span>
    </>
  );
}

/** One node: its state, its name, its phases and its time. A click selects it. */
function Card({ data }: NodeProps<CardNode>): ReactNode {
  const { node, step, isSelected, isFaded, nowMs, onSelect } = data;
  const words = cardWords(node, step, nowMs);
  return (
    <>
      <Handle type="target" position={Position.Left} className={HANDLE_CLASS} isConnectable={false} />
      <button
        type="button"
        aria-label={words}
        aria-pressed={isSelected}
        title={words}
        onClick={() => onSelect(node.step_seq)}
        className="nodrag nopan content-surface relative border border-hairline-strong flex flex-col justify-center gap-0.5 rounded-xl px-2.5 hover:brightness-95 focus-visible:outline-2 focus-visible:outline-offset-2 focus-visible:outline-ring"
        style={{
          width: NODE_WIDTH,
          height: NODE_HEIGHT,
          opacity: isFaded ? 0.35 : step?.state === 'SKIPPED' ? 0.62 : 1,
          ...(isSelected ? { outline: '2px solid var(--ring)', outlineOffset: 1 } : {}),
        }}
        data-state={step?.state}
      >
        <CardText {...data} />
      </button>
      <Handle type="source" position={Position.Right} className={HANDLE_CLASS} isConnectable={false} />
    </>
  );
}

const NODE_TYPES = { card: Card };

/** What the cards have in common. */
interface CardsLook {
  spansOf: ReadonlyMap<number, Span[]>;
  domain: LogDomain;
  selected: number | null;
  /** The nodes that the search found. `null`: no search is on. */
  found: ReadonlySet<number> | null;
  nowMs: number;
  onSelect: (stepSeq: number) => void;
}

function cardsOf(graph: GraphNode[], stepOf: ReadonlyMap<number, Step>, layout: GraphLayout, look: CardsLook): CardNode[] {
  const { spansOf, domain, selected, found, nowMs, onSelect } = look;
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
      spans: spansOf.get(node.step_seq) ?? [],
      domain,
      isSelected: node.step_seq === selected,
      isFaded: found !== null && !found.has(node.step_seq),
      nowMs,
      onSelect,
    },
  }));
}

// ---- the jumps ----

/** The place of a jump in a list that goes round. */
export const wrapped = (at: number, count: number): number => ((at % count) + count) % count;

/** Steps through `targets` one by one. While none of them is selected, it is
 * the count alone, and a click selects the first one. Nothing shows for no
 * target. */
function Jumps({
  what,
  targets,
  selected,
  icon,
  color,
  onJump,
}: {
  what: string;
  targets: number[];
  selected: number | null;
  icon: ReactNode;
  color: string;
  onJump: (stepSeq: number) => void;
}): ReactNode {
  if (targets.length === 0) {
    return null;
  }
  const jump = (to: number): void => onJump(targets[wrapped(to, targets.length)]!);
  const place = targets.findIndex(stepSeq => stepSeq === selected);
  const count = (
    <>
      {icon}
      {targets.length} {what}
    </>
  );
  if (place === -1) {
    return (
      <Button variant="ghost" size="sm" className="h-7 gap-1.5 px-1.5 text-xs font-medium" style={{ color }} title={`Select the first ${what} node`} onClick={() => jump(0)}>
        {count}
      </Button>
    );
  }
  return (
    <span className="inline-flex items-center gap-1 text-xs">
      <span className="inline-flex items-center gap-1.5 px-1.5 font-medium" style={{ color }}>
        {count}
      </span>
      <Button variant="ghost" size="icon" className="size-6" aria-label={`Previous ${what} node`} onClick={() => jump(place - 1)}>
        <ChevronLeft />
      </Button>
      <span className="text-muted-foreground tabular-nums">
        {place + 1}/{targets.length}
      </span>
      <Button variant="ghost" size="icon" className="size-6" aria-label={`Next ${what} node`} onClick={() => jump(place + 1)}>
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

/** `spansOf`: the phases of each node. `chain`: the longest chain. */
export function RunGraph({
  graph,
  steps,
  spansOf,
  chain,
  nowMs,
  selected,
  onSelect,
}: {
  graph: GraphNode[];
  steps: Step[];
  spansOf: ReadonlyMap<number, Span[]>;
  chain: readonly number[];
  nowMs: number;
  selected: number | null;
  onSelect: (stepSeq: number) => void;
}): ReactNode {
  const flow = useRef<ReactFlowInstance<CardNode> | null>(null);
  const [search, setSearch] = useState('');
  const stepOf = useMemo(() => new Map(steps.map(step => [step.step_seq, step])), [steps]);
  const layout = useMemo(() => layoutGraph(graph), [graph]);
  const edges = useMemo(() => edgesOf(graph, stepOf, chain), [graph, stepOf, chain]);
  const found = useMemo(() => foundNodes(graph, search), [graph, search]);
  const cards = useMemo(() => {
    const domain = logDomain([...spansOf.values()].reduce((longest, spans) => Math.max(longest, spansMs(spans)), 0));
    return cardsOf(graph, stepOf, layout, { spansOf, domain, selected, found: found === null ? null : new Set(found), nowMs, onSelect });
  }, [graph, stepOf, layout, spansOf, selected, found, nowMs, onSelect]);
  const failed = steps.filter(step => step.state === 'FAILED').map(step => step.step_seq);
  const jumpTo = (stepSeq: number): void => {
    onSelect(stepSeq);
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
          selected={selected}
          icon={<TriangleAlert className="size-3.5" aria-hidden />}
          color="var(--error)"
          onJump={jumpTo}
        />
        <span className="ml-auto inline-flex items-center gap-2">
          {found !== null && (
            <Jumps what="found" targets={found} selected={selected} icon={null} color="var(--foreground)" onJump={jumpTo} />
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
      <Drawing legend={[...phaseKey(spansOf), ...(chain.length > 1 ? [LONGEST_CHAIN] : []), ...edgeKey(graph, stepOf)]}>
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
            fitViewOptions={{ padding: 0.03, maxZoom: 1 }}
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
