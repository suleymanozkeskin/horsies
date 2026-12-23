// The drawing of a graph run: its nodes as a graph or on a timeline, with the
// chain of nodes that decided how long the run took.

import { lazy, Suspense, useMemo, useState, type ReactNode } from 'react';

import { useQueries, useQuery, type UseQueryResult } from '@tanstack/react-query';

import { ToggleGroup, ToggleGroupItem } from '@/components/ui/toggle-group';
import { ErrorState } from '@/components/views/error-state';
import { STEP_MARKS } from '@/components/views/marks';
import { NodePanel } from '@/components/views/node-panel';
import type { RunToOpen } from '@/components/views/run-trail';
import { RunTimeline, TIMELINE_MARKS, type ChildToggle } from '@/components/views/run-timeline';
import { errorText, Key } from '@/components/views/shared';
import { StepMark } from '@/components/views/state-mark';
import { nodeNames } from '@/components/views/step-table';
import { formatMilliseconds } from '@/lib/format-duration';
import { longestChain } from '@/lib/longest-chain';
import { LIVE_DETAIL_REFRESH_MS, whileLive } from '@/lib/refresh-timers';
import { drawingNow, phaseTotals, stepSpans, workSpans, type ChildTimes, type Span } from '@/lib/run-timeline';
import { getStepTiming, getWorkflow } from '@/services/api';
import type { GraphNode, Step, StepTiming, WorkflowDetail } from '@/types/api';
import { STEP_STATES } from '@/types/server-codes';

// The library of the graph is large, so only a run with a graph loads it.
const RunGraph = lazy(() => import('@/components/views/run-graph').then(module => ({ default: module.RunGraph })));

const VIEWS = ['graph', 'timeline'] as const;
type View = (typeof VIEWS)[number];

/** Engine tuning: up to this many child runs, the timeline shows the steps of
 * each one at once. Each costs two reads. With more, a click opens one. */
const OPEN_CHILDREN = 3;

function ViewSwitch({ view, onView }: { view: View; onView: (view: View) => void }): ReactNode {
  return (
    <ToggleGroup
      type="single"
      value={view}
      onValueChange={next => VIEWS.filter(each => each === next).forEach(onView)}
      variant="segment"
      size="segment"
      className="segment-track gap-0.5 rounded-full p-0.75"
      aria-label="Drawing"
    >
      {VIEWS.map(each => (
        <ToggleGroupItem key={each} value={each} className="px-3">
          {each}
        </ToggleGroupItem>
      ))}
    </ToggleGroup>
  );
}

/** How many nodes each state has: also the key of the signs of the nodes. */
function StepCounts({ steps }: { steps: Step[] }): ReactNode {
  const counts = STEP_STATES.map(state => ({ state, count: steps.filter(step => step.state === state).length }));
  return (
    <ul className="flex flex-wrap gap-x-4 gap-y-1 text-xs" aria-label="Nodes by state">
      {counts
        .filter(({ count }) => count > 0)
        .map(({ state, count }) => (
          <li key={state} className="inline-flex items-center gap-1.5">
            <StepMark state={state} />
            <span className="font-semibold tabular-nums">{count}</span>
            <span className="text-muted-foreground">{STEP_MARKS[state].label}</span>
          </li>
        ))}
    </ul>
  );
}

/** What the longest chain spent its time on, the longest first. */
function ChainTotals({ spans }: { spans: Span[] }): ReactNode {
  const totals = phaseTotals(spans).sort((a, b) => b.ms - a.ms);
  return (
    <div className="flex flex-wrap items-center gap-x-4 gap-y-1 text-xs" role="group" aria-label="Longest chain">
      <span className="text-muted-foreground">longest chain</span>
      <Key items={totals.map(({ phase, ms }) => ({ ...TIMELINE_MARKS[phase], value: formatMilliseconds(ms) }))} />
    </div>
  );
}

const isShown = <T,>(query: UseQueryResult<T>): query is UseQueryResult<T> & { data: T } => query.data !== undefined;

/** The steps of the opened child runs, and the switch that opens one. */
function useChildRuns(steps: Step[]): { childTimes: ChildTimes; toggle: ChildToggle } {
  const [switched, setSwitched] = useState<ReadonlySet<string>>(new Set());
  const all = steps.flatMap(step => (step.child_workflow_run_id === null ? [] : [step.child_workflow_run_id]));
  const isOpen = (runId: string): boolean => switched.has(runId) !== all.length <= OPEN_CHILDREN;
  const open = all.filter(isOpen);
  const details = useQueries({
    queries: open.map(runId => ({ queryKey: ['workflow', runId] as const, queryFn: () => getWorkflow(runId) })),
  });
  const timings = useQueries({
    queries: open.map(runId => ({ queryKey: ['workflow-timing', runId] as const, queryFn: () => getStepTiming(runId) })),
  });
  const childTimes: ChildTimes = new Map(
    open.flatMap((runId, place) => {
      const detail = details[place]!;
      const timing = timings[place]!;
      return isShown(detail) && isShown(timing) ? [[runId, { detail: detail.data, timing: timing.data }] as const] : [];
    })
  );
  const onToggle = (runId: string): void =>
    setSwitched(before => new Set(before.has(runId) ? [...before].filter(each => each !== runId) : [...before, runId]));
  return { childTimes, toggle: { isOpen, onToggle } };
}

function TimelineOfNodes({ detail, timing, chain, nowMs, onOpen }: { detail: WorkflowDetail; timing: StepTiming; chain: readonly number[]; nowMs: number; onOpen: (run: RunToOpen) => void }): ReactNode {
  const { childTimes, toggle } = useChildRuns(detail.steps);
  return <RunTimeline detail={detail} timing={timing} nowMs={nowMs} onOpen={onOpen} nodes={{ chain: new Set(chain), childTimes, toggle }} />;
}

function Nodes({ detail, graph, timing, nowMs, onOpen }: { detail: WorkflowDetail; graph: GraphNode[]; timing: StepTiming; nowMs: number; onOpen: (run: RunToOpen) => void }): ReactNode {
  const { steps } = detail;
  const [view, setView] = useState<View>('graph');
  const [chosen, setChosen] = useState<number | null>(null);
  const stepOf = useMemo(() => new Map(steps.map(step => [step.step_seq, step])), [steps]);
  const chain = useMemo(() => longestChain(graph, stepOf), [graph, stepOf]);
  const spansOf = useMemo(() => {
    const times = new Map(timing.steps.map(step => [step.step_seq, step]));
    return new Map(steps.map(step => [step.step_seq, workSpans(stepSpans(step, times.get(step.step_seq), nowMs))]));
  }, [steps, timing, nowMs]);
  // Until the reader selects a node, the panel shows the first one that failed.
  const selected = chosen ?? steps.find(step => step.state === 'FAILED')?.step_seq ?? null;
  const node = graph.find(each => each.step_seq === selected);
  return (
    <div className="flex flex-col gap-4">
      <div className="flex flex-wrap items-center gap-x-5 gap-y-2">
        <ViewSwitch view={view} onView={setView} />
        <StepCounts steps={steps} />
      </div>
      {chain.length > 0 && <ChainTotals spans={chain.flatMap(stepSeq => spansOf.get(stepSeq) ?? [])} />}
      {view === 'timeline' ? (
        <TimelineOfNodes detail={detail} timing={timing} chain={chain} nowMs={nowMs} onOpen={onOpen} />
      ) : (
        <Suspense fallback={<p className="text-sm text-muted-foreground">Loading the graph…</p>}>
          <RunGraph graph={graph} steps={steps} spansOf={spansOf} chain={chain} nowMs={nowMs} selected={selected} onSelect={setChosen} />
          {node !== undefined && <NodePanel node={node} step={stepOf.get(node.step_seq) ?? null} names={nodeNames(graph)} onOpen={onOpen} />}
        </Suspense>
      )}
    </div>
  );
}

export function GraphPart({ detail, graph, nowMs, onOpen }: { detail: WorkflowDetail; graph: GraphNode[]; nowMs: number; onOpen: (run: RunToOpen) => void }): ReactNode {
  const runId = detail.run.workflow_run_id;
  const query = useQuery({
    queryKey: ['workflow-timing', runId],
    queryFn: () => getStepTiming(runId),
    refetchInterval: whileLive(detail.run.ended_at === null, LIVE_DETAIL_REFRESH_MS),
  });
  if (query.error !== null) {
    return <ErrorState message={errorText(query.error)} onRetry={() => void query.refetch()} />;
  }
  return query.data === undefined ? (
    <p className="text-sm text-muted-foreground">Loading the times…</p>
  ) : (
    <Nodes detail={detail} graph={graph} timing={query.data} nowMs={drawingNow(nowMs, detail, query.data)} onOpen={onOpen} />
  );
}
