// The detail of one workflow run: its facts, where its code stands, what
// holds it, its steps and nodes, and the turns that ran it.

import { lazy, Suspense, type ReactNode } from 'react';

import { useQuery } from '@tanstack/react-query';

import { Hint } from '@/components/ui/hint';
import { NoteLine } from '@/components/ui/note-line';
import { CommandButton } from '@/components/views/command-button';
import { EndHooks } from '@/components/views/end-hooks';
import { ErrorState } from '@/components/views/error-state';
import { Drawing, SegmentBar, stepKey, StepStrip, type Segment } from '@/components/views/marks';
import { OpenWaits } from '@/components/views/open-waits';
import { PublishedValues } from '@/components/views/published-values';
import { RunButton, type RunToOpen } from '@/components/views/run-trail';
import { errorText, ShortId, shortIdText, StateChip, type KeyItem } from '@/components/views/shared';
import { Signals } from '@/components/views/signals';
import { nodeNames, StepTable } from '@/components/views/step-table';
import { valueText } from '@/components/views/task-detail';
import { WakeUpTurns } from '@/components/views/wake-up-turns';
import { useMeta } from '@/hooks/use-meta';
import { useNow } from '@/hooks/use-now';
import { formatRelative, formatTime } from '@/lib/format-duration';
import { LIVE_DETAIL_REFRESH_MS, whileLive } from '@/lib/refresh-timers';
import { statusLabel } from '@/lib/status-utils';
import { instantMs } from '@/lib/time-text';
import { commandWorkflow, getWorkflow } from '@/services/api';
import type {
  GraphNode,
  SegmentFillWarning,
  Step,
  WorkflowCommand,
  WorkflowDetail,
  WorkflowForm,
  WorkflowRun,
} from '@/types/api';

export const FORM_LABEL: Record<WorkflowForm, string> = {
  GRAPH: 'graph',
  DURABLE_FUNCTION: 'durable function',
};

// ---- where the code stands ----

const CODE_STAGES = ['waiting', 'queued', 'running'] as const;
/** Where the code of an open run stands. */
export type CodeStage = (typeof CODE_STAGES)[number];

const CODE_STAGE_HINTS: Record<CodeStage, string> = {
  waiting: 'The run waits for a step, a signal or a time. It holds no seat.',
  queued: 'The run can go on. Its next turn waits for a worker with a free seat.',
  running: 'A worker runs a turn of the run now.',
};

/** What runs in a turn: the code of a durable function, or the engine that
 * moves a graph on. */
const TURN_SUBJECT: Record<WorkflowForm, string> = { DURABLE_FUNCTION: 'code', GRAPH: 'engine' };

/** Where the code of `run` stands at `nowMs`. `null`: the run ended, or a
 * quarantine or a pause holds it and no turn is queued. A wake-up that is due
 * later is a timer: the code waits until then. */
export function codeStage(run: WorkflowRun, nowMs: number): CodeStage | null {
  if (run.ended_at !== null) {
    return null;
  }
  if (run.wake_up === null) {
    return run.quarantine_reason === null && run.pause_reason === null ? 'waiting' : null;
  }
  switch (run.wake_up.queue_state) {
    case 'CLAIMED':
      return 'running';
    case 'WAITS_FOR_LIMIT_PLACE':
      return 'queued';
    case 'ARRIVES_WHEN_DUE':
      return 'waiting';
    case 'WAITING':
      return instantMs(run.wake_up.due_at) > nowMs ? 'waiting' : 'queued';
  }
}

/** What stands next to the stage: the worker, or the time of the next turn. */
function codeStageDetail(run: WorkflowRun, stage: CodeStage): string | null {
  const wakeUp = run.wake_up;
  if (wakeUp === null) {
    return null;
  }
  switch (stage) {
    case 'running':
      return wakeUp.worker_id === null ? null : `on worker ${wakeUp.worker_id}`;
    case 'waiting':
      return `next turn ${formatRelative(wakeUp.due_at)}`;
    case 'queued':
      return wakeUp.queue_state === 'WAITS_FOR_LIMIT_PLACE'
        ? 'waits for a place of its run limit'
        : `due ${formatRelative(wakeUp.due_at)}`;
  }
}

/** The three stages of the code in a row, with the current one marked. */
function CodeLine({ run }: { run: WorkflowRun }): ReactNode {
  const stage = codeStage(run, useNow());
  if (stage === null) {
    return null;
  }
  const detail = codeStageDetail(run, stage);
  return (
    <div className="flex flex-wrap items-center gap-2 text-sm">
      <span className="text-muted-foreground">{TURN_SUBJECT[run.form]}</span>
      <ol className="flex items-center gap-1" aria-label={`${TURN_SUBJECT[run.form]}: ${stage}`}>
        {CODE_STAGES.map(each => (
          <li key={each} aria-current={each === stage ? 'step' : undefined}>
            <Hint
              text={CODE_STAGE_HINTS[each]}
              className={`inline-flex items-center rounded-full border px-2 py-0.5 text-xs ${
                each === stage
                  ? 'border-info bg-info font-semibold text-background'
                  : 'border-hairline-strong text-muted-foreground'
              }`}
            >
              {each}
            </Hint>
          </li>
        ))}
      </ol>
      {detail !== null && <span className="text-xs text-muted-foreground">{detail}</span>}
    </div>
  );
}

// ---- what holds the run ----

/** The line of the quarantine that holds the run; `null` when none does. */
export function quarantineLine(run: WorkflowRun): string | null {
  return run.quarantine_reason === null
    ? null
    : `Quarantined: ${statusLabel(run.quarantine_reason)}. An operator unblocks it after the cause is fixed.`;
}

/** The lines that say what else holds the run, or what it holds. A run that moves has none. */
export function holdLines(run: WorkflowRun): string[] {
  const lines: string[] = [];
  if (run.limit_place_warning !== null) {
    lines.push(run.limit_place_warning);
  }
  if (run.wait_summary !== null) {
    lines.push(run.wait_summary);
  }
  if (run.pause_reason !== null && run.ended_at === null) {
    lines.push(`Paused by ${statusLabel(run.pause_reason)}: nothing new starts; running work finishes.`);
  }
  if (run.limit_place === 'WAITS_FOR_PLACE') {
    lines.push('Waits for a place of its run limit.');
  }
  return lines;
}

function Holds({ run }: { run: WorkflowRun }): ReactNode {
  const quarantine = quarantineLine(run);
  const lines = holdLines(run);
  if (quarantine === null && lines.length === 0) {
    return null;
  }
  return (
    <div className="flex flex-col gap-1.5">
      {quarantine !== null && <NoteLine view={{ tone: 'warning', text: quarantine }} />}
      {run.quarantine_detail !== null && (
        <pre
          className="overflow-x-auto rounded-md bg-glass-inset px-3 py-2 font-mono text-xs whitespace-pre-wrap"
          aria-label="Quarantine detail"
        >
          {run.quarantine_detail}
        </pre>
      )}
      {lines.map(line => (
        <NoteLine key={line} view={{ tone: 'warning', text: line }} />
      ))}
    </div>
  );
}

// ---- the fill of the segment ----

const SEGMENT_KEY: KeyItem[] = [
  { label: 'used', color: 'var(--warning)', hint: 'Steps that the segment holds.' },
  {
    label: 'free',
    color: 'var(--muted-foreground)',
    style: 'outline',
    hint: 'Steps that the segment can still take. At the limit the run is quarantined; a new segment starts at zero.',
  },
];

export function segmentSegments(warning: SegmentFillWarning): Segment[] {
  const used = Math.min(warning.steps_used, warning.step_limit);
  const free = warning.step_limit - used;
  return [
    {
      label: 'used',
      share: used / warning.step_limit,
      color: 'var(--warning)',
      hint: `Segment ${warning.segment} holds ${warning.steps_used} of its ${warning.step_limit} steps.`,
    },
    {
      label: 'free',
      share: free / warning.step_limit,
      color: 'var(--surface-muted)',
      hint: `${free} more steps, then the run is quarantined.`,
    },
  ];
}

function SegmentFill({ warning }: { warning: SegmentFillWarning }): ReactNode {
  const words = `segment ${warning.segment}: ${warning.steps_used} of ${warning.step_limit} steps`;
  return (
    <Drawing legend={SEGMENT_KEY}>
      <div className="flex max-w-xl items-center gap-3">
        <div className="flex-1">
          <SegmentBar segments={segmentSegments(warning)} label={words} />
        </div>
        <span className="text-xs tabular-nums">{words}</span>
      </div>
    </Drawing>
  );
}

// ---- the facts ----

function Fact({ name, children }: { name: string; children: ReactNode }): ReactNode {
  return (
    <>
      <dt className="text-muted-foreground">{name}</dt>
      <dd>{children}</dd>
    </>
  );
}

function RunKey({ run }: { run: WorkflowRun }): ReactNode {
  if (run.idempotency_key_erased) {
    return (
      <Hint text="The run has a key, but the encryption key of its run tree was destroyed, so nobody can read it.">
        <span className="text-muted-foreground">erased</span>
      </Hint>
    );
  }
  return run.idempotency_key === null ? (
    <span className="text-muted-foreground">none</span>
  ) : (
    <span className="font-mono text-xs break-all">{run.idempotency_key}</span>
  );
}

function When({ at }: { at: string }): ReactNode {
  return <Hint text={formatRelative(at)}>{formatTime(at)}</Hint>;
}

function Facts({ run, onOpen }: { run: WorkflowRun; onOpen: (run: RunToOpen) => void }): ReactNode {
  const parentId = run.parent_workflow_run_id;
  return (
    <dl className="grid grid-cols-[max-content_1fr] gap-x-4 gap-y-1 text-sm">
      <Fact name="form">
        {FORM_LABEL[run.form]}, version {run.version}
      </Fact>
      <Fact name="run key">
        <RunKey run={run} />
      </Fact>
      {parentId !== null && (
        <Fact name="parent">
          <RunButton
            run={{ kind: 'WORKFLOW_RUN', runId: parentId, label: `run ${shortIdText(parentId)}` }}
            onOpen={onOpen}
          >
            Open parent run {shortIdText(parentId)}
          </RunButton>
        </Fact>
      )}
      <Fact name="started">
        <When at={run.started_at} />
      </Fact>
      <Fact name="deadline">
        {run.deadline === null ? <span className="text-muted-foreground">none</span> : <When at={run.deadline} />}
      </Fact>
      {run.ended_at !== null && (
        <Fact name="ended">
          <When at={run.ended_at} />
        </Fact>
      )}
      <Fact name="open / failed steps">
        {run.open_steps} / {run.failed_steps}
      </Fact>
      {run.wake_up_counters.crash_count > 0 && (
        <Fact name="crashes">
          <Hint text="Turns that the code of this run stopped, since the last good one. At the crash limit the run is quarantined.">
            <span style={{ color: 'var(--warning-dark)' }}>{run.wake_up_counters.crash_count}</span>
          </Hint>
        </Fact>
      )}
      {run.result !== null && <Fact name="result">{valueText(run.result)}</Fact>}
      {run.failure !== null && (
        <Fact name="failure">
          <span className="font-mono">{run.failure.code}</span>
          {run.failure.message !== null && `: ${run.failure.message}`}
        </Fact>
      )}
    </dl>
  );
}

// ---- the panel ----

/** One part of the detail under its heading. */
function Part({ title, children }: { title: string; children: ReactNode }): ReactNode {
  return (
    <div className="flex flex-col gap-2">
      <h3 className="text-sm font-semibold">{title}</h3>
      {children}
    </div>
  );
}

const REFRESH_KEYS = ['workflow', 'workflows', 'quarantines'] as const;

function Commands({ run }: { run: WorkflowRun }): ReactNode {
  const { meta } = useMeta();
  const canAct = meta?.actions === 'ENABLED' && meta.can_act;
  const allowed = (command: WorkflowCommand): boolean => canAct && run.allowed_commands.includes(command);
  const id = run.workflow_run_id;
  return (
    <>
      <CommandButton
        label="Pause"
        hint="Nothing new starts; running work finishes."
        enabled={allowed('PAUSE')}
        send={reason => commandWorkflow(id, 'pause', reason, null)}
        refreshKeys={REFRESH_KEYS}
      />
      <CommandButton
        label="Resume"
        hint="Resume a paused or quarantined run."
        enabled={allowed('RESUME')}
        send={reason => commandWorkflow(id, 'resume', reason, null)}
        refreshKeys={REFRESH_KEYS}
      />
      <CommandButton
        label="Unblock"
        hint="Lift this quarantine after its cause is fixed. The run goes on where it stood."
        enabled={allowed('UNBLOCK') && run.quarantine_id !== null}
        send={reason => commandWorkflow(id, 'unblock', reason, run.quarantine_id)}
        refreshKeys={REFRESH_KEYS}
      />
      <CommandButton
        label="Cancel"
        hint="End the run as cancelled. Steps that wait are stopped; running steps finish."
        enabled={allowed('CANCEL')}
        send={reason => commandWorkflow(id, 'cancel', reason, null)}
        refreshKeys={REFRESH_KEYS}
      />
      <CommandButton
        label="Fail"
        hint="End the run as failed. Steps that wait are stopped; running steps finish."
        enabled={allowed('FAIL')}
        send={reason => commandWorkflow(id, 'fail', reason, null)}
        refreshKeys={REFRESH_KEYS}
      />
    </>
  );
}

/** The drawing library loads with the first graph, not with the page. */
const RunGraph = lazy(() => import('@/components/views/run-graph').then(module => ({ default: module.RunGraph })));

/** The steps of a run as a drawing: the graph of its nodes, or the strip of
 * its steps in the order of the record. */
function StepDrawing({
  steps,
  graph,
  onOpen,
}: {
  steps: Step[];
  graph: GraphNode[] | null;
  onOpen: (run: RunToOpen) => void;
}): ReactNode {
  return graph === null ? (
    <Drawing legend={stepKey(steps)}>
      <StepStrip steps={steps} onOpen={onOpen} />
    </Drawing>
  ) : (
    <Suspense fallback={<p className="text-sm text-muted-foreground">Loading the graph…</p>}>
      <RunGraph graph={graph} steps={steps} onOpen={onOpen} />
    </Suspense>
  );
}

/** Says which steps the lists hold, for a run whose ended segments have more. */
function EarlierSegments({ segment }: { segment: number }): ReactNode {
  const earlier = segment - 1;
  const left = earlier === 1 ? 'earlier segment' : `${earlier.toLocaleString()} earlier segments`;
  return (
    <p className="text-xs text-muted-foreground">
      The steps of segment {segment.toLocaleString()}. The steps of the {left} are not shown.
    </p>
  );
}

export function WorkflowDetailBody({
  detail,
  onOpen,
}: {
  detail: WorkflowDetail;
  onOpen: (run: RunToOpen) => void;
}): ReactNode {
  const { run, steps, steps_truncated, graph, open_waits, signals, published_values, end_hooks } = detail;
  const ended = run.ended_at !== null;
  return (
    <section className="content-surface flex flex-col gap-4 rounded-xl p-4" aria-label="Workflow run detail">
      <header className="flex flex-wrap items-center gap-3">
        <h2 className="font-mono text-base font-semibold">{run.workflow_name}</h2>
        <StateChip state={run.state} hint="The state of the run." />
        <ShortId id={run.workflow_run_id} />
        <Commands run={run} />
      </header>
      <CodeLine run={run} />
      {open_waits.length > 0 && <OpenWaits waits={open_waits} names={nodeNames(graph ?? [])} />}
      <Holds run={run} />
      {published_values.length > 0 && <PublishedValues values={published_values} />}
      <Facts run={run} onOpen={onOpen} />
      {run.segment_fill_warning !== null && <SegmentFill warning={run.segment_fill_warning} />}
      {(steps.length > 0 || steps_truncated) && (
        <Part title={graph === null ? 'Steps' : 'Nodes'}>
          {steps_truncated && run.segment !== null && <EarlierSegments segment={run.segment} />}
          {steps.length > 0 && (
            <>
              <StepDrawing steps={steps} graph={graph} onOpen={onOpen} />
              <StepTable steps={steps} graph={graph} onOpen={onOpen} />
            </>
          )}
        </Part>
      )}
      {signals.length > 0 && (
        <Part title="Signals">
          <Signals signals={signals} truncated={detail.signals_truncated} runEnded={ended} />
        </Part>
      )}
      {end_hooks.length > 0 && (
        <Part title="End hooks">
          <EndHooks hooks={end_hooks} onOpen={onOpen} />
        </Part>
      )}
      <Part title="Turns">
        <WakeUpTurns turns={detail.wake_ups} truncated={detail.wake_ups_truncated} />
      </Part>
    </section>
  );
}

export function WorkflowDetailPanel({
  runId,
  onOpen,
}: {
  runId: string;
  onOpen: (run: RunToOpen) => void;
}): ReactNode {
  const query = useQuery({
    queryKey: ['workflow', runId],
    queryFn: () => getWorkflow(runId),
    refetchInterval: ({ state }) =>
      whileLive(state.data?.run.ended_at === null, LIVE_DETAIL_REFRESH_MS),
  });
  if (query.error !== null) {
    return <ErrorState message={errorText(query.error)} onRetry={() => void query.refetch()} />;
  }
  if (query.data === undefined) {
    return <p className="p-4 text-sm text-muted-foreground">Loading…</p>;
  }
  return <WorkflowDetailBody detail={query.data} onOpen={onOpen} />;
}
