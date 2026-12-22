// The drawings of the views. Each one has a pure model (a function from the
// facts to the segments) and a component that draws the segments. Every mark
// has a hint; every drawing is shown with its key.

import type { ReactNode } from 'react';

import { Hint } from '@/components/ui/hint';
import type { RunToOpen } from '@/components/views/run-trail';
import { Key, markStyle, type KeyItem } from '@/components/views/shared';
import { statusLabel } from '@/lib/status-utils';
import type { Attempt, ChildFacts, Step, StepState } from '@/types/api';
import { STEP_STATES } from '@/types/server-codes';

/** One drawn segment: its share of the bar, its color, and the words for it. */
export interface Segment {
  label: string;
  share: number;
  color: string;
  hint: string;
}

/** A share, as a width in percent, never below the sliver that stays visible. */
const MIN_VISIBLE_PERCENT = 1.5;

function widthOf(share: number): string {
  return `${Math.max(share * 100, share > 0 ? MIN_VISIBLE_PERCENT : 0)}%`;
}

export function SegmentBar({ segments, label }: { segments: Segment[]; label: string }): ReactNode {
  return (
    <div
      role="img"
      aria-label={label}
      className="flex h-3 w-full overflow-hidden rounded-full bg-surface-muted"
    >
      {segments
        .filter(segment => segment.share > 0)
        .map(segment => (
          // The hint is the flex item, so the width is on it: a width on a
          // child of it would be a share of the child's own size.
          <Hint
            key={segment.label}
            text={segment.hint}
            className="block h-full"
            style={{ width: widthOf(segment.share), background: segment.color, minWidth: 4 }}
          />
        ))}
    </div>
  );
}

// ---- run limit occupancy ----

/** The places of one run limit: held, free, and the waiters beyond them. */
export interface OccupancyModel {
  segments: Segment[];
  waiters: number;
  full: boolean;
}

export function occupancyModel(maxOpen: number, holders: number, waiters: number): OccupancyModel {
  const held = Math.min(holders, maxOpen);
  const free = Math.max(maxOpen - held, 0);
  return {
    segments: [
      {
        label: 'held',
        share: held / maxOpen,
        color: 'var(--info)',
        hint: `${held} of ${maxOpen} places are held by running or ready runs.`,
      },
      {
        label: 'free',
        share: free / maxOpen,
        color: 'var(--surface-muted)',
        hint: `${free} of ${maxOpen} places are free.`,
      },
    ],
    waiters,
    full: held >= maxOpen,
  };
}

export const OCCUPANCY_KEY: KeyItem[] = [
  { label: 'held place', color: 'var(--info)', hint: 'A place that a run holds from its take to its end.' },
  {
    label: 'free place',
    color: 'var(--muted-foreground)',
    style: 'outline',
    hint: 'A place that the next run can take.',
  },
  {
    label: 'waiting',
    color: 'var(--warning)',
    hint: 'Runs in the wait line of the limit: every place is held. Shown as a count.',
  },
];

export function Occupancy({
  maxOpen,
  holders,
  waiters,
}: {
  maxOpen: number;
  holders: number;
  waiters: number;
}): ReactNode {
  const model = occupancyModel(maxOpen, holders, waiters);
  return (
    <div className="flex min-w-48 items-center gap-2">
      <div className="flex-1">
        <SegmentBar
          segments={model.segments}
          label={`${holders} of ${maxOpen} places held, ${waiters} waiting`}
        />
      </div>
      <span className="font-mono text-xs tabular-nums">
        {Math.min(holders, maxOpen)}/{maxOpen}
      </span>
      {waiters > 0 && (
        <Hint text={`${waiters} runs wait for a place.`}>
          <span
            className="rounded-full px-1.5 text-xs font-medium"
            style={{ background: 'var(--warning-bg)', color: 'var(--warning-dark)' }}
          >
            {waiters} waiting
          </span>
        </Hint>
      )}
    </div>
  );
}

// ---- worker seats ----

export function seatSegments(seats: {
  isolated: number;
  shared_async: number;
  shared_thread: number;
  down: number;
}): Segment[] {
  const total = seats.isolated + seats.shared_async + seats.shared_thread + seats.down;
  const share = (count: number): number => (total === 0 ? 0 : count / total);
  return [
    {
      label: 'isolated',
      share: share(seats.isolated),
      color: 'var(--info)',
      hint: `${seats.isolated} seats run one attempt in a process of their own.`,
    },
    {
      label: 'shared async',
      share: share(seats.shared_async),
      color: 'var(--success)',
      hint: `${seats.shared_async} seats run attempts as tasks of one shared process.`,
    },
    {
      label: 'shared thread',
      share: share(seats.shared_thread),
      color: 'var(--chart-4)',
      hint: `${seats.shared_thread} seats run attempts on threads of one shared process.`,
    },
    {
      label: 'down',
      share: share(seats.down),
      color: 'var(--error)',
      hint: `${seats.down} seats are out of service: a seat defect, or a draining child process.`,
    },
  ];
}

export const SEAT_KEY: KeyItem[] = [
  { label: 'isolated', color: 'var(--info)', hint: 'Seats that run one attempt in its own process.' },
  { label: 'shared async', color: 'var(--success)', hint: 'Seats of a shared process that run async attempts.' },
  { label: 'shared thread', color: 'var(--chart-4)', hint: 'Seats of a shared process that run attempts on threads.' },
  { label: 'down', color: 'var(--error)', hint: 'Seats out of service.' },
];

export function SeatBar({
  seats,
}: {
  seats: { isolated: number; shared_async: number; shared_thread: number; down: number };
}): ReactNode {
  return <SegmentBar segments={seatSegments(seats)} label="Seats by mode" />;
}

/** The child states as one line of facts: how many serve, close, drain, or are killed. */
export function childCounts(children: ChildFacts[]): Record<ChildFacts['state'], number> {
  const counts = { SERVING: 0, CLOSING: 0, DRAINING: 0, KILLED: 0 };
  for (const child of children) {
    counts[child.state] += 1;
  }
  return counts;
}

// ---- steps of a workflow run ----

/** The mark of each step state: its cell in the strip and its entry in the key. */
export const STEP_MARKS: Record<StepState, KeyItem> = {
  PENDING: {
    label: 'pending',
    color: 'var(--muted-foreground)',
    style: 'outline',
    hint: 'Waits for its dependencies.',
  },
  READY: { label: 'ready', color: 'var(--info-light)', hint: 'Every dependency is met; not started.' },
  STARTED: { label: 'started', color: 'var(--info)', hint: 'The step runs, or the run waits on it.' },
  SUCCEEDED: { label: 'succeeded', color: 'var(--success)', hint: 'The step ended with a value.' },
  FAILED: { label: 'failed', color: 'var(--error)', hint: 'The step ended with an error.' },
  SKIPPED: {
    label: 'skipped',
    color: 'var(--muted-foreground)',
    style: 'hatched',
    hint: 'The step never runs: its join rule cannot be met any more.',
  },
  CANCELLED: { label: 'cancelled', color: 'var(--cancelled)', hint: 'The step was stopped.' },
  RELEASED: {
    label: 'released',
    color: 'var(--warning)',
    hint: 'A child run that this run no longer waits for: the child goes on.',
  },
};

/** The key of the states that `steps` have, in the order of the states. */
export function stepKey(steps: Step[]): KeyItem[] {
  const present = new Set(steps.map(step => step.state));
  return STEP_STATES.filter(state => present.has(state)).map(state => STEP_MARKS[state]);
}

/** The run that a step works through: its child run or its task run. */
export function runOfStep(step: Step): RunToOpen | null {
  const label = step.node_id ?? `step ${step.step_seq}`;
  if (step.child_workflow_run_id !== null) {
    return { kind: 'WORKFLOW_RUN', runId: step.child_workflow_run_id, label };
  }
  return step.task_run_id === null ? null : { kind: 'TASK_RUN', runId: step.task_run_id, label };
}

function stepWords(step: Step): string {
  const name = step.node_id === null ? '' : ` ${step.node_id}`;
  return `step ${step.step_seq}${name}: ${statusLabel(step.kind)}, ${statusLabel(step.state)}`;
}

/** One cell for each step, in the order of the record. A step that works
 * through a run of its own is a button: `onOpen` shows that run. */
export function StepStrip({ steps, onOpen }: { steps: Step[]; onOpen: (run: RunToOpen) => void }): ReactNode {
  return (
    <ol className="flex flex-wrap gap-1" aria-label={`${steps.length} steps`}>
      {steps.map(step => {
        const run = runOfStep(step);
        const look = markStyle(STEP_MARKS[step.state]);
        return (
          <li key={step.step_seq} className="flex" data-step={step.step_seq} data-state={step.state}>
            {run === null ? (
              <Hint text={stepWords(step)}>
                <span role="img" aria-label={stepWords(step)} className="block size-4 rounded-sm" style={look} />
              </Hint>
            ) : (
              <Hint text={`${stepWords(step)}. Click to open its run.`}>
                <button
                  type="button"
                  aria-label={`${stepWords(step)}, open its run`}
                  className="block size-4 cursor-pointer rounded-sm hover:outline-2 hover:outline-offset-1 hover:outline-foreground focus-visible:outline-2 focus-visible:outline-offset-1 focus-visible:outline-ring"
                  style={look}
                  onClick={() => onOpen(run)}
                />
              </Hint>
            )}
          </li>
        );
      })}
    </ol>
  );
}

// ---- attempts of a task run ----

const ATTEMPT_MARK_NAMES = [
  'live',
  'released',
  'retried',
  'completed',
  'failed',
  'cancelled',
  'deadline passed',
] as const;
type AttemptMarkName = (typeof ATTEMPT_MARK_NAMES)[number];

/** The mark of each way that an attempt stands: its cell and its key entry. */
export const ATTEMPT_MARKS: Record<AttemptMarkName, KeyItem> = {
  live: { label: 'live', color: 'var(--info)', hint: 'The attempt waits, runs, or is parked.' },
  released: {
    label: 'released at a drain',
    color: 'var(--info)',
    style: 'outline',
    hint: 'The worker drained and gave the attempt back. The same attempt goes on: its next cell.',
  },
  retried: { label: 'retried', color: 'var(--warning)', hint: 'The attempt failed and a retry replaced it.' },
  completed: { label: 'completed', color: 'var(--success)', hint: 'The final attempt completed.' },
  failed: { label: 'failed', color: 'var(--error)', hint: 'The final attempt failed.' },
  cancelled: { label: 'cancelled', color: 'var(--cancelled)', hint: 'The run was cancelled.' },
  'deadline passed': {
    label: 'deadline passed',
    color: 'var(--warning-dark)',
    hint: 'The deadline of the run passed before an attempt began.',
  },
};

export function attemptMarkName(attempt: Attempt): AttemptMarkName {
  switch (attempt.status.kind) {
    case 'live':
      return 'live';
    case 'released_at_drain':
      return 'released';
    case 'superseded':
      return 'retried';
    case 'final':
      switch (attempt.status.outcome) {
        case 'COMPLETED':
          return 'completed';
        case 'FAILED':
          return 'failed';
        case 'CANCELLED':
          return 'cancelled';
        case 'DEADLINE_PASSED':
          return 'deadline passed';
      }
  }
}

/** The key of the marks that `attempts` have, in the order of the marks. */
export function attemptKey(attempts: Attempt[]): KeyItem[] {
  const present = new Set(attempts.map(attemptMarkName));
  return ATTEMPT_MARK_NAMES.filter(name => present.has(name)).map(name => ATTEMPT_MARKS[name]);
}

export function attemptWords(attempt: Attempt): string {
  const where = attempt.worker_id === null ? '' : ` on worker ${attempt.worker_id}`;
  const error = attempt.error_code === null ? '' : `, error ${attempt.error_code}`;
  switch (attempt.status.kind) {
    case 'live':
      return `attempt ${attempt.attempt}: ${statusLabel(attempt.status.state)}${where}`;
    case 'released_at_drain':
      return `attempt ${attempt.attempt}: released at the drain of worker ${attempt.worker_id ?? 'unknown'}`;
    case 'superseded':
      return `attempt ${attempt.attempt}: replaced by a retry${where}${error}`;
    case 'final':
      return `attempt ${attempt.attempt}: ${statusLabel(attempt.status.outcome)}${where}${error}`;
  }
}

/** One cell for each entry, in time order. An attempt that a drain released
 * has more than one entry, so the position is the key of a cell. */
export function AttemptStrip({ attempts }: { attempts: Attempt[] }): ReactNode {
  const numbers = new Set(attempts.map(attempt => attempt.attempt));
  return (
    <div className="flex flex-wrap gap-1" role="img" aria-label={`${numbers.size} attempts`}>
      {attempts.map((attempt, position) => (
        <Hint key={position} text={attemptWords(attempt)}>
          <span
            className="block h-4 w-8 rounded-sm"
            style={markStyle(ATTEMPT_MARKS[attemptMarkName(attempt)])}
            data-attempt={attempt.attempt}
          />
        </Hint>
      ))}
    </div>
  );
}

/** A drawing and its key, as one block. */
export function Drawing({ children, legend }: { children: ReactNode; legend: KeyItem[] }): ReactNode {
  return (
    <div className="flex flex-col gap-1.5">
      {children}
      <Key items={legend} />
    </div>
  );
}
