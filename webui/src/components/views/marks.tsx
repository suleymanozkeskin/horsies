// The drawings of the views. Each one has a pure model (a function from the
// facts to the segments) and a component that draws the segments. Every mark
// has a hint; every drawing is shown with its key.

import type { ReactNode } from 'react';

import { Hint } from '@/components/ui/hint';
import { Key, type KeyItem } from '@/components/views/shared';
import { statusColorVar } from '@/lib/status-utils';
import type { Attempt, ChildFacts, Step } from '@/types/api';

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

function SegmentBar({ segments, label }: { segments: Segment[]; label: string }): ReactNode {
  return (
    <div
      role="img"
      aria-label={label}
      className="flex h-3 w-full overflow-hidden rounded-full bg-surface-muted"
    >
      {segments
        .filter(segment => segment.share > 0)
        .map(segment => (
          <Hint
            key={segment.label}
            text={segment.hint}
            className="h-full"
          >
            <span
              className="block h-full"
              style={{ width: widthOf(segment.share), background: segment.color, minWidth: 4 }}
              data-segment={segment.label}
            />
          </Hint>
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

/** The child states as one line of facts: how many serve, drain, or are killed. */
export function childCounts(children: ChildFacts[]): Record<ChildFacts['state'], number> {
  const counts = { SERVING: 0, DRAINING: 0, KILLED: 0 };
  for (const child of children) {
    counts[child.state] += 1;
  }
  return counts;
}

// ---- steps of a workflow run ----

export function stepColor(step: Step): string {
  switch (step.state) {
    case 'SUCCEEDED':
      return 'var(--success)';
    case 'FAILED':
      return 'var(--error)';
    case 'STARTED':
      return 'var(--info)';
    case 'READY':
      return 'var(--info-light)';
    case 'CANCELLED':
      return 'var(--cancelled)';
    case 'RELEASED':
      return 'var(--warning)';
    case 'SKIPPED':
    case 'PENDING':
    default:
      return 'var(--muted-foreground)';
  }
}

export const STEP_KEY: KeyItem[] = [
  { label: 'pending', color: 'var(--muted-foreground)', hint: 'Waits for its dependencies.' },
  { label: 'ready', color: 'var(--info-light)', hint: 'Every dependency is met; not started.' },
  { label: 'started', color: 'var(--info)', hint: 'The step runs.' },
  { label: 'succeeded', color: 'var(--success)', hint: 'The step ended with a value.' },
  { label: 'failed', color: 'var(--error)', hint: 'The step ended with an error.' },
  { label: 'released', color: 'var(--warning)', hint: 'The step was released to a child run.' },
];

export function StepStrip({ steps }: { steps: Step[] }): ReactNode {
  return (
    <div className="flex flex-wrap gap-1" role="img" aria-label={`${steps.length} steps`}>
      {steps.map(step => (
        <Hint
          key={step.step_seq}
          text={`step ${step.step_seq}${step.node_id === null ? '' : ` ${step.node_id}`}: ${step.kind.toLowerCase().replaceAll('_', ' ')}, ${step.state.toLowerCase()}`}
        >
          <span
            className="block size-4 rounded-sm"
            style={{ background: stepColor(step) }}
            data-step={step.step_seq}
            data-state={step.state}
          />
        </Hint>
      ))}
    </div>
  );
}

// ---- attempts of a task run ----

export function attemptColor(attempt: Attempt): string {
  switch (attempt.status.kind) {
    case 'live':
      return statusColorVar('RUNNING');
    case 'superseded':
      return 'var(--warning)';
    case 'final':
      return statusColorVar(attempt.status.outcome);
  }
}

export function attemptWords(attempt: Attempt): string {
  const where = attempt.worker_id === null ? '' : ` on worker ${attempt.worker_id}`;
  const error = attempt.error_code === null ? '' : `, error ${attempt.error_code}`;
  switch (attempt.status.kind) {
    case 'live':
      return `attempt ${attempt.attempt}: ${attempt.status.state.toLowerCase()}${where}`;
    case 'superseded':
      return `attempt ${attempt.attempt}: replaced by a retry${where}${error}`;
    case 'final':
      return `attempt ${attempt.attempt}: ${attempt.status.outcome.toLowerCase()}${where}${error}`;
  }
}

export const ATTEMPT_KEY: KeyItem[] = [
  { label: 'live', color: 'var(--info)', hint: 'The attempt waits, runs, or is parked.' },
  { label: 'retried', color: 'var(--warning)', hint: 'The attempt failed and a retry replaced it.' },
  { label: 'completed', color: 'var(--success)', hint: 'The final attempt completed.' },
  { label: 'failed', color: 'var(--error)', hint: 'The final attempt failed.' },
  { label: 'cancelled', color: 'var(--cancelled)', hint: 'The run was cancelled.' },
];

export function AttemptStrip({ attempts }: { attempts: Attempt[] }): ReactNode {
  return (
    <div className="flex flex-wrap gap-1" role="img" aria-label={`${attempts.length} attempts`}>
      {attempts.map(attempt => (
        <Hint key={attempt.attempt} text={attemptWords(attempt)}>
          <span
            className="block h-4 w-8 rounded-sm"
            style={{ background: attemptColor(attempt) }}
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
