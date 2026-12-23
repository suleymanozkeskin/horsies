// The timeline of a workflow run: the turns of its code, and under them each
// step in time. The left scale is the time of the run, with long idle
// stretches cut out; the right one is a log axis with the size of each phase.

import { useState, type ReactNode } from 'react';

import { ChevronRight } from 'lucide-react';

import { Button } from '@/components/ui/button';
import { Hint } from '@/components/ui/hint';
import { LogAxis } from '@/components/views/log-axis';
import { runOfStep, STEP_MARKS } from '@/components/views/marks';
import { StepMark } from '@/components/views/state-mark';
import { RunLink, type RunToOpen } from '@/components/views/run-trail';
import { Key, markStyle, type KeyItem } from '@/components/views/shared';
import { SIGNAL_MARKS, signalKey, signalMark, signalWords } from '@/components/views/signals';
import { isLostTurn } from '@/components/views/wake-up-turns';
import { clockTextFrom } from '@/lib/clock-text';
import { logDomain, logMajorTicks, logPct, type LogDomain } from '@/lib/duration-axis';
import { formatAxisTick, formatMilliseconds } from '@/lib/format-duration';
import {
  kindWords,
  phaseTotals,
  runTimeline,
  spansMs,
  timePct,
  timeTicks,
  TIMELINE_PHASES,
  type Span,
  type TimeAxis,
  type Timeline,
  type TimelinePhase,
  type TimelineRow,
  workSpans,
  type ChildTimes,
} from '@/lib/run-timeline';
import { instantMs } from '@/lib/time-text';
import { cn } from '@/lib/utils';
import type { Signal, Step, StepTiming, WorkflowDetail, WorkflowRun } from '@/types/api';

/** The mark of each phase: the same in both scales and in the key. */
export const TIMELINE_MARKS: Record<TimelinePhase, KeyItem> = {
  code: { label: 'the code runs', color: 'var(--foreground)', hint: 'A turn of the run holds a seat on a worker.' },
  'lost turn': {
    label: 'turn lost',
    color: 'var(--timing-inconsistent-hatch)',
    hint: 'The turn ended with no end of its own, for example with its worker. A later turn goes on.',
  },
  'before start': {
    label: 'dependency wait',
    color: 'var(--phase-pending-fill)',
    hint: 'The node waits for the nodes before it.',
  },
  'queue wait': { label: 'queue wait', color: 'var(--phase-enqueued-fill)', hint: 'An attempt was due, and no worker had claimed it yet.' },
  'seat wait': { label: 'seat wait', color: 'var(--phase-claimed-fill)', hint: 'A worker held the attempt, and its body had not begun yet.' },
  running: { label: 'running', color: 'var(--phase-running-fill)', hint: 'The body of the task ran.' },
  'retry wait': { label: 'retry wait', color: 'var(--phase-retry-wait-fill)', hint: 'The attempt failed, and its retry was not due yet.' },
  advancing: { label: 'advancing', color: 'var(--phase-advancing-fill)', hint: 'The work ended, and the run records the end of the step.' },
  'child run': { label: 'child run', color: 'var(--phase-child-run)', hint: 'Another workflow run does the step.' },
  'signal wait': { label: 'waits for a signal', color: 'var(--phase-signal-wait-fill)', hint: 'The run waits, and holds no seat.' },
  sleep: { label: 'sleeps', color: 'var(--phase-sleep)', hint: 'The run sleeps, and holds no seat.' },
  'step wait': { label: 'waits for steps', color: 'var(--phase-step-wait)', hint: 'The code waits for the end of other steps.' },
};

const PUBLISH: KeyItem = { label: 'publishes a value', color: 'var(--primary)', shape: 'diamond', hint: 'The code published a value at this time.' };
const QUARANTINED: KeyItem = { label: 'quarantined', color: 'var(--error-dark)', hint: 'The run stopped at this time, until an operator unblocks it.' };
const ON_CHAIN: KeyItem = {
  label: 'on the longest chain',
  color: 'var(--foreground)',
  shape: 'bold text',
  hint: 'The nodes that decided when the run ended: each one is the last that the next one waited for.',
};
const CUT: KeyItem = {
  label: 'time cut out',
  color: 'var(--tick)',
  style: 'dashed line',
  hint: 'Nothing ran in this stretch. Its length stands over the cut, and the bars at the right show every time in full.',
};

const THIN: ReadonlySet<TimelinePhase> = new Set(['before start', 'sleep', 'step wait']);

/** How many rows of steps the timeline draws at first, and with each click. */
const ROWS = 200;

const NO_CHILD_TIMES: ChildTimes = new Map();

const COLUMNS = 'grid grid-cols-[minmax(9rem,16rem)_minmax(0,1.9fr)_minmax(0,1fr)_4.5rem] items-center gap-x-5';

interface Scales {
  axis: TimeAxis;
  domain: LogDomain;
  baseMs: number;
}

function spanWords(what: string, { phase, fromMs, toMs, isOpen }: Span, baseMs: number): string {
  const time = `${formatMilliseconds(toMs - fromMs)}${isOpen ? ' so far' : ''}`;
  return `${what}, ${TIMELINE_MARKS[phase].label}: ${time}, ${clockTextFrom(baseMs, fromMs)} to ${isOpen ? 'now' : clockTextFrom(baseMs, toMs)}`;
}

// ---- the cells of a row ----

function TimeGrid({ axis }: { axis: TimeAxis }): ReactNode {
  return (
    <>
      {timeTicks(axis).map(({ sinceMs, pct }) => (
        <span key={sinceMs} className="absolute inset-y-0 w-px bg-hairline" style={{ left: `${pct}%` }} aria-hidden />
      ))}
    </>
  );
}

function Cuts({ axis }: { axis: TimeAxis }): ReactNode {
  return (
    <>
      {axis.cuts.map(cut => (
        <span
          key={cut.fromMs}
          className="absolute inset-y-0 z-10 border-x border-dashed border-tick bg-background"
          style={{ left: `${timePct(axis, cut.fromMs)}%`, width: `${timePct(axis, cut.toMs) - timePct(axis, cut.fromMs)}%` }}
          aria-hidden
        />
      ))}
    </>
  );
}

function SpanBars({ what, spans, scales }: { what: string; spans: Span[]; scales: Scales }): ReactNode {
  return (
    <>
      {spans.map(span => {
        const left = timePct(scales.axis, span.fromMs);
        const words = spanWords(what, span, scales.baseMs);
        return (
          <Hint
            key={`${span.phase} ${span.fromMs}`}
            text={words}
            className="absolute inset-y-0 block min-w-0.5"
            style={{ left: `${left}%`, width: `${timePct(scales.axis, span.toMs) - left}%` }}
          >
            <span
              className={cn('absolute inset-x-0 block rounded-xs', THIN.has(span.phase) ? 'inset-y-[11px]' : 'inset-y-[7px]')}
              style={markStyle(TIMELINE_MARKS[span.phase])}
              data-phase={span.phase}
              aria-hidden
            />
            <span className="sr-only">{words}</span>
          </Hint>
        );
      })}
    </>
  );
}

function TotalBars({ what, spans, domain }: { what: string; spans: Span[]; domain: LogDomain }): ReactNode {
  const totals = phaseTotals(workSpans(spans));
  const words = `${what}: ${totals.map(({ phase, ms }) => `${TIMELINE_MARKS[phase].label} ${formatMilliseconds(ms)}`).join(', ')}`;
  return (
    <Hint text={words} className="relative flex h-full flex-col justify-center gap-px">
      <span className="sr-only">{words}</span>
      {logMajorTicks(domain).map(ms => (
        <span key={ms} className="absolute inset-y-0 w-px bg-hairline" style={{ left: `${logPct(ms, domain)}%` }} aria-hidden />
      ))}
      {totals.map(({ phase, ms }) => (
        <span
          key={phase}
          className={cn('block min-w-0.5 rounded-r-xs', totals.length > 3 ? 'h-1' : 'h-[5px]')}
          style={{ width: `${logPct(ms, domain)}%`, ...markStyle(TIMELINE_MARKS[phase]) }}
          aria-hidden
        />
      ))}
    </Hint>
  );
}

/** A signal at the time of its arrival. */
function SignalDot({ signal, runEnded, scales }: { signal: Signal; runEnded: boolean; scales: Scales }): ReactNode {
  const words = signalWords(signal, runEnded);
  return (
    <Hint text={words} className="absolute top-1/2 z-20 -translate-1/2" style={{ left: `${timePct(scales.axis, instantMs(signal.arrived_at))}%` }}>
      <span className="block size-2.5 rounded-full bg-background ring-2 ring-background" style={markStyle(SIGNAL_MARKS[signalMark(signal, runEnded)])} aria-hidden />
      <span className="sr-only">{words}</span>
    </Hint>
  );
}

function QuarantineMark({ atMs, scales }: { atMs: number; scales: Scales }): ReactNode {
  const words = `quarantined at ${clockTextFrom(scales.baseMs, atMs)}`;
  return (
    <Hint text={words} className="absolute inset-y-[5px] z-20" style={{ left: `${timePct(scales.axis, atMs)}%` }}>
      <span className="block h-full w-2 rounded-xs ring-2 ring-background" style={markStyle(QUARANTINED)} aria-hidden />
      <span className="sr-only">{words}</span>
    </Hint>
  );
}

function PublishMark({ step, scales }: { step: Step; scales: Scales }): ReactNode {
  const atMs = instantMs(step.recorded_at);
  const words = `step ${step.step_seq} published ${step.published_name ?? 'a value'} at ${clockTextFrom(scales.baseMs, atMs)}`;
  return (
    <Hint text={words} className="absolute top-0 z-20 -translate-1/2" style={{ left: `${timePct(scales.axis, atMs)}%` }}>
      <span className="block size-2 rotate-45 ring-2 ring-background" style={markStyle(PUBLISH)} aria-hidden />
      <span className="sr-only">{words}</span>
    </Hint>
  );
}

// ---- the rows ----

function Row({ name, spans, what, scales, total, children, className }: { name: ReactNode; spans: Span[]; what: string; scales: Scales; total: string; children?: ReactNode; className?: string }): ReactNode {
  return (
    <li className={cn(COLUMNS, 'h-[26px] border-t border-hairline text-xs', className)}>
      <span className="flex min-w-0 items-center gap-1.5">{name}</span>
      <span className="relative h-full">
        <TimeGrid axis={scales.axis} />
        <SpanBars what={what} spans={spans} scales={scales} />
        {children}
        <Cuts axis={scales.axis} />
      </span>
      <TotalBars what={what} spans={spans} domain={scales.domain} />
      <span className="text-right font-mono tabular-nums">{total}</span>
    </li>
  );
}

/** What a graph adds to its timeline. */
export interface NodeRows {
  chain: ReadonlySet<number>;
  childTimes: ChildTimes;
  toggle: ChildToggle;
}

/** Opens and closes the steps of a child run. */
export interface ChildToggle {
  isOpen: (runId: string) => boolean;
  onToggle: (runId: string) => void;
}

function ChildButton({ runId, subject, toggle }: { runId: string; subject: string; toggle: ChildToggle }): ReactNode {
  const isOpen = toggle.isOpen(runId);
  return (
    <button
      type="button"
      aria-expanded={isOpen}
      aria-label={`Steps of ${subject}`}
      onClick={() => toggle.onToggle(runId)}
      className="shrink-0 rounded-sm focus-visible:outline-2 focus-visible:outline-ring"
    >
      <ChevronRight className={cn('size-3.5 text-muted-foreground', isOpen && 'rotate-90')} aria-hidden />
    </button>
  );
}

function StepName({ row, nodes, onOpen }: { row: TimelineRow; nodes: NodeRows | null; onOpen: (run: RunToOpen) => void }): ReactNode {
  const { step, subject, attempts, childRunId } = row;
  const run = runOfStep(step);
  const nameClass = cn('truncate', childRunId === null && nodes?.chain.has(step.step_seq) === true && 'font-semibold');
  return (
    <>
      {childRunId !== null && <span className="w-3 shrink-0" />}
      <StepMark state={step.state} />
      {nodes === null && (
        <>
          <span className="w-5 shrink-0 font-mono text-muted-foreground tabular-nums">{step.step_seq}</span>
          <span className="shrink-0 text-muted-foreground">{kindWords(step.kind)}</span>
        </>
      )}
      {run === null ? (
        <span className={nameClass} title={subject}>
          {subject}
        </span>
      ) : (
        <RunLink run={{ ...run, label: subject }} onOpen={onOpen} title={subject} className={cn(nameClass, 'underline-offset-2 hover:underline focus-visible:outline-2 focus-visible:outline-ring')}>
          {subject}
        </RunLink>
      )}
      {nodes !== null && childRunId === null && step.child_workflow_run_id !== null && (
        <ChildButton runId={step.child_workflow_run_id} subject={subject} toggle={nodes.toggle} />
      )}
      {attempts > 1 && <span className="shrink-0 text-muted-foreground">· {attempts} attempts</span>}
      {step.error_code !== null && (
        <span className="truncate rounded-sm border-l-2 bg-surface-muted px-1 font-mono text-11" style={{ borderColor: 'var(--error)' }} title={step.error_code}>
          {step.error_code}
        </span>
      )}
    </>
  );
}

/** The key: each mark that the drawing has. */
function legendOf({ code, rows, keptSignals, publishes, quarantinedMs, axis }: Timeline, hasChain: boolean, runEnded: boolean): KeyItem[] {
  const present = new Set([...code, ...rows.flatMap(row => row.spans)].map(({ phase }) => phase));
  const signals = [...rows.flatMap(row => (row.signal === null ? [] : [row.signal])), ...keptSignals];
  return [
    ...TIMELINE_PHASES.filter(phase => present.has(phase)).map(phase => TIMELINE_MARKS[phase]),
    ...signalKey(signals, runEnded).map((item): KeyItem => ({ ...item, label: `signal ${item.label}`, shape: 'dot' })),
    ...(publishes.length > 0 ? [PUBLISH] : []),
    ...(quarantinedMs !== null ? [QUARANTINED] : []),
    ...(axis.cuts.length > 0 ? [CUT] : []),
    ...(hasChain ? [ON_CHAIN] : []),
  ];
}

function AxisLine({ scales }: { scales: Scales }): ReactNode {
  const { axis, domain } = scales;
  return (
    <div className={cn(COLUMNS, 'h-6 text-muted-foreground')} aria-hidden>
      <span />
      <span className="relative h-full font-mono text-10">
        {timeTicks(axis).map(({ sinceMs, pct }) => (
          <span key={sinceMs} className={cn('absolute bottom-1 whitespace-nowrap', pct > 1 && '-translate-x-1/2')} style={{ left: `${pct}%` }}>
            {sinceMs === 0 ? '0' : formatAxisTick(sinceMs)}
          </span>
        ))}
        {axis.cuts.map(cut => (
          <span key={cut.fromMs} className="absolute bottom-1 -translate-x-1/2 font-semibold whitespace-nowrap text-foreground" style={{ left: `${(timePct(axis, cut.fromMs) + timePct(axis, cut.toMs)) / 2}%` }}>
            {formatMilliseconds(cut.toMs - cut.fromMs)}
          </span>
        ))}
      </span>
      <LogAxis domain={domain} what="How long each phase of a row took." narrow flush />
      <span />
    </div>
  );
}

/** The row of the turns, with the values that the code published and the
 * signals that no step has taken. */
function CodeRow({ run, timeline, scales }: { run: WorkflowRun; timeline: Timeline; scales: Scales }): ReactNode {
  const { code, publishes, keptSignals, quarantinedMs } = timeline;
  const what = 'code';
  return (
    <Row
      name={
        <>
          <span className="block h-2 w-3 rounded-xs" style={markStyle(TIMELINE_MARKS.code)} aria-hidden />
          <span className="font-semibold">{what}</span>
          <span className="text-muted-foreground">
            {code.length} {code.length === 1 ? 'turn' : 'turns'}
          </span>
        </>
      }
      what={what}
      spans={code}
      scales={scales}
      total={formatMilliseconds(spansMs(code))}
      className="bg-surface-muted"
    >
      {publishes.map(step => (
        <PublishMark key={step.step_seq} step={step} scales={scales} />
      ))}
      {quarantinedMs !== null && <QuarantineMark atMs={quarantinedMs} scales={scales} />}
      {keptSignals.map((signal, place) => (
        <SignalDot key={place} signal={signal} runEnded={run.ended_at !== null} scales={scales} />
      ))}
    </Row>
  );
}

function StepRow({ row, nodes, runEnded, scales, onOpen }: { row: TimelineRow; nodes: NodeRows | null; runEnded: boolean; scales: Scales; onOpen: (run: RunToOpen) => void }): ReactNode {
  const { step, subject, spans, workMs, signal } = row;
  return (
    <Row
      name={<StepName row={row} nodes={nodes} onOpen={onOpen} />}
      what={nodes === null ? `step ${step.step_seq} ${subject}` : subject}
      spans={spans}
      scales={scales}
      total={workMs === 0 ? STEP_MARKS[step.state].label : formatMilliseconds(workMs)}
      className={step.state === 'SKIPPED' ? 'opacity-60' : ''}
    >
      {signal !== null && <SignalDot signal={signal} runEnded={runEnded} scales={scales} />}
    </Row>
  );
}

const longestPhaseMs = ({ code, rows }: Timeline): number =>
  Math.max(0, ...[code, ...rows.map(row => row.spans)].flatMap(spans => phaseTotals(workSpans(spans)).map(({ ms }) => ms)));

/** The timeline of a run. `timing`: the attempts of its steps. `nodes`: `null`
 * for a durable function. */
export function RunTimeline({ detail, timing, nodes, nowMs, onOpen }: { detail: WorkflowDetail; timing: StepTiming; nodes: NodeRows | null; nowMs: number; onOpen: (run: RunToOpen) => void }): ReactNode {
  const [shown, setShown] = useState(ROWS);
  const { run } = detail;
  const timeline = runTimeline(detail, timing, nodes?.childTimes ?? NO_CHILD_TIMES, isLostTurn, nowMs, shown);
  const { axis, code, rows, hiddenRows } = timeline;
  if (code.length === 0 && rows.length === 0) {
    return <p className="text-sm text-muted-foreground">No turn and no step to draw yet.</p>;
  }
  const runEnded = run.ended_at !== null;
  const scales: Scales = { axis, domain: logDomain(longestPhaseMs(timeline)), baseMs: instantMs(run.started_at) };
  return (
    <div className="flex flex-col gap-3">
      <Key items={legendOf(timeline, nodes !== null, runEnded)} />
      {hiddenRows > 0 && (
        <Button variant="outline" size="sm" className="self-start" onClick={() => setShown(shown + ROWS)}>
          Show {Math.min(hiddenRows, ROWS)} of {hiddenRows.toLocaleString('en-US')} {nodes === null ? 'earlier steps' : 'more nodes'}
        </Button>
      )}
      <div className="overflow-x-auto">
        <div className="min-w-[44rem]">
          <AxisLine scales={scales} />
          <ol aria-label="Timeline">
            {nodes === null && <CodeRow run={run} timeline={timeline} scales={scales} />}
            {rows.map(row => (
              <StepRow key={`${row.childRunId ?? ''} ${row.step.step_seq}`} row={row} nodes={nodes} runEnded={runEnded} scales={scales} onOpen={onOpen} />
            ))}
          </ol>
        </div>
      </div>
      {timing.attempts_truncated && <p className="text-xs text-muted-foreground">The first steps have more retried attempts than the timeline shows.</p>}
    </div>
  );
}
