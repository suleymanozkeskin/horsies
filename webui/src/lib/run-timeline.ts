// The timeline of a workflow run: one row for the turns of its code and one
// for each step, on one time axis from which long idle stretches are cut.
// Pure: no React, no DOM, no clock.

import { formatMilliseconds } from '@/lib/format-duration';
import { signalLabel } from '@/lib/signal-label';
import { instantMs } from '@/lib/time-text';
import type {
  AttemptTimes,
  Signal,
  Step,
  StepKind,
  StepTimes,
  StepTiming,
  WakeUpTurn,
  WorkflowDetail,
  WorkflowRun,
} from '@/types/api';

// ---- the phases of a row ----

export const TIMELINE_PHASES = [
  'code',
  'lost turn',
  'before start',
  'queue wait',
  'seat wait',
  'running',
  'retry wait',
  'advancing',
  'child run',
  'signal wait',
  'sleep',
  'step wait',
] as const;
export type TimelinePhase = (typeof TIMELINE_PHASES)[number];

/** One stretch of a row. */
export interface Span {
  phase: TimelinePhase;
  fromMs: number;
  toMs: number;
  /** It goes on: `toMs` is the time of the drawing. */
  isOpen: boolean;
}

/** The sum of the times of `spans`. */
export const spansMs = (spans: Span[]): number => spans.reduce((sum, { fromMs, toMs }) => sum + toMs - fromMs, 0);

/** What the time of a step without a task run is spent on. `null`: such a step
 * takes no time of its own, for example a published value. */
export function waitPhase(kind: StepKind): TimelinePhase | null {
  switch (kind) {
    case 'CHILD_WORKFLOW':
      return 'child run';
    case 'SLEEP':
      return 'sleep';
    case 'SIGNAL_WAIT':
    case 'WAIT_FOR_FIRST':
      return 'signal wait';
    case 'WAIT_FOR_ALL':
    case 'STOP_STEPS':
    case 'JOIN':
      return 'step wait';
    case 'QUEUED_TASK':
    case 'INLINE_TASK':
    case 'DATABASE_TASK':
    case 'RECORDED_COMMAND':
    case 'PUBLISHED_VALUE':
    case 'RECORDED_VALUE':
    case 'SIGNAL_REPLY':
    case 'RECORDED_READ':
    case 'SIGNAL_OR_START':
    case 'SIGNAL':
    case 'SEND':
    case 'START':
      return null;
  }
}

/** The steps that the timeline draws as marks or not at all: they are recorded
 * at one instant. */
export const isInstant = (step: Step): boolean => waitPhase(step.kind) === null && step.task_run_id === null;

const endOf = (attempt: AttemptTimes): string | null => (attempt.end.kind === 'OPEN' ? null : attempt.end.ended_at);

/** The span from `from` to `to`, or to `nowMs` while it is open. No span: the
 * record has no start, or no time lies between the two. */
function span(phase: TimelinePhase, from: string | null, to: string | null, nowMs: number): Span[] {
  if (from === null) {
    return [];
  }
  const fromMs = instantMs(from);
  const toMs = to === null ? nowMs : instantMs(to);
  return toMs > fromMs ? [{ phase, fromMs, toMs, isOpen: to === null }] : [];
}

const later = (a: string, b: string): string => (instantMs(a) >= instantMs(b) ? a : b);

function attemptSpans(attempt: AttemptTimes, next: AttemptTimes | undefined, nowMs: number): Span[] {
  const ended = endOf(attempt);
  // A step that runs inside a turn has the claim of the turn, which is before
  // the step is due. No attempt waits for a seat before it is due.
  const seatFrom = attempt.claimed_at === null ? null : later(attempt.claimed_at, attempt.due_at);
  return [
    ...span('queue wait', attempt.due_at, attempt.claimed_at ?? ended, nowMs),
    ...span('seat wait', seatFrom, attempt.began_at ?? ended, nowMs),
    ...span('running', attempt.began_at, ended, nowMs),
    ...(next === undefined ? [] : span('retry wait', ended, next.due_at, nowMs)),
  ];
}

/** The spans of a step in time order. `times`: its attempts, when it has a
 * task run. The time after the last attempt is the time that the run needed to
 * record the end of the step. */
export function stepSpans(step: Step, times: StepTimes | undefined, nowMs: number): Span[] {
  const waiting = waitPhase(step.kind);
  const before = step.segment === null ? span('before start', step.recorded_at, step.started_at ?? step.ended_at, nowMs) : [];
  if (waiting !== null) {
    return [...before, ...span(waiting, step.started_at, step.ended_at, nowMs)];
  }
  const attempts = times?.attempts ?? [];
  const last = attempts.at(-1);
  const lastEnd = last === undefined ? null : endOf(last);
  return [
    ...before,
    ...attempts.flatMap((attempt, place) => attemptSpans(attempt, attempts[place + 1], nowMs)),
    ...(lastEnd === null || step.ended_at === null ? [] : span('advancing', lastEnd, step.ended_at, nowMs)),
  ];
}

/** The spans without the wait for other nodes: the time of the step itself. */
export const workSpans = (spans: Span[]): Span[] => spans.filter(({ phase }) => phase !== 'before start');

/** The turns of the code in time order, with the one that runs now. A turn that
 * was lost with its worker recorded no end of its own. */
export function turnSpans(run: WorkflowRun, turns: WakeUpTurn[], isLost: (turn: WakeUpTurn) => boolean, nowMs: number): Span[] {
  const ended = turns.flatMap(turn => span(isLost(turn) ? 'lost turn' : 'code', turn.began_at, turn.ended_at, nowMs));
  return [...ended, ...span('code', runningSince(run), null, nowMs)];
}

/** When the turn that runs now began. `null`: no turn runs. The counters keep
 * the start of the last turn, so it is the one of this claim only when it is
 * not older than the claim. */
function runningSince({ wake_up, wake_up_counters }: WorkflowRun): string | null {
  const claimed = wake_up?.queue_state === 'CLAIMED' ? wake_up.claimed_at : null;
  const began = wake_up_counters.began_at;
  return claimed !== null && began !== null && instantMs(began) >= instantMs(claimed) ? began : null;
}

/** The whole time of each phase of a row, in the order of `TIMELINE_PHASES`. */
export function phaseTotals(spans: Span[]): { phase: TimelinePhase; ms: number }[] {
  return TIMELINE_PHASES.flatMap(phase => {
    const own = spans.filter(each => each.phase === phase);
    return own.length === 0 ? [] : [{ phase, ms: spansMs(own) }];
  });
}

/** The time of the drawing. The clock of the browser can be behind the clock of
 * the server; then the newest time that the server sent is the time, so that no
 * stretch has a negative length. */
export function drawingNow(clockMs: number, { steps, wake_ups, signals, run }: WorkflowDetail, timing: StepTiming | undefined): number {
  const sent = [
    run.started_at,
    ...steps.flatMap(step => [step.recorded_at, step.started_at, step.ended_at]),
    ...wake_ups.map(turn => turn.ended_at),
    ...signals.map(signal => signal.arrived_at),
    ...(timing?.steps ?? []).flatMap(step => step.attempts.flatMap(attempt => [attempt.claimed_at, attempt.began_at, endOf(attempt)])),
  ];
  return sent.reduce((latest, time) => (time === null ? latest : Math.max(latest, instantMs(time))), clockMs);
}

/** One segment of a durable function, from its first turn to its last one. */
export interface SegmentSpan {
  segment: number;
  fromMs: number;
  toMs: number;
  /** The current segment of an open run. */
  isOpen: boolean;
}

/** The segments of a run that `turns` show, in their order: a turn that ends
 * with a new segment is the border between two. The first segment began with
 * the run, so it is there only when `turns` hold every border. */
export function segmentSpans(run: WorkflowRun, turns: WakeUpTurn[], nowMs: number): SegmentSpan[] {
  if (run.segment === null) {
    return [];
  }
  const borders = turns.filter(turn => turn.ended_how === 'NEW_SEGMENT').map(turn => instantMs(turn.ended_at));
  const starts = borders.length === run.segment - 1 ? [instantMs(run.started_at), ...borders] : borders;
  const first = run.segment - starts.length + 1;
  return starts.map((fromMs, place) => ({
    segment: first + place,
    fromMs,
    toMs: starts[place + 1] ?? (run.ended_at === null ? nowMs : instantMs(run.ended_at)),
    isOpen: place === starts.length - 1 && run.ended_at === null,
  }));
}

// ---- the axis ----

/** A stretch of time that the axis does not draw at its scale. */
export interface Cut {
  fromMs: number;
  toMs: number;
}

export interface TimeAxis {
  startMs: number;
  endMs: number;
  cuts: Cut[];
}

/** The width of a cut, in percent of the axis. */
export const CUT_PCT = 5.5;
/** The most cuts of one axis: more of them would leave no room for the time
 * that it draws. The longest idle stretches are cut first. */
const CUTS_MAXIMUM = 4;
/** An idle stretch is cut from this share of the run on, and from 2.5 s on. */
const CUT_SHARE = 0.14;
const CUT_LEAST_MS = 2_500;
/** What stays on each side of a cut: a tenth of the stretch, at most 1.2% of
 * the run, and at least 60 ms. */
const PAD_SHARE = 0.1;
const PAD_RUN_SHARE = 0.012;
const PAD_LEAST_MS = 60;

/** The spans during which something ran: an idle stretch lies between them. */
const BUSY: ReadonlySet<TimelinePhase> = new Set(['code', 'lost turn', 'running', 'retry wait', 'queue wait', 'child run']);

/** The axis from `startMs` to `endMs` without the long stretches in which
 * nothing of `spans` ran. */
export function timeAxis(startMs: number, endMs: number, spans: Span[]): TimeAxis {
  const wholeMs = Math.max(endMs - startMs, 1);
  const busy = spans.filter(({ phase }) => BUSY.has(phase)).sort((a, b) => a.fromMs - b.fromMs);
  const cuts: Cut[] = [];
  let lastMs = startMs;
  for (const { fromMs, toMs } of [...busy, { fromMs: endMs, toMs: endMs }]) {
    const idleMs = fromMs - lastMs;
    if (idleMs > Math.max(wholeMs * CUT_SHARE, CUT_LEAST_MS)) {
      const padMs = Math.max(Math.min(idleMs * PAD_SHARE, wholeMs * PAD_RUN_SHARE), PAD_LEAST_MS);
      cuts.push({ fromMs: lastMs + padMs, toMs: fromMs - padMs });
    }
    lastMs = Math.max(lastMs, toMs);
  }
  const longest = cuts.sort((a, b) => b.toMs - b.fromMs - (a.toMs - a.fromMs)).slice(0, CUTS_MAXIMUM);
  return { startMs, endMs, cuts: longest.sort((a, b) => a.fromMs - b.fromMs) };
}

/** The time that the axis draws at its scale. */
const keptMs = ({ startMs, endMs, cuts }: TimeAxis): number =>
  Math.max(endMs - startMs - cuts.reduce((sum, cut) => sum + cut.toMs - cut.fromMs, 0), 1);

/** The position of a time on the axis, in percent. A time outside the axis is
 * at its end. */
export function timePct(axis: TimeAxis, atMs: number): number {
  const at = Math.min(Math.max(atMs, axis.startMs), axis.endMs);
  const perMs = (100 - CUT_PCT * axis.cuts.length) / keptMs(axis);
  let pct = 0;
  let lastMs = axis.startMs;
  for (const cut of axis.cuts) {
    if (at <= cut.fromMs) {
      break;
    }
    pct += (cut.fromMs - lastMs) * perMs;
    if (at < cut.toMs) {
      return pct + (CUT_PCT * (at - cut.fromMs)) / (cut.toMs - cut.fromMs);
    }
    pct += CUT_PCT;
    lastMs = cut.toMs;
  }
  return pct + (at - lastMs) * perMs;
}

/** The labeled lines are at least this far from each other, from the middle of
 * a cut, whose length stands there, and from the end of the axis. */
const TICK_GAP_PCT = 7;
const CUT_LABEL_GAP_PCT = 8.5;
const LAST_TICK_PCT = 95;
/** How many steps the axis has at the most. */
const STEPS_MAXIMUM = 8;

/** A step of 1, 2 or 5 times a power of ten, and a whole millisecond at least:
 * smaller steps have no even label. */
const niceStep = (wholeMs: number): number => {
  const least = Math.max(wholeMs / STEPS_MAXIMUM, 1);
  const decade = 10 ** Math.floor(Math.log10(least));
  return ([1, 2, 5, 10].find(factor => factor * decade >= least) ?? 10) * decade;
};

export interface Tick {
  /** The time since the start of the axis. */
  sinceMs: number;
  pct: number;
}

/** The labeled lines of the axis, in time order. A long run with short busy
 * stretches would have many lines inside its cuts, so the lines are counted
 * from the start of each drawn stretch. */
export function timeTicks(axis: TimeAxis): Tick[] {
  const stepMs = niceStep(keptMs(axis));
  const middles = axis.cuts.map(cut => (timePct(axis, cut.fromMs) + timePct(axis, cut.toMs)) / 2);
  const ticks: Tick[] = [];
  const bounds = [axis.startMs, ...axis.cuts.flatMap(cut => [cut.fromMs, cut.toMs]), axis.endMs];
  for (let place = 0; place < bounds.length; place += 2) {
    const fromMs = bounds[place]!;
    const toMs = bounds[place + 1]!;
    const first = Math.ceil((fromMs - axis.startMs) / stepMs);
    const last = Math.floor((toMs - axis.startMs) / stepMs);
    for (let count = first; count <= last; count += 1) {
      const sinceMs = count * stepMs;
      const pct = timePct(axis, axis.startMs + sinceMs);
      const isFree = ticks.every(tick => Math.abs(tick.pct - pct) >= TICK_GAP_PCT) && middles.every(middle => Math.abs(middle - pct) >= CUT_LABEL_GAP_PCT);
      if (isFree && pct <= LAST_TICK_PCT) {
        ticks.push({ sinceMs, pct });
      }
    }
  }
  return ticks;
}

// ---- the names of the rows ----

/** The signal that ended each wait, by the step of the wait. */
export const takenSignals = (signals: Signal[]): Map<number, Signal> =>
  new Map(signals.flatMap(signal => (signal.consumed_by_step_seq === null ? [] : [[signal.consumed_by_step_seq, signal] as const])));

const KIND_WORDS: Record<StepKind, string> = {
  QUEUED_TASK: 'step',
  INLINE_TASK: 'inline step',
  DATABASE_TASK: 'database step',
  CHILD_WORKFLOW: 'child',
  SLEEP: 'sleep',
  SIGNAL_WAIT: 'wait',
  RECORDED_COMMAND: 'command',
  PUBLISHED_VALUE: 'publish',
  RECORDED_VALUE: 'record',
  SIGNAL_REPLY: 'reply',
  RECORDED_READ: 'read',
  SIGNAL_OR_START: 'signal or start',
  WAIT_FOR_FIRST: 'wait',
  WAIT_FOR_ALL: 'wait',
  STOP_STEPS: 'stop',
  SIGNAL: 'signal',
  JOIN: 'join',
  SEND: 'send',
  START: 'start',
};

export const kindWords = (kind: StepKind): string => KIND_WORDS[kind];

/** How long a sleep is meant to last. Empty: it has not started. */
const sleepText = (step: Step): string =>
  step.due_at === null || step.started_at === null
    ? ''
    : formatMilliseconds(Math.max(instantMs(step.due_at) - instantMs(step.started_at), 0));

/** What a step is about: its task, the workflow of its run, the value that it
 * published, the steps or the signals that it waits for. Empty: the record names nothing. */
export function stepSubject(step: Step, taken: Map<number, Signal>, waitsFor: Map<number, string[]>): string {
  const name = step.name ?? step.published_name;
  if (name !== null) {
    return name;
  }
  if (step.kind === 'SLEEP') {
    return sleepText(step);
  }
  const signal = taken.get(step.step_seq)?.name;
  if (signal !== undefined) {
    return signalLabel(signal);
  }
  const names = [...(waitsFor.get(step.step_seq) ?? []).map(signalLabel), ...(step.wait_members.length === 0 ? [] : [`steps ${step.wait_members.join(', ')}`])];
  return step.kind === 'WAIT_FOR_ALL' ? names.map(name => `all of ${name}`).join(', ') : names.join(' or ');
}

// ---- the whole drawing ----

/** The steps of the child runs that the reader opened, by the id of the run. */
export type ChildTimes = ReadonlyMap<string, { detail: WorkflowDetail; timing: StepTiming }>;

export interface TimelineRow {
  /** The child run that the step belongs to. `null`: the run of the drawing. */
  childRunId: string | null;
  step: Step;
  subject: string;
  attempts: number;
  spans: Span[];
  /** The time of the step itself. */
  workMs: number;
  /** The signal that ended the wait. `null`: none did, or it arrived before
   * the start of the axis. */
  signal: Signal | null;
}

export interface Timeline {
  axis: TimeAxis;
  /** The turns of the code. Empty for a graph: it has no code of its own. */
  code: Span[];
  /** The published values. */
  publishes: Step[];
  /** The signals that no wait has taken. */
  keptSignals: Signal[];
  /** When the quarantine that holds the run began. `null`: none does, or the
   * run is a graph, which has no row for it. */
  quarantinedMs: number | null;
  rows: TimelineRow[];
  /** How many steps have no row: the last nodes of a graph, the earlier steps
   * of a durable function. */
  hiddenRows: number;
}

/** Where the axis starts: at the start of the run, or at the start of the part
 * of it that the rows show. */
function axisStart(detail: WorkflowDetail, segments: SegmentSpan[], rows: TimelineRow[], hiddenRows: number): number {
  const firstRow = Math.min(...rows.map(row => instantMs(row.step.recorded_at)));
  if (hiddenRows > 0) {
    return firstRow;
  }
  if (!detail.steps_truncated) {
    return instantMs(detail.run.started_at);
  }
  const current = segments.at(-1);
  if (current !== undefined) {
    return current.fromMs;
  }
  return rows.length > 0 ? firstRow : instantMs(detail.wake_ups[0]?.began_at ?? detail.run.started_at);
}

/** One row for each step that takes time, in the order of the record. */
function rowsOf(detail: WorkflowDetail, timing: StepTiming, childRunId: string | null, nowMs: number): TimelineRow[] {
  const names = new Map((detail.graph ?? []).map(node => [node.step_seq, node.node_id]));
  const taken = takenSignals(detail.signals);
  const waitsFor = new Map(detail.open_waits.map(wait => [wait.step_seq, wait.signal_names]));
  const times = new Map(timing.steps.map(step => [step.step_seq, step]));
  return detail.steps
    .filter(step => names.has(step.step_seq) || !isInstant(step))
    .map(step => {
      const spans = stepSpans(step, times.get(step.step_seq), nowMs);
      return {
        childRunId,
        step,
        subject: names.get(step.step_seq) ?? stepSubject(step, taken, waitsFor),
        attempts: times.get(step.step_seq)?.attempts.length ?? 0,
        spans,
        workMs: spansMs(workSpans(spans)),
        signal: taken.get(step.step_seq) ?? null,
      };
    });
}

/** The rows of nodes in the order of their start; one that did not start is
 * last. */
function byStart(rows: TimelineRow[]): TimelineRow[] {
  const startMs = ({ step }: TimelineRow): number => (step.started_at === null ? Number.MAX_VALUE : instantMs(step.started_at));
  return [...rows].sort((a, b) => startMs(a) - startMs(b) || a.step.step_seq - b.step.step_seq);
}

/** Puts the steps of each opened child run under the row of its node. */
const withChildRows = (rows: TimelineRow[], childTimes: ChildTimes, nowMs: number): TimelineRow[] =>
  rows.flatMap(row => {
    const runId = row.step.child_workflow_run_id;
    const child = runId === null ? undefined : childTimes.get(runId);
    return child === undefined ? [row] : [row, ...byStart(rowsOf(child.detail, child.timing, runId, nowMs))];
  });

/** The timeline of a run at `nowMs`, with at most `shown` of its own steps: the
 * first nodes of a graph, the newest steps of a durable function. */
export function runTimeline(
  detail: WorkflowDetail,
  timing: StepTiming,
  childTimes: ChildTimes,
  isLost: (turn: WakeUpTurn) => boolean,
  nowMs: number,
  shown: number
): Timeline {
  const { run, steps, signals, wake_ups: turns } = detail;
  const isGraph = run.form === 'GRAPH';
  const all = rowsOf(detail, timing, null, nowMs);
  const own = isGraph ? byStart(all).slice(0, shown) : all.slice(-shown);
  const rows = withChildRows(own, childTimes, nowMs);
  const hiddenRows = all.length - own.length;
  const startMs = isGraph ? instantMs(run.started_at) : axisStart(detail, segmentSpans(run, turns, nowMs), own, hiddenRows);
  const endMs = run.ended_at === null ? nowMs : instantMs(run.ended_at);
  const isInView = (at: string): boolean => instantMs(at) >= startMs;
  const code = isGraph ? [] : turnSpans(run, turns, isLost, nowMs).filter(({ toMs }) => toMs > startMs);
  return {
    axis: timeAxis(startMs, endMs, [...code, ...rows.flatMap(row => row.spans)]),
    code,
    publishes: steps.filter(step => step.kind === 'PUBLISHED_VALUE' && isInView(step.recorded_at)),
    keptSignals: isGraph ? [] : signals.filter(signal => signal.consumed_by_step_seq === null && isInView(signal.arrived_at)),
    quarantinedMs: isGraph || run.quarantine_reason === null || run.quarantined_at === null ? null : instantMs(run.quarantined_at),
    rows: rows.map(row => ({ ...row, signal: row.signal !== null && isInView(row.signal.arrived_at) ? row.signal : null })),
    hiddenRows,
  };
}
