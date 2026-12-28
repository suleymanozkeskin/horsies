import { describe, expect, it } from 'vitest';

import {
  CUT_PCT,
  drawingNow,
  isInstant,
  phaseTotals,
  runTimeline,
  segmentSpans,
  stepSpans,
  stepSubject,
  timeAxis,
  timePct,
  timeTicks,
  turnSpans,
  type Span,
} from '@/lib/run-timeline';
import { instantMs } from '@/lib/time-text';
import { quarantinedDurableRun, stepTiming, waitingGraphRun } from '@/test/server-views';
import type { AttemptTimes, Step, WakeUpTurn, WorkflowDetail, WorkflowRun } from '@/types/api';

const BASE_MS = Date.parse('2026-12-23T10:00:00Z');
const at = (seconds: number): string => new Date(BASE_MS + seconds * 1_000).toISOString();
const ms = (seconds: number): number => BASE_MS + seconds * 1_000;

const detail: WorkflowDetail = quarantinedDurableRun;
const run = (facts: Partial<WorkflowRun>): WorkflowRun => ({
  ...detail.run,
  started_at: at(0),
  ended_at: null,
  wake_up: null,
  ...facts,
});
const step = (facts: Partial<Step>): Step => ({
  ...detail.steps[0]!,
  recorded_at: at(0),
  started_at: at(0),
  ended_at: null,
  ...facts,
});
const turn = (facts: Partial<WakeUpTurn>): WakeUpTurn => ({ ...detail.wake_ups[0]!, ...facts });
const attempt = (facts: Partial<AttemptTimes>): AttemptTimes => ({
  attempt: 1,
  due_at: at(0),
  claimed_at: null,
  began_at: null,
  worker_id: null,
  end: { kind: 'OPEN' },
  ...facts,
});
const busy = (from: number, to: number): Span => ({ phase: 'running', fromMs: ms(from), toMs: ms(to), isOpen: false });

/** Spans as short texts: the phase, from and to in seconds, `…` for an open one. */
const texts = (spans: Span[]): string[] =>
  spans.map(each => `${each.phase} ${(each.fromMs - BASE_MS) / 1_000}-${(each.toMs - BASE_MS) / 1_000}${each.isOpen ? '…' : ''}`);

describe('the spans of a step', () => {
  it('follow the attempts, and end with the time that the run needed to record the end', () => {
    const attempts = [
      attempt({ claimed_at: at(1), began_at: at(2), end: { kind: 'RETRIED', ended_at: at(4), error_code: 'TIMEOUT' } }),
      attempt({ attempt: 2, due_at: at(6), claimed_at: at(7), began_at: at(8), end: { kind: 'FINAL', ended_at: at(9), outcome: 'COMPLETED', error_code: null } }),
    ];
    expect(texts(stepSpans(step({ ended_at: at(10) }), { step_seq: 1, attempts }, ms(99)))).toEqual([
      'queue wait 0-1',
      'seat wait 1-2',
      'running 2-4',
      'retry wait 4-6',
      'queue wait 6-7',
      'seat wait 7-8',
      'running 8-9',
      'advancing 9-10',
    ]);
  });

  it('have no wait for a step that runs inside a turn, which was claimed before the step was due', () => {
    const inside = attempt({ due_at: at(5), claimed_at: at(1), began_at: at(5), end: { kind: 'FINAL', ended_at: at(6), outcome: 'COMPLETED', error_code: null } });
    expect(texts(stepSpans(step({ kind: 'DATABASE_TASK', ended_at: at(6) }), { step_seq: 1, attempts: [inside] }, ms(99)))).toEqual(['running 5-6']);
  });

  it('go on to now in the phase that is open', () => {
    const spansOf = (facts: Partial<AttemptTimes>) => texts(stepSpans(step({}), { step_seq: 1, attempts: [attempt(facts)] }, ms(5)));
    expect(spansOf({})).toEqual(['queue wait 0-5…']);
    expect(spansOf({ claimed_at: at(1) })).toEqual(['queue wait 0-1', 'seat wait 1-5…']);
    expect(spansOf({ claimed_at: at(1), began_at: at(2) })).toEqual(['queue wait 0-1', 'seat wait 1-2', 'running 2-5…']);
  });

  it('end the wait of an attempt that ended before a worker claimed it', () => {
    const end = { kind: 'FINAL', ended_at: at(3), outcome: 'CANCELLED', error_code: null } as const;
    expect(texts(stepSpans(step({ ended_at: at(3) }), { step_seq: 1, attempts: [attempt({ end })] }, ms(5)))).toEqual(['queue wait 0-3']);
  });

  it('are one wait for a step without a task run', () => {
    const phaseOf = (kind: Step['kind']) => texts(stepSpans(step({ kind, task_run_id: null, ended_at: at(3) }), undefined, ms(5)));
    expect(phaseOf('SLEEP')).toEqual(['sleep 0-3']);
    expect(phaseOf('CHILD_WORKFLOW')).toEqual(['child run 0-3']);
    expect(phaseOf('SIGNAL_WAIT')).toEqual(['signal wait 0-3']);
    expect(phaseOf('WAIT_FOR_ALL')).toEqual(['step wait 0-3']);
    expect(phaseOf('PUBLISHED_VALUE')).toEqual([]);
  });

  it('show how long a node of a graph waited for the nodes before it', () => {
    const node = step({ kind: 'SLEEP', segment: null, task_run_id: null, started_at: at(2), ended_at: at(3) });
    expect(texts(stepSpans(node, undefined, ms(5)))).toEqual(['before start 0-2', 'sleep 2-3']);
    const waiting = { ...node, started_at: null, ended_at: null };
    expect(texts(stepSpans(waiting, undefined, ms(5)))).toEqual(['before start 0-5…']);
  });

  it('add up for each phase', () => {
    expect(phaseTotals([busy(0, 1), { ...busy(1, 4), phase: 'queue wait' }, busy(5, 7)])).toEqual([
      { phase: 'queue wait', ms: 3_000 },
      { phase: 'running', ms: 3_000 },
    ]);
  });
});

describe('the turns of the code', () => {
  const ended = [turn({ generation: 1, began_at: at(0), ended_at: at(1) }), turn({ generation: 2, began_at: at(3), ended_at: at(4) })];
  const claimed = { ...waitingGraphRun.run.wake_up, queue_state: 'CLAIMED', claimed_at: at(6) } as const;
  const counters = detail.run.wake_up_counters;

  it('mark a lost turn', () => {
    expect(texts(turnSpans(run({}), ended, each => each.generation === 2, ms(9)))).toEqual(['code 0-1', 'lost turn 3-4']);
  });

  it('have the turn that runs now', () => {
    const running = run({ wake_up: claimed, wake_up_counters: { ...counters, began_at: at(7) } });
    expect(texts(turnSpans(running, ended, () => false, ms(9)))).toEqual(['code 0-1', 'code 3-4', 'code 7-9…']);
  });

  it('have no running turn while the claimed one has not begun', () => {
    const waiting = run({ wake_up: claimed, wake_up_counters: { ...counters, began_at: at(3) } });
    expect(texts(turnSpans(waiting, ended, () => false, ms(9)))).toEqual(['code 0-1', 'code 3-4']);
  });
});

describe('the segments of a run', () => {
  const border = (seconds: number) => turn({ began_at: at(seconds - 1), ended_at: at(seconds), ended_how: 'NEW_SEGMENT' });
  const spansOf = (facts: Partial<WorkflowRun>, turns: WakeUpTurn[]) =>
    segmentSpans(run(facts), turns, ms(30)).map(each => [each.segment, (each.fromMs - BASE_MS) / 1_000, (each.toMs - BASE_MS) / 1_000, each.isOpen]);

  it('go from border to border, and the last one goes on', () => {
    expect(spansOf({ segment: 3 }, [border(10), turn({}), border(25)])).toEqual([
      [1, 0, 10, false],
      [2, 10, 25, false],
      [3, 25, 30, true],
    ]);
  });

  it('end with the run', () => {
    expect(spansOf({ segment: 1, ended_at: at(8) }, [])).toEqual([[1, 0, 8, false]]);
  });

  it('leave out each segment whose start is not known', () => {
    expect(spansOf({ segment: 9 }, [border(25)])).toEqual([[9, 25, 30, true]]);
    expect(spansOf({ segment: 9 }, [])).toEqual([]);
  });

  it('are none for a graph', () => {
    expect(spansOf({ segment: null }, [])).toEqual([]);
  });
});

describe('the axis', () => {
  it('cuts a long idle stretch, and gives the time around it the room', () => {
    const axis = timeAxis(ms(0), ms(100), [busy(0, 10), busy(90, 100)]);
    expect(axis.cuts).toHaveLength(1);
    const [cut] = axis.cuts;
    expect(cut!.fromMs).toBeGreaterThan(ms(10));
    expect(cut!.toMs).toBeLessThan(ms(90));
    expect(timePct(axis, cut!.toMs) - timePct(axis, cut!.fromMs)).toBeCloseTo(CUT_PCT);
    expect(timePct(axis, ms(10))).toBeGreaterThan(40);
    expect([timePct(axis, ms(0)), timePct(axis, ms(100))].map(Math.round)).toEqual([0, 100]);
  });

  it('cuts nothing out of a run that is always busy, or out of a short one', () => {
    expect(timeAxis(ms(0), ms(100), [busy(0, 50), busy(51, 100)]).cuts).toEqual([]);
    expect(timeAxis(ms(0), ms(3), [busy(0, 0.5), busy(2.5, 3)]).cuts).toEqual([]);
  });

  it('cuts the wait at the end of a run that still waits', () => {
    expect(timeAxis(ms(0), ms(3_600), [busy(0, 1)]).cuts).toHaveLength(1);
  });

  it('cuts the longest four stretches of many', () => {
    const spans = Array.from({ length: 7 }, (_, place) => busy(place * 100, place * 100 + 1 + place));
    expect(timeAxis(ms(0), ms(607), spans).cuts).toHaveLength(4);
  });

  it('never goes backwards, and holds a time outside of it at its end', () => {
    const axis = timeAxis(ms(0), ms(100), [busy(0, 10), busy(90, 100)]);
    const places = Array.from({ length: 101 }, (_, second) => timePct(axis, ms(second)));
    expect(places).toEqual([...places].sort((a, b) => a - b));
    expect(timePct(axis, ms(-5))).toBe(0);
    expect(timePct(axis, ms(500))).toBeCloseTo(100);
  });

  it('labels whole steps, in whole milliseconds, away from each other', () => {
    expect(timeTicks(timeAxis(ms(0), ms(10), [busy(0, 10)])).map(tick => tick.sinceMs)).toEqual([0, 2_000, 4_000, 6_000, 8_000]);
    expect(timeTicks(timeAxis(ms(0), ms(0.003), [busy(0, 0.003)])).map(tick => tick.sinceMs)).toEqual([0, 1, 2]);
    const cut = timeTicks(timeAxis(ms(0), ms(100), [busy(0, 10), busy(90, 100)]));
    expect(cut.some(tick => tick.sinceMs >= 90_000)).toBe(true);
    expect(cut.slice(1).every((tick, place) => tick.pct - cut[place]!.pct >= 7)).toBe(true);
  });

  it('has a place for a run that has just started', () => {
    const axis = timeAxis(ms(0), ms(0), []);
    expect(timePct(axis, ms(0))).toBe(0);
    expect(timeTicks(axis).map(tick => tick.sinceMs)).toEqual([0]);
  });
});

describe('the name of a step', () => {
  const none = new Map<number, never>();

  it('is the value that it published', () => {
    expect(stepSubject(step({ name: null, published_name: 'site_progress', kind: 'PUBLISHED_VALUE' }), none, none)).toBe('site_progress');
  });

  it('is its task, its signal, its length or the steps that it waits for', () => {
    expect(stepSubject(step({ name: 'inspect' }), none, none)).toBe('inspect');
    expect(stepSubject(step({ name: null, kind: 'SLEEP', due_at: at(4) }), none, none)).toBe('4.00s');
    const signal = { ...detail.signals[0]!, consumed_by_step_seq: 1 };
    expect(stepSubject(step({ name: null, kind: 'SIGNAL_WAIT' }), new Map([[1, signal]]), none)).toBe('note');
    expect(stepSubject(step({ name: null, kind: 'WAIT_FOR_ALL', wait_members: [2, 3] }), none, none)).toBe('all of steps 2, 3');
    const names = new Map([[1, ['approval', 'perennial.end_request']]]);
    expect(stepSubject(step({ name: null, kind: 'WAIT_FOR_FIRST' }), none, names)).toBe('approval or end request');
  });
});

describe('the time of the drawing', () => {
  it('is the newest time of the server while the clock of the browser is behind it', () => {
    const newest = Math.max(...detail.wake_ups.map(each => instantMs(each.ended_at)));
    expect(drawingNow(0, detail, stepTiming)).toBe(newest);
    expect(drawingNow(newest + 5, detail, undefined)).toBe(newest + 5);
  });
});

describe('the whole drawing', () => {
  const nowMs = instantMs('2026-12-23T04:30:00Z');
  const timelineOf = (each: WorkflowDetail, shown = 200) => runTimeline(each, stepTiming, new Map(), () => false, nowMs, shown);

  it('has a row for each step that takes time, and marks for the others', () => {
    const timeline = timelineOf(detail);
    expect(detail.steps.filter(isInstant).map(each => each.kind)).toEqual(['PUBLISHED_VALUE']);
    expect(timeline.rows.map(row => row.step.step_seq)).toEqual([1, 2, 3, 4, 5]);
    expect(timeline.publishes.map(each => each.published_name)).toEqual(['stage']);
    expect(timeline.keptSignals.map(signal => signal.name)).toEqual(['note']);
    expect(timeline.axis.startMs).toBe(instantMs(detail.run.started_at));
  });

  it('has the time of a quarantine only while one holds the run', () => {
    expect(timelineOf(detail).quarantinedMs).toBe(instantMs(detail.run.quarantined_at!));
    const free = { ...detail, run: { ...detail.run, quarantine_reason: null, quarantined_at: null } };
    expect(timelineOf(free).quarantinedMs).toBeNull();
  });

  it('puts a taken signal on the row of its wait', () => {
    const signals = [{ ...detail.signals[0]!, consumed_by_step_seq: 5 }];
    const timeline = timelineOf({ ...detail, signals });
    expect(timeline.rows.map(row => row.signal?.name ?? null)).toEqual([null, null, null, null, 'note']);
    expect(timeline.keptSignals).toEqual([]);
  });

  it('starts at the first row that it shows, and leaves out what came before', () => {
    const early = { ...detail.signals[0]!, arrived_at: detail.run.started_at };
    const timeline = timelineOf({ ...detail, signals: [early] }, 2);
    expect(timeline.hiddenRows).toBe(3);
    expect(timeline.axis.startMs).toBe(instantMs(detail.steps[3]!.recorded_at));
    expect(timeline.keptSignals).toEqual([]);
  });

  it('starts at the border of the current segment', () => {
    const border = turn({ began_at: '2026-12-23T04:28:00Z', ended_at: '2026-12-23T04:28:05Z', ended_how: 'NEW_SEGMENT' });
    const second = { ...detail, run: { ...detail.run, segment: 2 }, steps: [], steps_truncated: true, wake_ups: [border] };
    const timeline = timelineOf(second);
    expect(timeline.axis.startMs).toBe(instantMs(border.ended_at));
    expect(timeline.code).toEqual([]);
  });

  it('starts at the first step or turn when the border is not in the list', () => {
    const later = { ...detail, run: { ...detail.run, segment: 9 }, steps_truncated: true };
    expect(timelineOf(later).axis.startMs).toBe(instantMs(detail.steps[0]!.recorded_at));
    expect(timelineOf({ ...later, steps: [] }).axis.startMs).toBe(instantMs(detail.wake_ups[0]!.began_at));
  });

  it('has the nodes of a graph in the order of their start, with no row for its engine', () => {
    const graph: WorkflowDetail = waitingGraphRun;
    const timeline = timelineOf(graph);
    const starts = timeline.rows.flatMap(row => (row.step.started_at === null ? [] : [instantMs(row.step.started_at)]));
    expect(starts).toEqual([...starts].sort((a, b) => a - b));
    expect(timeline.rows).toHaveLength(graph.steps.length);
    expect(timeline.rows.slice(starts.length).every(row => row.step.started_at === null)).toBe(true);
    expect(timeline.code).toEqual([]);
    expect(timeline.axis.startMs).toBe(instantMs(graph.run.started_at));
    expect(timelineOf(graph, 1).hiddenRows).toBe(graph.steps.length - 1);
  });

  it('puts the steps of an opened child run under its node', () => {
    const graph: WorkflowDetail = waitingGraphRun;
    const childId = graph.steps.find(each => each.child_workflow_run_id !== null)!.child_workflow_run_id!;
    const childTimes = new Map([[childId, { detail, timing: stepTiming }]]);
    const { rows } = runTimeline(graph, { steps: [], attempts_truncated: false }, childTimes, () => false, nowMs, 200);
    const place = rows.findIndex(row => row.step.child_workflow_run_id === childId);
    expect(rows.slice(place + 1, place + 6).map(row => [row.childRunId, row.step.step_seq])).toEqual([1, 2, 3, 4, 5].map(seq => [childId, seq]));
    expect(rows).toHaveLength(graph.steps.length + 5);
  });
});
