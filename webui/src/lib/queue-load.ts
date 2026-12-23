// The model of the queues: what each one holds, what waits in it, and whether
// a worker serves it. Pure.

import type { CapUse, ExecutionMode, Fleet, HeldTasks, Part } from '@/types/api';

/** A number of the fleet reading. A part of the reading that failed gives no
 * number, which is not zero. */
export type Count = { kind: 'READ'; count: number; capped: boolean } | { kind: 'FAILED' };

/** Why no worker takes the work of a queue in one execution mode. */
export interface CoverageGap {
  execution: ExecutionMode;
  why: 'unserved' | 'no_capacity';
}

export type QueueCap = { kind: 'NO_CAP' } | ({ kind: 'CAPPED' } & CapUse) | { kind: 'FAILED' };

/** What the unclaimed work of a queue waits for. */
export const WAITS = ['seat', 'cap', 'limit', 'later'] as const;
export type Wait = (typeof WAITS)[number];

export interface QueueLoad {
  name: string;
  /** The claimed and running tasks and turns. */
  held: Count;
  cap: QueueCap;
  waits: Record<Wait, Count>;
  oldestMs: { kind: 'READ'; ms: number } | { kind: 'NOTHING_WAITS' } | { kind: 'FAILED' };
  gaps: CoverageGap[];
  /** `null`: the queue is not paused. */
  pausedAt: string | null;
}

interface Counted {
  queue: string;
  count: number;
  capped?: boolean;
}

const sumOf = (counts: Counted[], queue: string): Count => {
  const own = counts.filter(each => each.queue === queue);
  return { kind: 'READ', count: own.reduce((sum, { count }) => sum + count, 0), capped: own.some(({ capped }) => capped === true) };
};

const both = (a: Count, b: Count): Count =>
  a.kind === 'FAILED' || b.kind === 'FAILED' ? { kind: 'FAILED' } : { kind: 'READ', count: a.count + b.count, capped: a.capped || b.capped };

const partCount = (part: Part<Counted[]>, queue: string): Count => (part.kind === 'FAILED' ? part : sumOf(part.value, queue));

const heldTasks = ({ held_tasks: held }: Fleet, queue: string, states: readonly HeldTasks['state'][]): Count =>
  held.kind === 'FAILED'
    ? held
    : sumOf(
        held.value.filter(each => states.includes(each.state)),
        queue
      );

const turnsOf = ({ wake_ups }: Fleet, queue: string, which: 'held' | 'waits_for_limit_place' | 'waiting'): Count =>
  wake_ups.kind === 'FAILED' ? wake_ups : sumOf(wake_ups.value[which], queue);

function capOf({ caps }: Fleet, queue: string): QueueCap {
  if (caps.kind === 'FAILED') {
    return caps;
  }
  const own = caps.value.queues.find(each => each.queue === queue);
  return own === undefined ? { kind: 'NO_CAP' } : { kind: 'CAPPED', ...own.cap };
}

const freeOf = ({ limit, in_use }: CapUse): number => Math.max(limit - in_use, 0);

/** How much more work of `queue` the caps allow now: what the cap of the queue
 * and the cap of the cluster leave, the smaller one. */
function roomOf({ caps }: Fleet, queue: string): number | 'NOT_READ' {
  if (caps.kind === 'FAILED') {
    return 'NOT_READ';
  }
  const own = caps.value.queues.filter(each => each.queue === queue).map(each => freeOf(each.cap));
  return Math.min(...own, ...(caps.value.cluster === null ? [] : [freeOf(caps.value.cluster)]));
}

const NONE: Count = { kind: 'READ', count: 0, capped: false };

/** The due work of a queue by what it waits for. A worker claims nothing from a
 * paused queue; else the caps leave room for some of the work, which waits for a
 * seat, and the rest waits for the end of another run. */
function dueWaits(due: Count, room: number | 'NOT_READ', isPaused: boolean): Record<'seat' | 'cap' | 'later', Count> {
  if (isPaused) {
    return { seat: NONE, cap: NONE, later: due };
  }
  if (due.kind === 'FAILED' || room === 'NOT_READ') {
    return { seat: { kind: 'FAILED' }, cap: { kind: 'FAILED' }, later: NONE };
  }
  const seat = Math.min(due.count, room);
  const behind = due.count - seat;
  return {
    seat: { kind: 'READ', count: seat, capped: due.capped && behind === 0 },
    cap: { kind: 'READ', count: behind, capped: due.capped && behind > 0 },
    later: NONE,
  };
}

function waitsOf(fleet: Fleet, queue: string, isPaused: boolean): Record<Wait, Count> {
  const due = both(partCount(fleet.waiting_tasks, queue), turnsOf(fleet, queue, 'waiting'));
  const { seat, cap, later } = dueWaits(due, roomOf(fleet, queue), isPaused);
  const notDue = both(heldTasks(fleet, queue, ['NOT_CLAIMABLE_YET', 'WAITS_FOR_WORKFLOW_RUN']), partCount(fleet.later_tasks, queue));
  return {
    seat,
    cap,
    limit: both(heldTasks(fleet, queue, ['WAITS_FOR_LIMIT_PLACE']), turnsOf(fleet, queue, 'waits_for_limit_place')),
    later: both(notDue, later),
  };
}

function oldest({ oldest_tasks: tasks, wake_ups: wakeUps }: Fleet, queue: string): QueueLoad['oldestMs'] {
  if (tasks.kind === 'FAILED' || wakeUps.kind === 'FAILED') {
    return { kind: 'FAILED' };
  }
  const ages = [...tasks.value, ...wakeUps.value.oldest].filter(each => each.queue === queue).map(each => each.age_ms);
  return ages.length === 0 ? { kind: 'NOTHING_WAITS' } : { kind: 'READ', ms: Math.max(...ages) };
}

function gapsOf({ coverage }: Fleet, queue: string): CoverageGap[] {
  return coverage.kind === 'FAILED'
    ? []
    : coverage.value.classes.flatMap(each =>
        each.queue === queue && each.coverage.kind !== 'served' ? [{ execution: each.execution, why: each.coverage.kind }] : []
      );
}

const size = (count: Count): number => (count.kind === 'READ' ? count.count : 0);
const queueSize = ({ held, waits }: QueueLoad): number => size(held) + WAITS.reduce((sum, wait) => sum + size(waits[wait]), 0);

/** Every queue that the reading names: first those that no worker serves, then
 * the fullest. */
export function queueLoads(fleet: Fleet): QueueLoad[] {
  const covered = fleet.coverage.kind === 'READ' ? fleet.coverage.value.classes.map(each => each.queue) : [];
  const names = [...new Set([...fleet.queues, ...covered, ...fleet.paused_queues.map(each => each.queue_name)])];
  const pausedAt = (name: string): string | null => fleet.paused_queues.find(each => each.queue_name === name)?.paused_at ?? null;
  return names
    .map(name => ({
      name,
      held: both(heldTasks(fleet, name, ['CLAIMED', 'RUNNING', 'CANCELLING']), turnsOf(fleet, name, 'held')),
      cap: capOf(fleet, name),
      waits: waitsOf(fleet, name, pausedAt(name) !== null),
      oldestMs: oldest(fleet, name),
      gaps: gapsOf(fleet, name),
      pausedAt: pausedAt(name),
    }))
    .sort((a, b) => Number(b.gaps.length > 0) - Number(a.gaps.length > 0) || queueSize(b) - queueSize(a) || a.name.localeCompare(b.name));
}

/** The due work of one execution mode, over the queues that are not paused. */
export interface DueOfMode {
  seat: Count;
  cap: Count;
}

const dueCounts = ({ waiting_tasks: tasks, wake_ups: turns }: Fleet, queue: string): Part<(Counted & { execution: ExecutionMode })[]> =>
  tasks.kind === 'FAILED' || turns.kind === 'FAILED'
    ? { kind: 'FAILED' }
    : { kind: 'READ', value: [...tasks.value, ...turns.value.waiting].filter(each => each.queue === queue) };

/** What the due work of `execution` waits for. The caps count a queue and not a
 * mode, and the reading does not say which work gets the room that a cap has
 * left: a queue with due work in two modes shares it in proportion. */
export function dueOfMode(fleet: Fleet, execution: ExecutionMode): DueOfMode {
  const total: DueOfMode = { seat: NONE, cap: NONE };
  for (const { name, waits, pausedAt } of queueLoads(fleet)) {
    const due = dueCounts(fleet, name);
    if (due.kind === 'FAILED' || waits.seat.kind === 'FAILED' || waits.cap.kind === 'FAILED') {
      return { seat: { kind: 'FAILED' }, cap: { kind: 'FAILED' } };
    }
    const own = sumOf(
      due.value.filter(each => each.execution === execution),
      name
    );
    const all = waits.seat.count + waits.cap.count;
    if (pausedAt === null && own.kind === 'READ' && own.count > 0 && all > 0) {
      const seat = Math.round((waits.seat.count * own.count) / all);
      total.seat = both(total.seat, { kind: 'READ', count: seat, capped: waits.seat.capped });
      total.cap = both(total.cap, { kind: 'READ', count: own.count - seat, capped: waits.cap.capped });
    }
  }
  return total;
}

/** The modes that the tasks and the workflows of `queue` have. */
export function modesOfQueue(fleet: Fleet, queue: string): ReadonlySet<ExecutionMode> {
  const due = dueCounts(fleet, queue);
  const held = fleet.held_tasks.kind === 'READ' ? fleet.held_tasks.value : [];
  const covered = fleet.coverage.kind === 'READ' ? fleet.coverage.value.classes : [];
  const classes = [...(due.kind === 'READ' ? due.value : []), ...held, ...covered];
  return new Set(classes.filter(each => each.queue === queue).map(each => each.execution));
}
