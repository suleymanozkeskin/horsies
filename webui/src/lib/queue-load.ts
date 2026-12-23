// The model of the queues: what each one holds, what waits in it, and whether
// a worker serves it. Pure.

import type { ExecutionMode, Fleet, Part } from '@/types/api';

/** A number of the fleet reading. A part of the reading that failed gives no
 * number, which is not zero. */
export type Count = { kind: 'READ'; count: number; capped: boolean } | { kind: 'FAILED' };

/** Why no worker takes the work of a queue in one execution mode. */
export interface CoverageGap {
  execution: ExecutionMode;
  why: 'unserved' | 'no_capacity';
}

export interface QueueLoad {
  name: string;
  /** Claimed, running and cancelling. */
  held: Count;
  /** The due tasks and wake-ups that a worker can claim now. */
  waiting: Count;
  /** The live tasks that no worker can claim yet. */
  parked: Count;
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

function heldCount({ held_tasks: held }: Fleet, queue: string, isParked: boolean): Count {
  if (held.kind === 'FAILED') {
    return held;
  }
  const states = ['NOT_CLAIMABLE_YET', 'WAITS_FOR_WORKFLOW_RUN'];
  return sumOf(
    held.value.filter(each => states.includes(each.state) === isParked),
    queue
  );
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
export const queueSize = ({ held, waiting, parked }: QueueLoad): number => size(held) + size(waiting) + size(parked);

/** Every queue that the reading names: first those that no worker serves, then
 * the fullest. */
export function queueLoads(fleet: Fleet): QueueLoad[] {
  const covered = fleet.coverage.kind === 'READ' ? fleet.coverage.value.classes.map(each => each.queue) : [];
  const names = [...new Set([...fleet.queues, ...covered, ...fleet.paused_queues.map(each => each.queue_name)])];
  const turns: Part<Counted[]> = fleet.wake_ups.kind === 'FAILED' ? fleet.wake_ups : { kind: 'READ', value: fleet.wake_ups.value.waiting };
  return names
    .map(name => ({
      name,
      held: heldCount(fleet, name, false),
      waiting: both(partCount(fleet.waiting_tasks, name), partCount(turns, name)),
      parked: both(heldCount(fleet, name, true), partCount(fleet.later_tasks, name)),
      oldestMs: oldest(fleet, name),
      gaps: gapsOf(fleet, name),
      pausedAt: fleet.paused_queues.find(each => each.queue_name === name)?.paused_at ?? null,
    }))
    .sort((a, b) => Number(b.gaps.length > 0) - Number(a.gaps.length > 0) || queueSize(b) - queueSize(a) || a.name.localeCompare(b.name));
}
