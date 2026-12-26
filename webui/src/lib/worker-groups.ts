// The workers of the fleet by their profile, and the ended ones. Pure.

import { instantMs } from '@/lib/time-text';
import type { ChildrenConfiguration, ExecutionMode, Fleet, Worker, WorkerStart } from '@/types/api';

export interface Profile {
  name: string;
  workers: Worker[];
}

/** The live and the draining workers by profile, in name order. A worker with
 * no snapshot has not told its profile. */
export function profilesOf(workers: Worker[]): Profile[] {
  const byName = new Map<string, Worker[]>();
  for (const worker of workers) {
    if (worker.liveness.kind === 'live' || worker.liveness.kind === 'draining') {
      const name = worker.snapshot?.profile_name ?? 'no profile';
      byName.set(name, [...(byName.get(name) ?? []), worker]);
    }
  }
  return [...byName].map(([name, own]) => ({ name, workers: own })).sort((a, b) => a.name.localeCompare(b.name));
}

/** The seats of one mode of a worker. */
export interface ModeSeats {
  execution: ExecutionMode;
  seats: number;
  /** The child processes that it started with, and the seats of each. `null`: it started with no profile. */
  split: { processes: number; each: number } | null;
  /** `null`: the reading of the running work failed or is not here. */
  busy: number | null;
}

/** The execution modes in the order of every list of the page. */
export const EXECUTIONS = ['ISOLATED', 'SHARED_ASYNC', 'SHARED_THREAD'] as const;

/** The child processes of `execution` that a worker started with. The snapshot
 * lacks a process that is being replaced, so it does not say the split. */
export function childrenOfMode({ profile }: WorkerStart, execution: ExecutionMode): ChildrenConfiguration | null {
  if (profile === null) {
    return null;
  }
  switch (execution) {
    case 'ISOLATED':
      return profile.isolated;
    case 'SHARED_ASYNC':
      return profile.shared_async;
    case 'SHARED_THREAD':
      return profile.shared_thread;
  }
}

/** The modes with a seat of `worker`. The number of the seats is of its start,
 * and the busy ones are of the moment of the queues. */
export function modeSeats({ worker_id, snapshot, start }: Worker, fleet: Fleet | undefined): ModeSeats[] {
  if (snapshot === null) {
    return [];
  }
  const { seats } = snapshot;
  const all: Record<ExecutionMode, number> = { ISOLATED: seats.isolated, SHARED_ASYNC: seats.shared_async, SHARED_THREAD: seats.shared_thread };
  const running = fleet?.busy_seats;
  return EXECUTIONS.filter(execution => all[execution] > 0).map(execution => {
    const children = childrenOfMode(start, execution);
    return {
      execution,
      seats: all[execution],
      split: children === null ? null : { processes: children.children, each: children.seats_per_child },
      busy: running?.kind === 'READ' ? (running.value.find(work => work.worker_id === worker_id && work.execution === execution)?.busy ?? 0) : null,
    };
  });
}

/** The busy seats and all seats of `modes`. */
export const seatUse = (modes: readonly ModeSeats[]): { busy: number | null; seats: number } => ({
  busy: modes.reduce<number | null>((sum, { busy }) => (sum === null || busy === null ? null : sum + busy), 0),
  seats: modes.reduce((sum, { seats }) => sum + seats, 0),
});

/** A live worker that is not draining: only such a worker claims work. */
export const claims = ({ liveness }: Worker): boolean => liveness.kind === 'live';

/** Whether `worker` told that it serves `queue`. */
export const serves = ({ snapshot }: Worker, queue: string): boolean => snapshot !== null && snapshot.queues.includes(queue);

/** The workers that claim from `queue`, and their seats of its `modes`. */
export function servedBy(workers: readonly Worker[], queue: string, modes: ReadonlySet<ExecutionMode>): { workers: number; seats: number } {
  const own = workers.filter(worker => claims(worker) && serves(worker, queue));
  const seats = own.flatMap(worker => modeSeats(worker, undefined)).filter(mode => modes.has(mode.execution));
  return { workers: own.length, seats: seats.reduce((sum, mode) => sum + mode.seats, 0) };
}

/** The seats of `execution` of a worker that are free in a child process that
 * takes no new work. */
const outOfService = ({ snapshot }: Worker, { execution, split }: ModeSeats): number =>
  (snapshot?.children ?? [])
    .filter(child => child.execution === execution && child.state !== 'SERVING')
    .reduce((sum, child) => sum + Math.max((split?.each ?? 1) - child.occupants, 0), 0);

/** The seats of `execution` that can take work now, over the workers that claim.
 * `free`: `null` while the running work is not read. */
export function freeSeats(workers: readonly Worker[], fleet: Fleet | undefined, execution: ExecutionMode): { free: number | null; seats: number } {
  let free: number | null = 0;
  let seats = 0;
  for (const worker of workers.filter(claims)) {
    for (const mode of modeSeats(worker, fleet).filter(each => each.execution === execution)) {
      seats += mode.seats;
      free = free === null || mode.busy === null ? null : free + Math.max(mode.seats - mode.busy - outOfService(worker, mode), 0);
    }
  }
  return { free, seats };
}

/** The workers that stopped or died, the newest end first. */
export function endedWorkers(workers: Worker[]): { worker: Worker; atMs: number }[] {
  return workers
    .flatMap(worker => {
      switch (worker.liveness.kind) {
        case 'live':
        case 'draining':
          return [];
        case 'stopped':
          return [{ worker, atMs: instantMs(worker.liveness.stopped_at) }];
        case 'dead':
          return [{ worker, atMs: instantMs(worker.liveness.dead_at) }];
      }
    })
    .sort((a, b) => b.atMs - a.atMs);
}
