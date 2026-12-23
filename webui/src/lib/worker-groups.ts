// The workers of the fleet by their profile, and the ended ones. Pure.

import { instantMs } from '@/lib/time-text';
import type { ExecutionMode, Fleet, Worker } from '@/types/api';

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
  /** The seats lie evenly in more than one seat for each of its processes. */
  split: { processes: number; each: number } | null;
  /** `null`: the reading of the running work failed or is not here. */
  busy: number | null;
}

const EXECUTIONS = ['ISOLATED', 'SHARED_ASYNC', 'SHARED_THREAD'] as const;

/** The modes with a seat of `worker`. The number of the seats is of its start,
 * and the busy ones are of the moment of the queues. */
export function modeSeats({ worker_id, snapshot }: Worker, fleet: Fleet | undefined): ModeSeats[] {
  if (snapshot === null) {
    return [];
  }
  const { seats, children } = snapshot;
  const all: Record<ExecutionMode, number> = { ISOLATED: seats.isolated, SHARED_ASYNC: seats.shared_async, SHARED_THREAD: seats.shared_thread };
  const running = fleet?.busy_seats;
  return EXECUTIONS.filter(execution => all[execution] > 0).map(execution => {
    const processes = children.filter(child => child.mode === execution).length;
    const each = all[execution] / processes;
    return {
      execution,
      seats: all[execution],
      split: execution !== 'ISOLATED' && processes > 0 && Number.isInteger(each) ? { processes, each } : null,
      busy: running?.kind === 'READ' ? (running.value.find(work => work.worker_id === worker_id && work.execution === execution)?.busy ?? 0) : null,
    };
  });
}

/** The busy seats and all seats of `modes`. */
export const seatUse = (modes: readonly ModeSeats[]): { busy: number | null; seats: number } => ({
  busy: modes.reduce<number | null>((sum, { busy }) => (sum === null || busy === null ? null : sum + busy), 0),
  seats: modes.reduce((sum, { seats }) => sum + seats, 0),
});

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
