// The workers of the fleet by their profile, and the ended ones. Pure.

import { instantMs } from '@/lib/time-text';
import type { Worker } from '@/types/api';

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

/** The busy seats and all seats of `workers`. */
export function seatUse(workers: Worker[]): { busy: number; seats: number } {
  const snapshots = workers.flatMap(({ snapshot }) => (snapshot === null ? [] : [snapshot]));
  return {
    busy: snapshots.flatMap(({ children }) => children).reduce((sum, child) => sum + child.occupants, 0),
    seats: snapshots.reduce((sum, { seats }) => sum + seats.isolated + seats.shared_async + seats.shared_thread, 0),
  };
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
