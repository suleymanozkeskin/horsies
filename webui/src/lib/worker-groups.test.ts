import { describe, expect, it } from 'vitest';

import { sinceStart } from '@/lib/load-chart';
import { endedWorkers, profilesOf, seatUse } from '@/lib/worker-groups';
import { workerFacts, workerLoad } from '@/test/server-views';
import type { Worker, WorkerLiveness, WorkerSnapshot } from '@/types/api';

const first: Worker = workerFacts.workers.find(each => each.snapshot !== null)!;
const snapshot: WorkerSnapshot = first.snapshot!;
const worker = (worker_id: number, liveness: WorkerLiveness, profile: string | null): Worker => ({
  ...first,
  worker_id,
  liveness,
  snapshot: profile === null ? null : { ...snapshot, profile_name: profile },
});
const WORKERS = [
  worker(1, { kind: 'live' }, 'web'),
  worker(2, { kind: 'draining', requested_at: '2026-12-23T10:00:00Z' }, 'mail'),
  worker(3, { kind: 'stopped', stopped_at: '2026-12-23T10:00:00Z' }, 'web'),
  worker(4, { kind: 'dead', dead_at: '2026-12-23T10:01:00Z' }, null),
  worker(5, { kind: 'live' }, null),
];

describe('the workers of the fleet', () => {
  it('stand by profile while they are up', () => {
    expect(profilesOf(WORKERS).map(({ name, workers }) => [name, workers.map(each => each.worker_id)])).toEqual([
      ['mail', [2]],
      ['no profile', [5]],
      ['web', [1]],
    ]);
  });

  it('are listed after their end, the newest end first', () => {
    expect(endedWorkers(WORKERS).map(each => each.worker.worker_id)).toEqual([4, 3]);
  });

  it('count the seats of the workers that wrote a snapshot', () => {
    const { seats, children } = snapshot;
    const all = seats.isolated + seats.shared_async + seats.shared_thread;
    expect(seatUse([WORKERS[0]!, WORKERS[4]!])).toEqual({ busy: children.reduce((sum, child) => sum + child.occupants, 0), seats: all });
    expect(seatUse([])).toEqual({ busy: 0, seats: 0 });
  });
});

describe('the window of a load chart', () => {
  it('starts with a worker that is younger than the window, and only then', () => {
    const middle = new Date((Date.parse(workerLoad.from) + Date.parse(workerLoad.until)) / 2).toISOString();
    expect(sinceStart(workerLoad, middle).from).toBe(middle);
    expect(sinceStart(workerLoad, '2020-01-01T00:00:00Z')).toBe(workerLoad);
    expect(sinceStart(workerLoad, null)).toBe(workerLoad);
  });
});
