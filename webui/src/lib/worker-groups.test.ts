import { describe, expect, it } from 'vitest';

import { sinceStart } from '@/lib/load-chart';
import { endedWorkers, freeSeats, modeSeats, profilesOf, seatUse, servedBy } from '@/lib/worker-groups';
import { fleetNow, workerFacts, workerLoad } from '@/test/server-views';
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

  it('have the seats of each mode, and the busy ones from the moment of the queues', () => {
    // One of the two async child processes is being replaced, so the snapshot has one.
    const [child] = snapshot.children;
    const children = [{ ...child!, execution: 'SHARED_ASYNC' as const, pid: 1 }];
    const own: Worker = { ...first, worker_id: 7, snapshot: { ...snapshot, seats: { isolated: 2, shared_async: 40, shared_thread: 3, down: 0 }, children } };
    const modes = modeSeats(own, fleetNow);
    expect(modes).toEqual([
      { execution: 'ISOLATED', seats: 2, split: { processes: 2, each: 1 }, busy: 0 },
      { execution: 'SHARED_ASYNC', seats: 40, split: { processes: 2, each: 20 }, busy: 2 },
      { execution: 'SHARED_THREAD', seats: 3, split: null, busy: 0 },
    ]);
    expect(seatUse(modes)).toEqual({ busy: 2, seats: 45 });
  });

  it('have no busy number while the running work is not read, which is not zero', () => {
    for (const fleet of [undefined, { ...fleetNow, busy_seats: { kind: 'FAILED' as const } }]) {
      const modes = modeSeats(first, fleet);
      expect(modes.length).toBeGreaterThan(0);
      expect(modes.every(({ busy }) => busy === null)).toBe(true);
      expect(seatUse(modes).busy).toBeNull();
    }
  });

  it('have no seats before the first snapshot', () => {
    expect(modeSeats(WORKERS[4]!, fleetNow)).toEqual([]);
    expect(seatUse([])).toEqual({ busy: 0, seats: 0 });
  });
});

describe('the workers of a queue', () => {
  const [child] = snapshot.children;
  const children = [
    { ...child!, execution: 'SHARED_ASYNC' as const, pid: 1, state: 'SERVING' as const, occupants: 2, stuck: 0 },
    { ...child!, execution: 'SHARED_ASYNC' as const, pid: 2, state: 'DRAINING' as const, occupants: 3, stuck: 1 },
  ];
  const seats = { isolated: 0, shared_async: 40, shared_thread: 4, down: 17 };
  const own = (worker_id: number, liveness: WorkerLiveness): Worker => ({ ...first, worker_id, liveness, snapshot: { ...snapshot, seats, children, queues: ['mail'] } });
  const both = [own(7, { kind: 'live' }), own(8, { kind: 'draining', requested_at: '2026-12-23T10:00:00Z' })];

  it('are the live ones that serve it, with their seats of its modes', () => {
    expect(servedBy(both, 'mail', new Set(['SHARED_ASYNC']))).toEqual({ workers: 1, seats: 40 });
    expect(servedBy(both, 'mail', new Set(['SHARED_ASYNC', 'SHARED_THREAD']))).toEqual({ workers: 1, seats: 44 });
    expect(servedBy(both, 'other', new Set(['SHARED_ASYNC']))).toEqual({ workers: 0, seats: 0 });
  });

  it('have no free seat in a draining worker or in a child process that is replaced', () => {
    // 40 seats, 2 busy in the reading, and 17 free ones in the child process that drains.
    expect(freeSeats(both, fleetNow, 'SHARED_ASYNC')).toEqual({ free: 21, seats: 40 });
    expect(freeSeats(both, undefined, 'SHARED_ASYNC')).toEqual({ free: null, seats: 40 });
    expect(freeSeats(both, fleetNow, 'ISOLATED')).toEqual({ free: 0, seats: 0 });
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
