import { describe, expect, it } from 'vitest';

import { queueLoads } from '@/lib/queue-load';
import { fleetNow } from '@/test/server-views';
import type { Fleet } from '@/types/api';

const FLEET: Fleet = { ...fleetNow, oldest_tasks: { kind: 'READ', value: [{ queue: 'default', execution: 'ISOLATED', age_ms: 9_000 }] } };
const loadOf = (fleet: Fleet, name: string) => queueLoads(fleet).find(queue => queue.name === name)!;

describe('the load of a queue', () => {
  it('adds up its tasks and its turns, and keeps what no worker can claim apart', () => {
    const load = loadOf(FLEET, 'default');
    expect(load.held).toEqual({ kind: 'READ', count: 9, capped: false });
    expect(load.waiting).toEqual({ kind: 'READ', count: 200_000, capped: true });
    expect(load.parked).toEqual({ kind: 'READ', count: 8, capped: false });
    expect(load.oldestMs).toEqual({ kind: 'READ', ms: 9_000 });
  });

  it('gives no number for a part that failed, which is not zero', () => {
    const failed = { kind: 'FAILED' } as const;
    const load = loadOf({ ...FLEET, waiting_tasks: failed, held_tasks: failed, wake_ups: failed, coverage: failed }, 'default');
    expect([load.held, load.waiting, load.parked, load.oldestMs]).toEqual([failed, failed, failed, failed]);
    expect(load.gaps).toEqual([]);
  });

  it('counts a retry in its backoff as not claimable yet, so it needs no oldest wait', () => {
    const empty = { kind: 'READ' as const, value: [] };
    const retries = { ...FLEET, waiting_tasks: empty, held_tasks: empty, oldest_tasks: empty, wake_ups: { kind: 'READ' as const, value: { waiting: [], oldest: [] } } };
    expect(loadOf(retries, 'default')).toMatchObject({
      waiting: { count: 0 },
      parked: { count: 2 },
      oldestMs: { kind: 'NOTHING_WAITS' },
    });
  });

  it('says that nothing waits when no age is there', () => {
    expect(loadOf(FLEET, 'reports').oldestMs).toEqual({ kind: 'NOTHING_WAITS' });
  });

  it('names the modes that no worker serves, and the pause', () => {
    expect(loadOf(FLEET, 'reports')).toMatchObject({ gaps: [{ execution: 'SHARED_ASYNC', why: 'unserved' }], pausedAt: '2026-12-23T04:27:40Z' });
    expect(loadOf(FLEET, 'mail').gaps).toEqual([{ execution: 'SHARED_ASYNC', why: 'no_capacity' }]);
    expect(loadOf(FLEET, 'default')).toMatchObject({ gaps: [], pausedAt: null });
  });

  it('has the queues that no worker serves first, then the fullest', () => {
    expect(queueLoads(FLEET).map(queue => queue.name)).toEqual(['mail', 'reports', 'default']);
  });
});
