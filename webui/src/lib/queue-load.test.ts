import { describe, expect, it } from 'vitest';

import { queueLoads } from '@/lib/queue-load';
import { fleetNow } from '@/test/server-views';
import type { CapUse, Fleet } from '@/types/api';

const FLEET: Fleet = { ...fleetNow, oldest_tasks: { kind: 'READ', value: [{ queue: 'default', execution: 'ISOLATED', age_ms: 9_000 }] } };
const loadOf = (fleet: Fleet, name: string) => queueLoads(fleet).find(queue => queue.name === name)!;

describe('the load of a queue', () => {
  it('adds up its tasks and its turns, and keeps what no worker can claim apart', () => {
    const load = loadOf(FLEET, 'default');
    expect(load.held).toEqual({ kind: 'READ', count: 10, capped: false });
    expect(load.cap).toEqual({ kind: 'CAPPED', limit: 12, in_use: 11 });
    expect(load.waits.limit).toEqual({ kind: 'READ', count: 6, capped: false });
    expect(load.waits.later).toEqual({ kind: 'READ', count: 8, capped: false });
    expect(load.oldestMs).toEqual({ kind: 'READ', ms: 9_000 });
  });

  it('lets as much due work wait for a seat as the caps have room for, and the rest for the cap', () => {
    const { waits } = loadOf(FLEET, 'default');
    expect([waits.seat, waits.cap]).toEqual([
      { kind: 'READ', count: 1, capped: false },
      { kind: 'READ', count: 199_999, capped: true },
    ]);
  });

  it('takes the smaller room of the queue and of the cluster, and none below zero', () => {
    const own = [{ queue: 'default', cap: { limit: 12, in_use: 2 } }];
    const seatsWith = (queues: typeof own, cluster: CapUse | null) => loadOf({ ...FLEET, caps: { kind: 'READ', value: { queues, cluster } } }, 'default').waits.seat;
    expect(seatsWith(own, { limit: 40, in_use: 36 })).toMatchObject({ count: 4 });
    expect(seatsWith(own, null)).toMatchObject({ count: 10 });
    expect(seatsWith([], { limit: 4, in_use: 6 })).toMatchObject({ count: 0 });
    expect(seatsWith([], null)).toEqual({ kind: 'READ', count: 200_000, capped: true });
  });

  it('counts the due work of a paused queue as not claimable yet', () => {
    const paused = { ...FLEET, paused_queues: [{ ...FLEET.paused_queues[0]!, queue_name: 'default' }] };
    expect(loadOf(paused, 'default').waits).toMatchObject({ seat: { count: 0 }, cap: { count: 0 }, later: { count: 200_008, capped: true } });
  });

  it('gives no number for a part that failed, which is not zero', () => {
    const failed = { kind: 'FAILED' } as const;
    const load = loadOf({ ...FLEET, waiting_tasks: failed, held_tasks: failed, wake_ups: failed, coverage: failed }, 'default');
    expect([load.held, ...Object.values(load.waits), load.oldestMs]).toEqual([failed, failed, failed, failed, failed, failed]);
    expect(load.gaps).toEqual([]);
    const noCaps = loadOf({ ...FLEET, caps: failed }, 'default');
    expect([noCaps.cap, noCaps.waits.seat, noCaps.waits.cap]).toEqual([failed, failed, failed]);
  });

  it('counts a retry in its backoff as not claimable yet, so it needs no oldest wait', () => {
    const empty = { kind: 'READ' as const, value: [] };
    const retries = { ...FLEET, waiting_tasks: empty, held_tasks: empty, oldest_tasks: empty, wake_ups: { kind: 'READ' as const, value: { waiting: [], oldest: [], held: [], waits_for_limit_place: [] } } };
    expect(loadOf(retries, 'default')).toMatchObject({
      waits: { seat: { count: 0 }, cap: { count: 0 }, limit: { count: 0 }, later: { count: 2 } },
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
