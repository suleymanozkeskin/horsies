import { describe, expect, it } from 'vitest';

import { beatAgeMs, groupMarks, healthMarks, isLate, memoryText, stuckOf, wholeSeconds } from '@/lib/worker-health';
import type { ReadClock } from '@/lib/read-clock';
import { workerFacts } from '@/test/server-views';
import type { AppDatabaseWithoutListen, ChildFacts, Worker, WorkerLiveness, WorkerSnapshot } from '@/types/api';

const NOW_MS = Date.parse('2026-12-23T10:01:00Z');
/** An answer that the page has just got. */
const NOW: ReadClock = { readMs: NOW_MS, nowMs: NOW_MS };
const base: Worker = workerFacts.workers.find(each => each.snapshot !== null)!;
const serving: ChildFacts = { pid: 11, execution: 'SHARED_ASYNC', state: 'SERVING', occupants: 3, stuck: 0, drain: { kind: 'no_drain_clock' } };
const stuck: ChildFacts = { ...serving, pid: 12, state: 'DRAINING', stuck: 1, drain: { kind: 'running', started_at: '2026-12-23T10:00:00Z', deadline: '2026-12-23T10:01:25Z' } };
const closing: ChildFacts = { ...serving, pid: 13, execution: 'ISOLATED', state: 'CLOSING' };

const BILLING: AppDatabaseWithoutListen = { name: 'billing', since: '2026-12-23T09:58:55Z' };
const CRM: AppDatabaseWithoutListen = { name: 'crm', since: '2026-12-23T10:00:50Z' };

const worker = (children: ChildFacts[], changes: { beatAt?: string; liveness?: WorkerLiveness; snapshot?: Partial<WorkerSnapshot>; down?: number } = {}): Worker => ({
  ...base,
  last_beat_at: changes.beatAt ?? '2026-12-23T10:00:55Z',
  liveness: changes.liveness ?? { kind: 'live' },
  snapshot: { ...base.snapshot!, children, app_databases_without_listen: [], ...changes.snapshot, seats: { ...base.snapshot!.seats, down: changes.down ?? 0 } },
});

describe('the marks of a worker', () => {
  it('are none for a worker that serves', () => {
    expect(healthMarks(worker([serving]), NOW)).toEqual([]);
    expect(healthMarks({ ...worker([]), snapshot: null }, NOW)).toEqual([]);
  });

  it('name its drain, its stuck and its closing child, and its seats down', () => {
    const liveness: WorkerLiveness = { kind: 'draining', requested_at: '2026-12-23T10:00:20Z' };
    const marks = healthMarks(worker([serving, stuck, closing], { liveness, down: 20 }), NOW);
    expect(marks.map(({ tone, words }) => [tone, words])).toEqual([
      ['warning', 'draining for 40s, at most 4m 20s more'],
      ['error', 'async 12: 1 stuck, killed in 25s'],
      ['warning', 'isolated 13: closing'],
      ['warning', '20 seats down'],
    ]);
    expect(new Set(marks.map(({ key }) => key)).size).toBe(marks.length);
  });

  it('name the app databases whose relay polls, and say what happens to the held calls', () => {
    const one = healthMarks(worker([], { snapshot: { app_databases_without_listen: [BILLING] } }), NOW);
    expect(one.map(({ tone, words, short }) => [tone, words, short])).toEqual([['warning', 'relay polls: billing for 2m 5s', 'relay polls']]);
    const two = healthMarks(worker([], { snapshot: { app_databases_without_listen: [BILLING, CRM] } }), NOW);
    expect(two.map(({ words, short }) => [words, short])).toEqual([['relay polls: billing for 2m 5s, crm for 10s', 'relay polls 2']]);
    expect(two[0]!.hint).toContain('While an app database does not answer, its held calls wait.');
  });

  it('name no relay of a worker that has ended', () => {
    const polls = { snapshot: { app_databases_without_listen: [BILLING] } };
    const ended: WorkerLiveness[] = [{ kind: 'stopped', stopped_at: '2026-12-23T10:00:58Z' }, { kind: 'dead', dead_at: '2026-12-23T10:00:58Z' }];
    for (const liveness of ended) {
      expect(healthMarks(worker([], { ...polls, liveness }), NOW)).toEqual([]);
    }
    const draining: WorkerLiveness = { kind: 'draining', requested_at: '2026-12-23T10:00:58Z' };
    expect(healthMarks(worker([], { ...polls, liveness: draining }), NOW).map(({ kind }) => kind)).toEqual(['draining', 'relay_polls']);
  });

  it('say when a worker with a late beat is declared dead', () => {
    const late = worker([], { beatAt: '2026-12-23T09:59:48Z' });
    expect(healthMarks(late, NOW).map(({ tone, words, short }) => [tone, words, short])).toEqual([['error', 'declared dead in 1m 53s', 'dead in 1m 53s']]);
    expect([worker([], { beatAt: '2026-12-23T10:00:00Z' }), { ...late, liveness: { kind: 'dead' as const, dead_at: '2026-12-23T10:00:59Z' } }].map(each => isLate(each, NOW))).toEqual([false, false]);
  });

  it('judge a beat at the time of the read: the wait for the next read makes no beat late', () => {
    const [profile, readMs] = [{ ...base.start.profile!, beat_interval_ms: 5_000 }, NOW_MS];
    const start = { ...base.start, death_span_ms: 30_000, profile };
    const beats = (ageMs: number): Worker => ({ ...worker([]), start, last_beat_at: new Date(readMs - ageMs).toISOString() });
    const later: ReadClock = { readMs, nowMs: readMs + 15_000 };
    expect(healthMarks(beats(5_000), later)).toEqual([]);
    expect(healthMarks(beats(11_000), later).map(({ words }) => words)).toEqual(['declared dead in 4s']);
    expect(beatAgeMs(beats(5_000), later)).toBe(5_000);
  });

  it('are counted once for each worker of a group', () => {
    const group = [worker([stuck, { ...stuck, pid: 14 }]), worker([serving]), worker([], { liveness: { kind: 'draining', requested_at: '2026-12-23T10:00:20Z' } })];
    expect(groupMarks(group, NOW).map(({ words }) => words)).toEqual(['1 draining', '1 with a child in trouble']);
    const polling = worker([], { snapshot: { app_databases_without_listen: [BILLING, CRM] } });
    expect(groupMarks([polling, polling, worker([])], NOW).map(({ words }) => words)).toEqual(['2 with a relay that polls']);
  });
});

describe('the numbers of a card', () => {
  it('has the memory of the worker with its children, and none when a part was not measured', () => {
    expect(memoryText(worker([], { snapshot: { memory_bytes: 168_140_800, children_memory_bytes: 786_952_192 } }))).toBe('911 MiB');
    expect(memoryText(worker([], { snapshot: { memory_bytes: 168_140_800, children_memory_bytes: null } }))).toBeNull();
  });

  it('has the stuck occupants of each mode', () => {
    expect([stuckOf(worker([stuck, serving]), 'SHARED_ASYNC'), stuckOf(worker([stuck]), 'ISOLATED')]).toEqual([1, 0]);
  });

  it('has a time in whole seconds, never below zero', () => {
    expect([72_400, 400, -3_000].map(wholeSeconds)).toEqual(['1m 12s', '0s', '0s']);
  });
});
