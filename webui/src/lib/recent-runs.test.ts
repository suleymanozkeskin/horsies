import { describe, expect, it } from 'vitest';

import { NEWEST_FIRST, NO_FILTERS, recentQuery, rowTimes, shownCounts, sortAfter, LIVE_STATUSES } from '@/lib/recent-runs';
import { taskEntry } from '@/test/fixtures';

const at = (second: number): string => new Date(Date.UTC(2026, 11, 12, 10, 0, second)).toISOString();

describe('the times of a row', () => {
  const ended = { ...taskEntry, due_at: at(0), claimed_at: at(3), began_at: at(4), ended_at: at(9) };

  it('are the wait to the claim and the run of the latest attempt', () => {
    expect(rowTimes(ended, 0)).toEqual({ waitedMs: 3_000, ranMs: 5_000 });
  });

  it('go on to now for a live run, and a run with no begin has no run time', () => {
    const waiting = { ...ended, claimed_at: null, began_at: null, ended_at: null };

    expect(rowTimes(waiting, Date.parse(at(20)))).toEqual({ waitedMs: 20_000, ranMs: null });
    expect(rowTimes({ ...ended, ended_at: null }, Date.parse(at(20))).ranMs).toBe(16_000);
  });

  it('are never negative for a run that is due later', () => {
    const later = { ...ended, due_at: at(50), claimed_at: null, began_at: null, ended_at: null };

    expect(rowTimes(later, Date.parse(at(20))).waitedMs).toBe(0);
  });
});

describe('the state cards', () => {
  it('show the ordinary states at zero, and a rare state only when a run is in it', () => {
    const shown = shownCounts([{ status: 'CANCELLING', count: 2 }], LIVE_STATUSES);

    expect(shown.map(({ status }) => status)).toEqual(['WAITING', 'WAITS_FOR_PLACE', 'CLAIMED', 'RUNNING', 'CANCELLING']);
  });
});

describe('the request', () => {
  it('leaves a filter that is off out, and turns the order at the second click', () => {
    const query = recentQuery({ ...NO_FILTERS, status: 'FAILED' }, NEWEST_FIRST, 50);

    expect(query).toMatchObject({ status: 'FAILED', task: null, retried: null, sort: 'SENT_AT', dir: 'DESC', size: 50 });
    const byWait = sortAfter(NEWEST_FIRST, 'WAIT');
    expect(byWait).toEqual({ key: 'WAIT', dir: 'DESC' });
    expect(sortAfter(byWait, 'WAIT').dir).toBe('ASC');
  });
});
