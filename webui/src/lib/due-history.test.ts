import { describe, expect, it } from 'vitest';

import { dueStretches, dueTop, layerOf, nearestDue, totalPoints } from '@/lib/due-history';
import { fleetNow } from '@/test/server-views';
import type { DueHistory } from '@/types/api';

const point = (age_ms: number, seat: number, cap: number) => ({ age_ms, due: { waits_for_seat: seat, waits_for_cap: cap, past_limit: false } });
const HISTORY: DueHistory = { window_ms: 1_000, interval_ms: 100, points: [point(1_000, 2, 0), point(500, 5, 15), { age_ms: 250, due: null }, point(0, 0, 20)] };

describe('the line of the due work', () => {
  it('ends where a count failed, and begins again after it', () => {
    const stretches = dueStretches(HISTORY);
    expect(stretches.map(stretch => stretch.map(({ x, seat, cap }) => [x, seat, cap]))).toEqual([
      [
        [0, 2, 0],
        [50, 5, 15],
      ],
      [[100, 0, 20]],
    ]);
    expect(dueStretches(fleetNow.due_history).map(stretch => stretch.length)).toEqual([2, 2]);
  });

  it('is empty in a new web process', () => {
    const none = dueStretches({ ...HISTORY, points: [] });
    expect([none, dueTop(none), nearestDue(none, 50)]).toEqual([[], 1, null]);
  });

  it('has the work behind a cap at the bottom, and the work for a seat on it', () => {
    const [first] = dueStretches(HISTORY);
    expect(dueTop(dueStretches(HISTORY))).toBe(20);
    expect(totalPoints(first!, 20)).toBe('0,90 50,0');
    expect(layerOf(first!, 'cap', 20)).toBe('polygon(0% 100%, 50% 25%, 50% 100%, 0% 100%)');
    expect(layerOf(first!, 'seat', 20)).toBe('polygon(0% 90%, 50% 0%, 50% 25%, 0% 100%)');
  });

  it('gives the count nearest to a place', () => {
    expect(nearestDue(dueStretches(HISTORY), 60)?.ageMs).toBe(500);
  });
});
