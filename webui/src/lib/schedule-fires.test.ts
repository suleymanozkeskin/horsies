import { describe, expect, it } from 'vitest';

import { nowAxis, nowPct, nowTicks } from '@/lib/now-axis';
import { comingFires, fireResult } from '@/lib/schedule-fires';
import { scheduleFires } from '@/test/server-views';
import type { FiredRun, ScheduleFire } from '@/types/api';

const NOW_MS = Date.parse('2026-12-23T10:00:00Z');
const DAY_MS = 86_400_000;
const inMs = (ms: number): string => new Date(NOW_MS + ms).toISOString();

describe('the axis of the distance from now', () => {
  const axis = nowAxis(0);

  it('has now in the middle and the same scale on both sides', () => {
    expect(nowPct(axis, 0)).toBe(50);
    expect(nowPct(axis, 60_000) - 50).toBeCloseTo(50 - nowPct(axis, -60_000));
    expect(nowPct(axis, DAY_MS)).toBeCloseTo(98.5);
    expect(nowPct(axis, 400 * DAY_MS)).toBeCloseTo(98.5);
  });

  it('is a day long, and longer when the next fire is farther', () => {
    expect(axis.endMs).toBe(DAY_MS);
    expect(nowAxis(3 * DAY_MS).endMs).toBe(10 * DAY_MS);
    expect(nowTicks(nowAxis(3 * DAY_MS)).at(-1)?.text).toBe('+10d');
    expect(nowTicks(axis)).toHaveLength(12);
  });
});

describe('what a fire became', () => {
  const fired = (run: FiredRun): ScheduleFire => ({ ...scheduleFires.entries[0]!, kind: 'FIRED', run }) as ScheduleFire;

  it('is the state of its run, or refused', () => {
    expect(scheduleFires.entries.map(fireResult)).toEqual(['open', 'failed', 'refused']);
    expect(fireResult(fired({ kind: 'OPEN', state: 'QUARANTINED' }))).toBe('quarantined');
    const ends = (['COMPLETED', 'FAILED', 'CANCELLED', 'DEADLINE_PASSED'] as const).map(end_kind => fireResult(fired({ kind: 'ENDED', end_kind, ended_at: inMs(0) })));
    expect(ends).toEqual(['completed', 'failed', 'cancelled', 'deadline passed']);
  });
});

describe('the coming fires', () => {
  const axis = nowAxis(0);

  it('have a mark while there is room, and a line for the rest', () => {
    const every15s = Array.from({ length: 50 }, (_, place) => inMs((place + 1) * 15_000));
    const { drawn, restFromPct } = comingFires(every15s, axis, NOW_MS);
    expect(drawn.length).toBeGreaterThan(1);
    expect(drawn.length).toBeLessThan(10);
    expect(restFromPct).toBe(drawn.at(-1)?.pct);
  });

  it('have a line for a fire beyond the axis, and none when each one has a mark', () => {
    expect(comingFires([inMs(3_600_000), inMs(DAY_MS + 3_600_000)], axis, NOW_MS)).toMatchObject({ drawn: [{ at: inMs(3_600_000) }] });
    expect(comingFires([inMs(1_000), inMs(3_600_000)], axis, NOW_MS).restFromPct).toBeNull();
    expect(comingFires([], axis, NOW_MS)).toEqual({ drawn: [], restFromPct: null });
  });

  it('puts a fire that is due now at the right of now', () => {
    expect(comingFires([inMs(-50)], axis, NOW_MS).drawn[0]?.pct).toBe(50);
  });
});
