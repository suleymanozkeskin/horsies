import { describe, expect, it } from 'vitest';

import { patternTextWords, patternWords, type SchedulePattern } from '@/lib/schedule-words';

const cron = (facts: Partial<Extract<SchedulePattern, { kind: 'cron' }>>): string =>
  patternWords({
    kind: 'cron',
    minute: [{ kind: 'every' }],
    hour: [{ kind: 'every' }],
    month: [{ kind: 'every' }],
    day: { kind: 'every_day' },
    ...facts,
  });

describe('the pattern of a schedule in words', () => {
  it('names the length of an interval in each unit that it has', () => {
    expect(['PT15S', 'PT1M30S', 'P1DT2H', 'P365D'].map(every => patternWords({ kind: 'interval', every }))).toEqual([
      'every 15s',
      'every 1m 30s',
      'every 1d 2h',
      'every 365d',
    ]);
  });

  it('names the time, with seconds only when it has some', () => {
    expect(patternWords({ kind: 'hourly', minute: 5 })).toBe('hourly at :05');
    expect(patternWords({ kind: 'hourly', minute: 5, second: 30 })).toBe('hourly at :05:30');
    expect(patternWords({ kind: 'daily', time: '03:30:00' })).toBe('daily at 03:30');
    expect(patternWords({ kind: 'daily', time: '03:30:15' })).toBe('daily at 03:30:15');
    expect(patternWords({ kind: 'weekly', weekdays: ['monday', 'friday'], time: '08:00:00' })).toBe('Mon, Fri at 08:00');
    expect(patternWords({ kind: 'monthly', day_of_month: 31, time: '00:00:00' })).toBe('day 31 of the month at 00:00');
  });

  it('writes a cron pattern as its five fields', () => {
    expect(cron({ minute: [{ kind: 'step', step: 15 }] })).toBe('cron */15 * * * *');
    expect(
      cron({
        minute: [{ kind: 'values', values: [0, 30] }],
        hour: [{ kind: 'range', start: 8, end: 18, step: 2 }],
        month: [{ kind: 'enum_values', values: ['january', 'june'] }],
        day: { kind: 'by_weekday', day_of_week: [{ kind: 'enum_range', start: 'monday', end: 'friday', step: 1 }] },
      })
    ).toBe('cron 0,30 8-18/2 * Jan,Jun Mon-Fri');
    expect(cron({ month: [{ kind: 'enum_step', step: 3 }], day: { kind: 'by_month_day', day_of_month: [{ kind: 'values', values: [1] }] } })).toBe(
      'cron * * 1 */3 *'
    );
  });

  it('says whether one of two days is enough, which the five fields do not', () => {
    const days = { day_of_month: [{ kind: 'values' as const, values: [13] }], day_of_week: [{ kind: 'enum_values' as const, values: ['friday'] }] };
    expect(cron({ day: { kind: 'either_day', ...days } })).toBe('cron * * 13 * Fri (either day)');
    expect(cron({ day: { kind: 'both_days', ...days } })).toBe('cron * * 13 * Fri (both days)');
  });

  it('reads the text of the server, and shows another text as it is', () => {
    expect(patternTextWords('{"kind":"interval","every":"PT40S"}')).toBe('every 40s');
    expect(patternTextWords('daily 03:00')).toBe('daily 03:00');
  });
});
