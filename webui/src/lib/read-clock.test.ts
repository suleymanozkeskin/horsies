import { describe, expect, it } from 'vitest';

import { readClock } from '@/lib/read-clock';

const READ = '2026-12-23T10:00:00Z';
const READ_MS = Date.parse(READ);

describe('the clock of an answer', () => {
  it('goes on from the time of the database, whatever the clock of the browser says', () => {
    const wrongClock = READ_MS + 3_600_000;
    expect(readClock(READ, wrongClock, wrongClock + 7_000)).toEqual({ readMs: READ_MS, nowMs: READ_MS + 7_000 });
  });

  it('never stands before the read', () => {
    expect(readClock(READ, 5_000, 4_000)).toEqual({ readMs: READ_MS, nowMs: READ_MS });
  });
});
