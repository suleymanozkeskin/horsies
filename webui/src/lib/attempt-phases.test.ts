import { describe, expect, it } from 'vitest';

import { attemptErrors, attemptPhases, phaseMs } from '@/lib/attempt-phases';
import type { Attempt } from '@/types/api';

const BASE_MS = Date.parse('2026-12-12T10:00:00Z');
const at = (seconds: number): string => new Date(BASE_MS + seconds * 1_000).toISOString();

function attempt(facts: Partial<Attempt>): Attempt {
  return {
    attempt: 1,
    status: { kind: 'final', outcome: 'COMPLETED' },
    claims: 1,
    worker_id: 7,
    claimed_at: null,
    began_at: null,
    ended_at: null,
    retry_due_at: null,
    ended_by: null,
    exit_kind: null,
    exit_value: null,
    error_code: null,
    error_message: null,
    output_cut_after: null,
    ...facts,
  };
}

/** The phases as short texts: the attempt entry, the kind, from and to in
 * seconds, and `…` for one that goes on. */
const texts = (attempts: Attempt[], nowSeconds: number, dueSeconds = 0): string[] =>
  attemptPhases(attempts, BASE_MS + dueSeconds * 1_000, BASE_MS + nowSeconds * 1_000).map(
    each =>
      `${each.entry} ${each.kind} ${(each.fromMs - BASE_MS) / 1_000}-${(each.toMs - BASE_MS) / 1_000}${each.isOpen ? '…' : ''}`
  );

const FAILED_ONCE = attempt({
  status: { kind: 'superseded' },
  claimed_at: at(2),
  began_at: at(3),
  ended_at: at(10),
  retry_due_at: at(15),
});

describe('the phases of the attempts', () => {
  it('follow each other from the due time to the last end', () => {
    const second = attempt({ attempt: 2, claimed_at: at(16), began_at: at(16.5), ended_at: at(20) });
    expect(texts([FAILED_ONCE, second], 100)).toEqual([
      '0 queue wait 0-2',
      '0 seat wait 2-3',
      '0 running 3-10',
      '0 retry wait 10-15',
      '1 queue wait 15-16',
      '1 seat wait 16-16.5',
      '1 running 16.5-20',
    ]);
  });

  it('have no wait for a step that runs inside a turn, which was claimed before the step was due', () => {
    expect(texts([attempt({ claimed_at: at(1), began_at: at(5), ended_at: at(6) })], 99, 5)).toEqual(['0 running 5-6']);
  });

  it('of a live attempt go on until now', () => {
    const live = (facts: Partial<Attempt>): Attempt =>
      attempt({ attempt: 2, status: { kind: 'live', state: 'BEGUN' }, ...facts });
    expect(texts([live({ claimed_at: at(1), began_at: at(2) })], 9)).toEqual([
      '0 queue wait 0-1',
      '0 seat wait 1-2',
      '0 running 2-9…',
    ]);
    expect(texts([live({ claimed_at: at(1) })], 9).at(-1)).toBe('0 seat wait 1-9…');
    expect(texts([live({})], 9)).toEqual(['0 queue wait 0-9…']);
    // The retry is due later than now: its wait is drawn until now, and the
    // next attempt waits for no worker yet.
    expect(texts([FAILED_ONCE, live({})], 12).slice(3)).toEqual(['0 retry wait 10-12']);
    // The task run itself is due later than now.
    expect(texts([live({})], 9, 30)).toEqual([]);
  });

  it('leave a time out that the record does not have', () => {
    const lost = attempt({ status: { kind: 'final', outcome: 'FAILED' }, claimed_at: at(1), ended_at: at(5) });
    expect(texts([lost], 100)).toEqual(['0 queue wait 0-1', '0 seat wait 1-5']);
    const never = attempt({ status: { kind: 'final', outcome: 'DEADLINE_PASSED' } });
    expect(texts([never], 100)).toEqual([]);
  });

  it('go on with the same attempt after a drain gave it back', () => {
    const released = attempt({ status: { kind: 'released_at_drain' }, claimed_at: at(1), began_at: at(2), ended_at: at(4) });
    const again = attempt({ claimed_at: at(6), began_at: at(7), ended_at: at(8) });
    expect(texts([released, again], 100).slice(3)).toEqual(['1 queue wait 4-6', '1 seat wait 6-7', '1 running 7-8']);
  });

  it('have the time between their ends', () => {
    const [first] = attemptPhases([FAILED_ONCE], BASE_MS, BASE_MS + 100_000);
    expect(phaseMs(first!)).toBe(2_000);
  });
});

describe('the errors of the attempts', () => {
  it('show each error once, with its attempts', () => {
    const failed = (number: number, code: string, message: string | null): Attempt =>
      attempt({ attempt: number, error_code: code, error_message: message });
    expect(
      attemptErrors([
        failed(1, 'TIMEOUT', 'no answer'),
        failed(2, 'TIMEOUT', 'no answer'),
        failed(3, 'TIMEOUT', 'another text'),
        failed(4, 'NO_STOCK', null),
        attempt({ attempt: 5 }),
      ])
    ).toEqual([
      { code: 'TIMEOUT', message: 'no answer', attempts: [1, 2] },
      { code: 'TIMEOUT', message: 'another text', attempts: [3] },
      { code: 'NO_STOCK', message: null, attempts: [4] },
    ]);
  });
});
