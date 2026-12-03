import { describe, expect, it } from 'vitest';

import { isOwnedByRun, ownedByRunTitle } from '@/actions/eligibility';
import { statusColorVar } from '@/lib/status-utils';
import { TASK_ORIGINS } from '@/types/tasks';
import { WORKFLOW_RUN_STATES } from '@/types/workflows';

import { parseRunStatusFilter, RUN_STATUS_FILTERS } from './status';

describe('run states', () => {
  it('offers exactly the core run states as filter entries, once', () => {
    expect([...RUN_STATUS_FILTERS]).toEqual([
      'ACTIVE',
      'PAUSED',
      'COMPLETED',
      'FAILED',
      'CANCELLED',
      'EXPIRED',
    ]);
  });

  it.each([
    ['any status', null, { kind: 'any' }],
    ['a core state', 'PAUSED', { kind: 'state', state: 'PAUSED' }],
    ['a state the core does not accept yet', 'BLOCKED', { kind: 'unknown', value: 'BLOCKED' }],
    ['an unknown text', 'bogus', { kind: 'unknown', value: 'bogus' }],
  ])('parses the filter value: %s', (_label, value, expected) => {
    expect(parseRunStatusFilter(value)).toEqual(expected);
  });

  it('gives each run state a mark color of its own, apart from the default', () => {
    const colors = WORKFLOW_RUN_STATES.map(state => statusColorVar(state));
    expect(new Set(colors).size).toBeGreaterThanOrEqual(6);
    expect(statusColorVar('BLOCKED')).not.toBe(statusColorVar('FAILED'));
    expect(statusColorVar('ACTIVE')).not.toBe(statusColorVar('RUNNING_IF_NOT_COMPLETE_ACTIONS'));
  });
});

describe('task origin', () => {
  it.each(TASK_ORIGINS)('is owned by a run unless PLAIN (%s)', origin => {
    expect(isOwnedByRun(origin)).toBe(origin !== 'PLAIN');
    expect(ownedByRunTitle(origin) !== null).toBe(origin !== 'PLAIN');
  });
});
