import { describe, expect, it } from 'vitest';

import { isOwnedByRun } from '@/actions/eligibility';
import { statusColorVar } from '@/lib/status-utils';
import { TASK_ORIGINS } from '@/types/tasks';
import { WORKFLOW_RUN_STATES } from '@/types/workflows';

import { RUN_STATUS_FILTERS } from './status';

describe('run states', () => {
  it('offers every run state as a filter and key entry, once', () => {
    expect([...RUN_STATUS_FILTERS].sort()).toEqual([...WORKFLOW_RUN_STATES].sort());
  });

  it.each(['ACTIVE', 'RUNNING_IF_NOT_COMPLETE_ACTIONS', 'BLOCKED'] as const)(
    'gives %s its own mark color',
    state => {
      expect(statusColorVar(state)).not.toBe(statusColorVar('UNKNOWN_STATE'));
    }
  );
});

describe('task origin', () => {
  it.each(TASK_ORIGINS)('is owned by a run unless PLAIN (%s)', origin => {
    expect(isOwnedByRun(origin)).toBe(origin !== 'PLAIN');
  });
});
