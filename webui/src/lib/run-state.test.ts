import { describe, expect, it } from 'vitest';

import { runPollRate, type RunPollRate } from '@/lib/run-state';
import { WORKFLOW_RUN_STATES, type WorkflowRunState } from '@/types/workflows';

// One row per run state: a new state is a compile error here until it is named.
const RATE: Record<WorkflowRunState, RunPollRate> = {
  ACTIVE: 'FAST',
  PAUSED: 'SLOW',
  BLOCKED: 'SLOW',
  RUNNING_IF_NOT_COMPLETE_ACTIONS: 'FAST',
  COMPLETED: 'NONE',
  FAILED: 'NONE',
  CANCELLED: 'NONE',
  EXPIRED: 'NONE',
};

describe('run poll rate', () => {
  it.each(WORKFLOW_RUN_STATES)('is the rate of the table in %s', state => {
    expect(runPollRate(state)).toBe(RATE[state]);
  });
});
