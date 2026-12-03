import { describe, expect, it } from 'vitest';

import { WORKFLOW_RUN_STATES, type WorkflowRunState } from '@/types/workflows';
import {
  taskCancelAvailability,
  workflowActionAvailability,
} from '@/actions/eligibility';

import type { TaskOrigin } from '@/types/tasks';

const task = (status: string, overrides: Partial<{ origin: TaskOrigin }> = {}) => ({
  origin: overrides.origin ?? 'PLAIN',
  status,
});

const TASK_STATUSES = [
  'PENDING',
  'CLAIMED',
  'RUNNING',
  'COMPLETED',
  'FAILED',
  'CANCELLED',
  'EXPIRED',
] as const;

const RUN_STATUSES = WORKFLOW_RUN_STATES;

describe('task cancel', () => {
  const CANCELLABLE = new Set(['PENDING', 'CLAIMED', 'RUNNING']);

  it.each(TASK_STATUSES)('is shown only for non-terminal status %s', status => {
    const availability = taskCancelAvailability(task(status));
    expect(availability.shown).toBe(CANCELLABLE.has(status));
  });

  it.each(['PENDING', 'CLAIMED', 'RUNNING'])(
    'is always enabled when shown (%s)',
    status => {
      const availability = taskCancelAvailability(task(status));
      expect(availability).toEqual({ shown: true, enabled: true });
    }
  );

  describe.each(['GRAPH_NODE', 'RUN_ACTION', 'RUN_REACTION'] as const)(
    'a row of origin %s',
    origin => {
      it.each(TASK_STATUSES)('has no cancel in status %s', status => {
        expect(
          taskCancelAvailability(task(status, { origin }))
        ).toEqual({ shown: false });
      });
    }
  );

  it('hides for an unknown status rather than guessing', () => {
    expect(taskCancelAvailability(task('QUARANTINED'))).toEqual({ shown: false });
  });
});

describe('workflow actions', () => {
  // One row per run state: a new state is a compile error here until it is named.
  const OFFERED: Record<WorkflowRunState, { pause: boolean; resume: boolean; cancel: boolean }> = {
    ACTIVE: { pause: true, resume: false, cancel: true },
    PAUSED: { pause: false, resume: true, cancel: true },
    BLOCKED: { pause: false, resume: false, cancel: false },
    RUNNING_IF_NOT_COMPLETE_ACTIONS: { pause: false, resume: false, cancel: false },
    COMPLETED: { pause: false, resume: false, cancel: false },
    FAILED: { pause: false, resume: false, cancel: false },
    CANCELLED: { pause: false, resume: false, cancel: false },
    EXPIRED: { pause: false, resume: false, cancel: false },
  };

  it.each(WORKFLOW_RUN_STATES)('offers the actions of the table in %s', state => {
    const row = OFFERED[state];
    expect(workflowActionAvailability('workflow-pause', state).shown).toBe(row.pause);
    expect(workflowActionAvailability('workflow-resume', state).shown).toBe(row.resume);
    expect(workflowActionAvailability('workflow-cancel', state).shown).toBe(row.cancel);
  });

  it('enables every workflow action it shows', () => {
    expect(workflowActionAvailability('workflow-pause', 'ACTIVE')).toEqual({
      shown: true,
      enabled: true,
    });
    expect(workflowActionAvailability('workflow-resume', 'PAUSED')).toEqual({
      shown: true,
      enabled: true,
    });
    expect(workflowActionAvailability('workflow-cancel', 'PAUSED')).toEqual({
      shown: true,
      enabled: true,
    });
  });

  it.each(RUN_STATUSES)(
    'never offers a task action on a run (%s)',
    status => {
      expect(workflowActionAvailability('task-cancel', status)).toEqual({
        shown: false,
      });
    }
  );
});

describe('retired task retry', () => {
  it('is not an action kind', () => {
    const call = () =>
      // @ts-expect-error task-retry was removed from ActionKind
      workflowActionAvailability('task-retry', 'ACTIVE');
    expect(call).toBeTypeOf('function');
  });
});
