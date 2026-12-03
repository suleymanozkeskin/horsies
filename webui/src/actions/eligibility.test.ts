import { describe, expect, it } from 'vitest';

import { WORKFLOW_RUN_STATES } from '@/types/workflows';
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

  it.each(['GRAPH_NODE', 'RUN_ACTION', 'RUN_REACTION'] as const)(
    'is hidden for a row owned by a run (%s)',
    origin => {
      expect(
        taskCancelAvailability(task('PENDING', { origin }))
      ).toEqual({ shown: false });
    }
  );

  it('hides for an unknown status rather than guessing', () => {
    expect(taskCancelAvailability(task('QUARANTINED'))).toEqual({ shown: false });
  });
});

describe('workflow actions', () => {
  it.each(RUN_STATUSES)('pause is shown only while ACTIVE (%s)', status => {
    const availability = workflowActionAvailability('workflow-pause', status);
    expect(availability.shown).toBe(status === 'ACTIVE');
  });

  it.each(RUN_STATUSES)('resume is shown only while PAUSED (%s)', status => {
    const availability = workflowActionAvailability('workflow-resume', status);
    expect(availability.shown).toBe(status === 'PAUSED');
  });

  it.each(RUN_STATUSES)(
    'cancel is shown for ACTIVE/PAUSED only (%s)',
    status => {
      const availability = workflowActionAvailability('workflow-cancel', status);
      expect(availability.shown).toBe(
        status === 'ACTIVE' || status === 'PAUSED'
      );
    }
  );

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
      workflowActionAvailability('task-retry', 'RUNNING');
    expect(call).toBeTypeOf('function');
  });
});
