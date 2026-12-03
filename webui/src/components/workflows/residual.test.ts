import { describe, expect, it } from 'vitest';

import { residualState, type ResidualState } from '@/components/workflows/residual';
import { WORKFLOW_RUN_STATES, type WorkflowRunState } from '@/types/workflows';

describe('residual node states', () => {
  it('marks a still-executing node under a cancelled run as draining', () => {
    expect(residualState('CANCELLED', 'RUNNING', null)).toBe('draining');
  });

  it('marks a still-executing node under a paused run as finishing', () => {
    expect(residualState('PAUSED', 'RUNNING', 'RUNNING')).toBe('finishing');
    expect(residualState('PAUSED', 'RUNNING', 'CLAIMED')).toBe('finishing');
  });

  it('does not claim "finishing" without the backing task status', () => {
    // The run payload carries no leaf status; the node detail supplies it.
    expect(residualState('PAUSED', 'RUNNING', null)).toBeNull();
  });

  it('does not mark a paused node whose task already left the worker', () => {
    expect(residualState('PAUSED', 'RUNNING', 'PENDING')).toBeNull();
  });

  it.each(['PENDING', 'READY', 'ENQUEUED', 'SKIPPED', 'COMPLETED', 'FAILED'])(
    'never marks a %s node',
    nodeStatus => {
      expect(residualState('CANCELLED', nodeStatus, 'RUNNING')).toBeNull();
      expect(residualState('PAUSED', nodeStatus, 'RUNNING')).toBeNull();
    }
  );

  it('never marks nodes of a run that is not known', () => {
    expect(residualState(null, 'RUNNING', 'RUNNING')).toBeNull();
  });

  // One row per run state: a new state is a compile error here until it is named.
  const RESIDUAL_OF_RUNNING_NODE: Record<WorkflowRunState, ResidualState> = {
    ACTIVE: null,
    PAUSED: 'finishing',
    BLOCKED: null,
    RUNNING_IF_NOT_COMPLETE_ACTIONS: null,
    COMPLETED: null,
    FAILED: null,
    CANCELLED: 'draining',
    EXPIRED: 'draining',
  };

  it.each(WORKFLOW_RUN_STATES)(
    'gives a running node with a live task the residual of the table in %s',
    state => {
      expect(residualState(state, 'RUNNING', 'RUNNING')).toBe(RESIDUAL_OF_RUNNING_NODE[state]);
    }
  );
});
