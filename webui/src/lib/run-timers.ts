// Which workflow runs change with no event of the feed, so that the page needs a timer for them.

import type { Step, WorkflowDetail, WorkflowRunState } from '@/types/api';

/** Whether a run in `state` can start new work: a turn of its code or a step. A quarantined or paused run waits for
 * an operator, and an ended run has none. Each change into and out of these states has an event. Pure. */
export function startsNewWork(state: WorkflowRunState): boolean {
  switch (state) {
    case 'ACTIVE':
    case 'ENDING':
      return true;
    case 'PAUSED':
    case 'QUARANTINED':
    case 'QUARANTINED_WHILE_PAUSED':
    case 'QUARANTINED_WHILE_ENDING':
    case 'COMPLETED':
    case 'FAILED':
    case 'CANCELLED':
    case 'EXPIRED':
      return false;
  }
}

/** A step whose task run was sent and has not ended: a claim and a begin of its attempt have no event. */
const hasOpenTaskRun = (step: Step): boolean => step.task_run_id !== null && step.ended_at === null;

/** Whether the detail of a run can change with no event. The steps that ran before a pause or a quarantine go on. Pure. */
export const changesWithNoEvent = ({ run, steps }: WorkflowDetail): boolean =>
  run.ended_at === null && (startsNewWork(run.state) || steps.some(hasOpenTaskRun));
