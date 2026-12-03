import { assertNever } from '@/lib/exhaustive';
import type { WorkflowRunState } from '@/types/workflows';

/** How often a view re-reads a run that is in a given state. */
export type RunPollRate = 'FAST' | 'SLOW' | 'NONE';

/**
 * The poll rate of a run state.
 * - `ACTIVE`, `RUNNING_IF_NOT_COMPLETE_ACTIONS`: the run advances by itself.
 * - `PAUSED`, `BLOCKED`: the run changes only by an operator action, which
 *   may come from another client.
 * - A terminal state does not change.
 */
export function runPollRate(state: WorkflowRunState): RunPollRate {
  switch (state) {
    case 'ACTIVE':
    case 'RUNNING_IF_NOT_COMPLETE_ACTIONS':
      return 'FAST';
    case 'PAUSED':
    case 'BLOCKED':
      return 'SLOW';
    case 'COMPLETED':
    case 'FAILED':
    case 'CANCELLED':
    case 'EXPIRED':
      return 'NONE';
    default:
      return assertNever(state, 'run state polling');
  }
}
