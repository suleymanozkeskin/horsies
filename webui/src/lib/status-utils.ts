// One place for state -> color and label. Colors are tokens (tokens.css),
// returned as `var(--token)` for inline styles. Every state the web routes
// report has an arm, so a new state is a type change, not a grey chip.

import { assertNever } from '@/lib/exhaustive';
import type {
  RunEndKind,
  RunStatus,
  TaskRunState,
  WorkflowRunState,
} from '@/types/api';

/** Every state of a task run or workflow run that a chip can show. */
export type ChipState = TaskRunState | WorkflowRunState | RunEndKind | RunStatus;

export function statusColorVar(state: ChipState): string {
  switch (state) {
    case 'COMPLETED':
      return 'var(--success)';
    case 'RUNNING':
    case 'ACTIVE':
      return 'var(--info)';
    case 'ENDING':
    case 'CANCELLING':
      return 'var(--info-dark)';
    case 'FAILED':
      return 'var(--error)';
    case 'QUARANTINED':
    case 'QUARANTINED_WHILE_PAUSED':
    case 'QUARANTINED_WHILE_ENDING':
      return 'var(--error-dark)';
    case 'CLAIMED':
    case 'PAUSED':
    case 'WAITS_FOR_PLACE':
      return 'var(--warning)';
    case 'EXPIRED':
    case 'DEADLINE_PASSED':
      return 'var(--warning-dark)';
    case 'CANCELLED':
      return 'var(--cancelled)';
    case 'WAITING':
    case 'WAITS_FOR_WORKFLOW_RUN':
    case 'ENDED':
      return 'var(--muted-foreground)';
    default:
      return assertNever(state, 'run state');
  }
}

/** Lowercased label for chips and keys. */
export const statusLabel = (state: string): string =>
  state.toLowerCase().replaceAll('_', ' ');
