// Which action buttons are shown, and which of the shown ones are enabled.
//
// Recomputed from the freshest server data on every render — a poll that lands
// while a confirm dialog is open re-runs this and can turn Confirm into an
// explanatory line.

import { assertNever } from '@/lib/exhaustive';
import type { ActionKind } from '@/types/actions';
import type { TaskOrigin } from '@/types/tasks';

export type ActionAvailability =
  | { shown: false }
  | { shown: true; enabled: true }
  | { shown: true; enabled: false; disabledReason: string };

const HIDDEN: ActionAvailability = { shown: false };
const ENABLED: ActionAvailability = { shown: true, enabled: true };

/** Statuses a task can still be cancelled from. Stated as an allowlist rather
 * than "not terminal" so an unknown future status hides the button instead of
 * offering an action whose semantics are unknown. */
const CANCELLABLE_TASK_STATUSES: ReadonlySet<string> = new Set([
  'PENDING',
  'CLAIMED',
  'RUNNING',
]);

const PAUSABLE_RUN_STATUSES: ReadonlySet<string> = new Set(['ACTIVE']);
const RESUMABLE_RUN_STATUSES: ReadonlySet<string> = new Set(['PAUSED']);
const CANCELLABLE_RUN_STATUSES: ReadonlySet<string> = new Set([
  'ACTIVE',
  'PAUSED',
]);

export interface TaskEligibilityInput {
  origin: TaskOrigin;
  status: string;
}

/** True when a run owns the task row: every origin except `PLAIN`. */
export function isOwnedByRun(origin: TaskOrigin): boolean {
  switch (origin) {
    case 'PLAIN':
      return false;
    case 'GRAPH_NODE':
    case 'RUN_ACTION':
    case 'RUN_REACTION':
      return true;
    default:
      return assertNever(origin, 'task origin');
  }
}

export function taskCancelAvailability(
  task: TaskEligibilityInput
): ActionAvailability {
  if (isOwnedByRun(task.origin)) {
    return HIDDEN;
  }
  return CANCELLABLE_TASK_STATUSES.has(task.status) ? ENABLED : HIDDEN;
}

/** Workflow-level actions. There is no restart primitive, so no restart action
 * is ever offered. */
export function workflowActionAvailability(
  action: ActionKind,
  runStatus: string
): ActionAvailability {
  switch (action) {
    case 'workflow-pause':
      return PAUSABLE_RUN_STATUSES.has(runStatus) ? ENABLED : HIDDEN;
    case 'workflow-resume':
      return RESUMABLE_RUN_STATUSES.has(runStatus) ? ENABLED : HIDDEN;
    case 'workflow-cancel':
      return CANCELLABLE_RUN_STATUSES.has(runStatus) ? ENABLED : HIDDEN;
    case 'task-cancel':
      return HIDDEN;
  }
}
