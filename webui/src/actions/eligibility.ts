// Which action buttons are shown, and which of the shown ones are enabled.
//
// Recomputed from the freshest server data on every render — a poll that lands
// while a confirm dialog is open re-runs this and can turn Confirm into an
// explanatory line.

import { assertNever } from '@/lib/exhaustive';
import type { ActionKind } from '@/types/actions';
import type { TaskOrigin } from '@/types/tasks';
import type { WorkflowRunState } from '@/types/workflows';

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

/** Pause: only an `ACTIVE` run. */
function runCanPause(state: WorkflowRunState): boolean {
  switch (state) {
    case 'ACTIVE':
      return true;
    case 'PAUSED':
    case 'BLOCKED':
    case 'RUNNING_IF_NOT_COMPLETE_ACTIONS':
    case 'COMPLETED':
    case 'FAILED':
    case 'CANCELLED':
    case 'EXPIRED':
      return false;
    default:
      return assertNever(state, 'run state, pause');
  }
}

/** Resume: only a `PAUSED` run. `BLOCKED` has its own retry action. */
function runCanResume(state: WorkflowRunState): boolean {
  switch (state) {
    case 'PAUSED':
      return true;
    case 'ACTIVE':
    case 'BLOCKED':
    case 'RUNNING_IF_NOT_COMPLETE_ACTIONS':
    case 'COMPLETED':
    case 'FAILED':
    case 'CANCELLED':
    case 'EXPIRED':
      return false;
    default:
      return assertNever(state, 'run state, resume');
  }
}

/**
 * Cancel: an `ACTIVE` or `PAUSED` run.
 * `RUNNING_IF_NOT_COMPLETE_ACTIONS`: the end is fixed, so no cancel.
 * `BLOCKED`: the cancel waits for the cancel policy, which the request does
 * not carry yet.
 */
function runCanCancel(state: WorkflowRunState): boolean {
  switch (state) {
    case 'ACTIVE':
    case 'PAUSED':
      return true;
    case 'BLOCKED':
    case 'RUNNING_IF_NOT_COMPLETE_ACTIONS':
    case 'COMPLETED':
    case 'FAILED':
    case 'CANCELLED':
    case 'EXPIRED':
      return false;
    default:
      return assertNever(state, 'run state, cancel');
  }
}

export interface TaskEligibilityInput {
  origin: TaskOrigin;
  status: string;
}

/** The title of the badge of a task that a run owns; `null` for a plain task. */
export function ownedByRunTitle(origin: TaskOrigin): string | null {
  switch (origin) {
    case 'PLAIN':
      return null;
    case 'GRAPH_NODE':
      return 'A node of a workflow run';
    case 'RUN_ACTION':
      return 'An action of a workflow run';
    case 'RUN_REACTION':
      return 'A reaction of a workflow run';
    default:
      return assertNever(origin, 'task origin title');
  }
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
  runState: WorkflowRunState
): ActionAvailability {
  switch (action) {
    case 'workflow-pause':
      return runCanPause(runState) ? ENABLED : HIDDEN;
    case 'workflow-resume':
      return runCanResume(runState) ? ENABLED : HIDDEN;
    case 'workflow-cancel':
      return runCanCancel(runState) ? ENABLED : HIDDEN;
    case 'task-cancel':
      return HIDDEN;
  }
}
