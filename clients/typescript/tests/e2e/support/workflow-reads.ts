// The reads of the workflow tests through the client API: the start, the outcome of a workflow and of one node, the
// handle calls, and the sub-workflow failure that a node or a workflow stores. A read that fails, or an outcome of the
// other kind, fails the test with the workflow id and the cause. The codes are read with `errorCode` of
// `outcome.ts`.

import assert from "node:assert/strict";

import type {
  BuildReturn,
  ChildRunFailure,
  TaskError,
  TaskOutcome,
  GraphWorkflowHandle,
  WorkflowHandleError,
  RunId,
  GraphWorkflowReadError,
  WorkflowStartError,
} from "#horsies";
import type { Result } from "../../../horsies/src/wire/result.ts";
import { FAST_RECOVERY, RECOVERY_MARGIN_MS } from "../src/instances.ts";
import { errorCode, errorText } from "./outcome.ts";

/** The longest wait of a workflow read for a workflow that a running worker runs. */
export const WORKFLOW_WAIT_MS = 30_000;

/**
 * The longest wait for a reaper pass of an instance with `FAST_RECOVERY` to start the child of a READY node or to
 * finalize a workflow or a node again, and for the workflow to end: the time to the next pass (`checkIntervalMs`, 1 s)
 * + the bound of the reaper's unit (one runner heartbeat interval, `runnerHeartbeatIntervalMs`, 1 s) + the end of the
 * workflow (`WORKFLOW_WAIT_MS`, 30 s) + `RECOVERY_MARGIN_MS` (30 s) = 62 s. These cases have no age threshold: each
 * pass tries them. The margin holds the passes that a slow database cancels at the unit bound; each such pass is tried
 * again one check interval later.
 */
export const REAPER_RECOVERY_WAIT_MS =
  FAST_RECOVERY.checkIntervalMs + FAST_RECOVERY.runnerHeartbeatIntervalMs + WORKFLOW_WAIT_MS + RECOVERY_MARGIN_MS;

/** A handle that reads a workflow's outcome: a started handle or a handle by id. */
export type OutcomeReader<O> = {
  readonly runId: RunId;
  get(options?: { readonly waitMs?: number }): Promise<Result<TaskOutcome<O, string>, GraphWorkflowReadError>>;
};

/** The text of a workflow read error, for a message. Pure. */
export function workflowReadErrorText(error: GraphWorkflowReadError): string {
  switch (error.kind) {
    case "waitTimeout":
      return "the wait ended before the workflow";
    case "runNotFound":
      return "no workflow has the id";
    case "nodeNotFound":
      return "the workflow has no node of the id";
    case "resultNotReady":
      return "the node stores no result yet";
    case "resultDeserializationError":
      return `the stored result does not read: ${error.cause}`;
    case "unknownCustomCode":
      return `the stored error has the undeclared code ${error.storedCode}`;
    case "waitInsideTask":
      return "a wait inside a task";
    case "noTypeAvailable":
      return `the app does not list the workflow ${error.workflowName}`;
    case "databaseError":
      return `the database read failed: ${error.databaseCode}: ${error.message}`;
    case "invalidInput":
      return `the wait is not 0 to ${String(error.maxMs)} ms`;
    case "seatRelayFull":
      return `the seat relay did not send the read: ${error.message}`;
  }
}

/** The handle of a start of `subject`. Fails the test when the start fails. */
export async function startedHandle<R extends BuildReturn>(
  subject: string,
  start: Promise<Result<GraphWorkflowHandle<R>, WorkflowStartError<R>>>,
): Promise<GraphWorkflowHandle<R>> {
  const result = await start;

  if (!result.ok) {
    assert.fail(`start ${subject}: ${result.error.code}: ${result.error.message}`);
  }

  return result.value;
}

/** The outcome of the workflow of `handle` within `limitMs`. Fails the test when the read fails. */
export async function workflowOutcome<O>(handle: OutcomeReader<O>, limitMs: number = WORKFLOW_WAIT_MS): Promise<TaskOutcome<O, string>> {
  const read = await handle.get({ waitMs: limitMs });

  if (!read.ok) {
    assert.fail(`read the outcome of workflow ${handle.runId}: ${workflowReadErrorText(read.error)}`);
  }

  return read.value;
}

/** The value of a workflow that completed within `limitMs`. Fails the test for a workflow that failed, with its error. */
export async function workflowValue<O>(handle: OutcomeReader<O>, limitMs: number = WORKFLOW_WAIT_MS): Promise<O> {
  const outcome = await workflowOutcome(handle, limitMs);

  if (outcome.kind === "failed") {
    assert.fail(`workflow ${handle.runId} failed: ${errorText(outcome.error)}`);
  }

  return outcome.value;
}

/** The error of a workflow that failed within `limitMs`. Fails the test for a workflow that completed. */
export async function workflowError<O>(handle: OutcomeReader<O>, limitMs: number = WORKFLOW_WAIT_MS): Promise<TaskError> {
  const outcome = await workflowOutcome(handle, limitMs);

  if (outcome.kind === "succeeded") {
    assert.fail(`workflow ${handle.runId} completed with ${JSON.stringify(outcome.value)}`);
  }

  return outcome.error;
}

/** The code text of a workflow that failed within `limitMs`. */
export async function workflowCode<O>(handle: OutcomeReader<O>, limitMs: number = WORKFLOW_WAIT_MS): Promise<string> {
  return errorCode(await workflowError(handle, limitMs)).code;
}

/** The outcome of a node read of `subject` (`resultFor`). Fails the test when the read fails. */
export async function nodeOutcome<O, E extends string>(
  subject: string,
  read: Promise<Result<TaskOutcome<O, E>, GraphWorkflowReadError>>,
): Promise<TaskOutcome<O, E>> {
  const result = await read;

  if (!result.ok) {
    assert.fail(`read ${subject}: ${workflowReadErrorText(result.error)}`);
  }

  return result.value;
}

/** The value of a node that succeeded. Fails the test for a failed node, with its error. */
export async function nodeValue<O, E extends string>(subject: string, read: Promise<Result<TaskOutcome<O, E>, GraphWorkflowReadError>>): Promise<O> {
  const outcome = await nodeOutcome(subject, read);

  if (outcome.kind === "failed") {
    assert.fail(`${subject} failed: ${errorText(outcome.error)}`);
  }

  return outcome.value;
}

/** The error of a node that failed. Fails the test for a node that succeeded. */
export async function nodeError<O, E extends string>(
  subject: string,
  read: Promise<Result<TaskOutcome<O, E>, GraphWorkflowReadError>>,
): Promise<TaskError<E>> {
  const outcome = await nodeOutcome(subject, read);

  if (outcome.kind === "succeeded") {
    assert.fail(`${subject} succeeded with ${JSON.stringify(outcome.value)}`);
  }

  return outcome.error;
}

/** The value of a handle call of `subject` (`status`, `tasks`, `results`, `pause`, `resume`, `cancel`). */
export async function handleCall<T>(subject: string, call: Promise<Result<T, WorkflowHandleError>>): Promise<T> {
  const result = await call;

  if (!result.ok) {
    assert.fail(`${subject}: ${result.error.code}: ${result.error.message}`);
  }

  return result.value;
}

/**
 * The sub-workflow failure of `error` (Rust `subworkflow_failure`, Python `_assert_subworkflow_error`): the code
 * `CHILD_RUN_FAILED`, the child `childId`, which FAILED with at least one failed task. Fails the test otherwise.
 */
export function subWorkflowFailure(error: TaskError, childId: string): ChildRunFailure {
  assert.deepEqual(errorCode(error), { source: "builtIn", code: "CHILD_RUN_FAILED" }, errorText(error));

  const failure = error.childRun;

  assert.ok(failure !== null, `the error is not a sub-workflow failure: ${errorText(error)}`);
  assert.equal(failure.childRunId, childId);
  assert.equal(failure.childRunSummary.status, "FAILED");
  assert.ok(failure.childRunSummary.failedNodes >= 1, `the child has a failed task: ${JSON.stringify(failure.childRunSummary)}`);

  return failure;
}

/** The sub-workflow failure of a failed outcome. Fails the test for an outcome that succeeded. */
export function failedChildOf<O>(outcome: TaskOutcome<O>, childId: string): ChildRunFailure {
  if (outcome.kind === "succeeded") {
    assert.fail(`expected the failure of child ${childId}, got ${JSON.stringify(outcome.value)}`);
  }

  return subWorkflowFailure(outcome.error, childId);
}
