import type { ReadStepAns, ReadStepsAnsItemsItem } from "../_catalog/wire_ops.ts";
import type { OpenStepRun, RunEndKind, StepFacts, StepKind, StepRun, TaskRunId, WorkflowRunId } from "../api/types.ts";
import { makeTaskRunIdFromUuid, makeWorkflowRunIdFromUuid } from "./ids.ts";
import { PerennialDefect } from "./results.ts";
import { microsToInstant } from "./wire_convert.ts";

/** What the run of a step of one kind is. The core's step writers decide it (`stepRunRuleOf`). */
export type StepRunRule = "MAY_MAKE_A_RUN" | "NEVER_MAKES_A_RUN";

/** The run ids of one step row as the core's step read gives them. */
export interface StepRunColumns {
  readonly stepSeq: number;
  readonly kind: StepKind;
  readonly taskRunId: string | null;
  readonly childWorkflowRunId: string | null;
  readonly targetWorkflowRunId: string | null;
}

/**
 * The run rule of a step kind (an exhaustive switch: a new kind fails the type check).
 * - A task, an inline task, a database step, a child workflow, a send, a start, a signal, a signal-or-start and a
 *   recorded command may make a run. The core writes such a step ended with no run when the step ended before it made
 *   one: its run limit was full, its deadline had passed, its call was refused, or the child was too deep.
 * - Every other kind (a sleep, a signal wait, a join, ...) never makes a run.
 */
export function stepRunRuleOf(kind: StepKind): StepRunRule {
  switch (kind) {
    case "TASK":
    case "INLINE_TASK":
    case "DATABASE_STEP":
    case "CHILD":
    case "SEND":
    case "START":
    case "SIGNAL":
    case "SIGNAL_OR_START":
    case "RECORDED_COMMAND":
      return "MAY_MAKE_A_RUN";
    case "SLEEP":
    case "SIGNAL_WAIT":
    case "JOIN":
    case "PUBLISHED_VALUE":
    case "RECORDED_VALUE":
    case "WAIT_FOR_FIRST":
    case "WAIT_FOR_ALL":
    case "STOP_STEPS":
    case "RECORDED_READ":
    case "REPLY":
      return "NEVER_MAKES_A_RUN";
  }
}

function runIdOfStep(columns: StepRunColumns): TaskRunId | WorkflowRunId | undefined {
  if (columns.taskRunId !== null) {
    return makeTaskRunIdFromUuid(columns.taskRunId);
  }

  if (columns.childWorkflowRunId !== null) {
    return makeWorkflowRunIdFromUuid(columns.childWorkflowRunId);
  }

  if (columns.targetWorkflowRunId !== null) {
    return makeWorkflowRunIdFromUuid(columns.targetWorkflowRunId);
  }

  return undefined;
}

function namedRunOfNoRunKind(columns: StepRunColumns): never {
  throw new PerennialDefect("app.steps", `core fact broken: step ${columns.stepSeq} of kind ${columns.kind} has no run, but the core named one`);
}

/** The run of an ended step. An ended step of a kind that may make a run has no run when it ended before it made one. */
export function endedStepRun(columns: StepRunColumns): StepRun {
  const run = runIdOfStep(columns);

  switch (stepRunRuleOf(columns.kind)) {
    case "NEVER_MAKES_A_RUN":
      return run === undefined ? { kind: "NO_RUN" } : namedRunOfNoRunKind(columns);
    case "MAY_MAKE_A_RUN":
      return run === undefined ? { kind: "NO_RUN" } : { kind: "RUN", runId: run };
  }
}

/** The run of an open step. An absent run id of a kind that may make a run is "not made yet". */
export function openStepRun(columns: StepRunColumns): OpenStepRun {
  const run = runIdOfStep(columns);

  switch (stepRunRuleOf(columns.kind)) {
    case "NEVER_MAKES_A_RUN":
      return run === undefined ? { kind: "NO_RUN" } : namedRunOfNoRunKind(columns);
    case "MAY_MAKE_A_RUN":
      return run === undefined ? { kind: "NOT_MADE_YET" } : { kind: "RUN", runId: run };
  }
}

/** The state word of an ended step, derived from its end. */
export function stateWordOfEnd(end: RunEndKind): "SUCCEEDED" | "FAILED" | "CANCELLED" {
  switch (end) {
    case "COMPLETED":
      return "SUCCEEDED";
    case "CANCELLED":
      return "CANCELLED";
    case "FAILED":
    case "DEADLINE_PASSED":
      return "FAILED";
  }
}

/** One step row of the core's step read as the facts of its state (open, ended, skipped or kept running). */
export function decodeStepFacts(item: ReadStepsAnsItemsItem | ReadStepAns): StepFacts {
  const common = {
    number: item.stepSeq,
    ...(item.nodeId !== null ? { node: item.nodeId } : {}),
    kind: item.kind,
    recordedAt: microsToInstant(item.recordedAt),
  };

  switch (item.state) {
    case "PENDING":
    case "READY":
    case "STARTED":
      return { ...common, state: item.state, run: openStepRun(item), text: `OPEN ${item.state}` };
    case "SUCCEEDED":
    case "FAILED":
    case "CANCELLED":
      if (item.end === null) {
        throw new PerennialDefect("app.steps", `the core read the step ${item.stepSeq} in ${item.state} and named no end`);
      }

      if (item.endedAt === null) {
        throw new PerennialDefect("app.steps", `the core read the step ${item.stepSeq} in ${item.state} and named no end time`);
      }

      return {
        ...common,
        state: "ENDED",
        run: endedStepRun(item),
        endedAt: microsToInstant(item.endedAt),
        end: item.end,
        text: `ENDED ${stateWordOfEnd(item.end)} ${item.end}`,
      };
    case "SKIPPED":
      return { ...common, state: item.state, text: "SKIPPED" };
    case "KEPT_RUNNING":
      if (item.childWorkflowRunId === null || item.endedAt === null) {
        throw new PerennialDefect("app.steps", `the core read the step ${item.stepSeq} in KEPT_RUNNING and named no child run or no end of the parent run`);
      }

      return {
        ...common,
        state: item.state,
        child: makeWorkflowRunIdFromUuid(item.childWorkflowRunId),
        parentEndedAt: microsToInstant(item.endedAt),
        text: "KEPT_RUNNING",
      };
  }
}
