import type { ReadStepAns, ReadStepsAnsItemsItem } from "../_catalog/wire_ops.ts";
import type { OpenStepRun, RunEndKind, StepFacts, StepKind, StepRun, TaskRunId, WorkflowRunId } from "../api/types.ts";
import { makeTaskRunIdFromUuid, makeWorkflowRunIdFromUuid } from "./ids.ts";
import { HorsiesDefect } from "./results.ts";
import { microsToDate } from "./wire_convert.ts";

/** What the run of a step of one kind is. The core's step read decides it (`stepRunRuleOf`). */
export type StepRunRule = "ALWAYS_MAKES_A_RUN" | "NEVER_MAKES_A_RUN" | "MAKES_A_RUN_WHEN_ITS_CALL_IS_ACCEPTED";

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
 * - A task, an inline task, a database step and a child workflow always make a run.
 * - A send, a start, a signal, a signal-or-start and a recorded command make a run (or name the run they act on)
 *   when the core accepts the call; a refused call records no run.
 * - Every other kind (a sleep, a signal wait, a join, ...) has no run.
 */
export function stepRunRuleOf(kind: StepKind): StepRunRule {
  switch (kind) {
    case "TASK":
    case "INLINE_TASK":
    case "DATABASE_STEP":
    case "CHILD":
      return "ALWAYS_MAKES_A_RUN";
    case "SEND":
    case "START":
    case "SIGNAL":
    case "SIGNAL_OR_START":
    case "RECORDED_COMMAND":
      return "MAKES_A_RUN_WHEN_ITS_CALL_IS_ACCEPTED";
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
  throw new HorsiesDefect("app.steps", `core fact broken: step ${columns.stepSeq} of kind ${columns.kind} has no run, but the core named one`);
}

/** The run of an ended step. An absent run id of a kind that always makes a run is a defect that names the step. */
export function endedStepRun(columns: StepRunColumns): StepRun {
  const run = runIdOfStep(columns);

  switch (stepRunRuleOf(columns.kind)) {
    case "NEVER_MAKES_A_RUN":
      return run === undefined ? { kind: "NO_RUN" } : namedRunOfNoRunKind(columns);
    case "ALWAYS_MAKES_A_RUN":
      if (run === undefined) {
        throw new HorsiesDefect(
          "app.steps",
          `core fact missing: ended step ${columns.stepSeq} of kind ${columns.kind} always makes a run, but the core named none`,
        );
      }

      return { kind: "RUN", run };
    case "MAKES_A_RUN_WHEN_ITS_CALL_IS_ACCEPTED":
      return run === undefined ? { kind: "NO_RUN" } : { kind: "RUN", run };
  }
}

/** The run of an open step. An absent run id of a kind that makes runs is "not made yet". */
export function openStepRun(columns: StepRunColumns): OpenStepRun {
  const run = runIdOfStep(columns);

  switch (stepRunRuleOf(columns.kind)) {
    case "NEVER_MAKES_A_RUN":
      return run === undefined ? { kind: "NO_RUN" } : namedRunOfNoRunKind(columns);
    case "ALWAYS_MAKES_A_RUN":
    case "MAKES_A_RUN_WHEN_ITS_CALL_IS_ACCEPTED":
      return run === undefined ? { kind: "NOT_MADE_YET" } : { kind: "RUN", run };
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

/** One step row of the core's step read as the facts of its state (open, ended, skipped or released). */
export function decodeStepFacts(item: ReadStepsAnsItemsItem | ReadStepAns): StepFacts {
  const common = {
    number: item.stepSeq,
    ...(item.nodeId !== null ? { node: item.nodeId } : {}),
    kind: item.kind,
    recordedAt: microsToDate(item.recordedAt),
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
        throw new HorsiesDefect("app.steps", `the core read the step ${item.stepSeq} in ${item.state} and named no end`);
      }

      return {
        ...common,
        state: "ENDED",
        run: endedStepRun(item),
        end: item.end,
        text: `ENDED ${stateWordOfEnd(item.end)} ${item.end}`,
      };
    case "SKIPPED":
      return { ...common, state: item.state, text: "SKIPPED" };
    case "RELEASED":
      if (item.childWorkflowRunId === null || item.endedAt === null) {
        throw new HorsiesDefect("app.steps", `the core read the step ${item.stepSeq} in RELEASED and named no child run or release time`);
      }

      return {
        ...common,
        state: item.state,
        child: makeWorkflowRunIdFromUuid(item.childWorkflowRunId),
        releasedAt: microsToDate(item.endedAt),
        text: "RELEASED",
      };
  }
}
