// expect: TS2305 at 6, TS2724 at 6, TS2339 at 9, TS2339 at 11, TS2339 at 11
// The failed child run of a task error is `error.childRun`, a `ChildRunFailure` with `childRunId` and
// `childRunSummary`; `subWorkflow`, `SubWorkflowFailure`, `SubWorkflowSummary`, `workflowId` and `summary` are gone.

import type { ChildRunFailure, TaskError } from "../../../horsies/src/index.ts";
import type { SubWorkflowFailure, SubWorkflowSummary } from "../../../horsies/src/index.ts";

export function childOf(error: TaskError, failure: ChildRunFailure): string {
  void error.subWorkflow;

  return `${failure.workflowId} ${String(failure.summary.totalNodes)}`;
}

export type Old = SubWorkflowFailure | SubWorkflowSummary;
