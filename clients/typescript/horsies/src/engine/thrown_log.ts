// The log line of code of the app that threw. The stored end of a body holds the name and the message of the error; the
// line adds the stack and the causes, which no stored value holds.

import { inspect } from "node:util";

import { thrownText } from "../native/call/thrown-facts.ts";
import type { NativeLoopOccupant } from "./bridge.ts";
import { makeTaskRunIdFromUuid, makeWorkflowRunIdFromUuid } from "./ids.ts";

/** The run that `occupant` names, as a reader of a log finds it: with the text form of its id. */
export function runOfOccupant(occupant: NativeLoopOccupant): string {
  switch (occupant.kind) {
    case "taskRun":
      return `task run ${makeTaskRunIdFromUuid(occupant.taskRunId).toText()}`;
    case "wakeUp":
      return `workflow run ${makeWorkflowRunIdFromUuid(occupant.workflowRunId).toText()}`;
  }
}

/** The stack of `cause` with its causes and the members of an `AggregateError`, as the runtime prints them. Never throws:
 * the end of the body has to be written. */
function report(cause: unknown): string {
  try {
    return inspect(cause);
  } catch {
    return thrownText(cause);
  }
}

/** Writes to stderr which code of the app threw, and the report of `cause`, what it threw. Never throws. */
export function logThrown(code: string, cause: unknown): void {
  process.stderr.write(`horsies: ${code} threw ${report(cause)}\n`);
}
