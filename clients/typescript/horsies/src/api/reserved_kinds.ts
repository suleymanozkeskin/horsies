// The kinds that a declared error code may not take: a switch on `kind` would merge them. The two lists are checked
// against the types of the surface by the assertions at the end of the file.

import type { OutcomeKind, Reason, RunEndReason } from "./types.ts";

export const OUTCOME_KINDS = [
  "ALREADY_FIRED",
  "ALREADY_IN_TARGET_STATE",
  "APPLIED",
  "BATCH_SENT",
  "BATCH_SENT_ON_COMMIT",
  "BATCH_STARTED",
  "CALL_NOT_COMMITTED",
  "CALL_NOT_COMMITTED_YET",
  "CALL_NOT_YET_APPLIED",
  "COMMITTED",
  "COMPLETED",
  "CREATED",
  "EARLIER_END_REQUEST_KEPT",
  "EIGHTH",
  "END_REQUESTED",
  "END_REQUEST_RECORDED",
  "ERR",
  "FEED_EMPTY",
  "FEED_WINDOW",
  "FIFTH",
  "FIRST",
  "FIRED",
  "FOURTH",
  "FOUND",
  "KEY_CONFLICT",
  "LIVE_CHECK_FOUND_PROBLEMS",
  "LIVE_CHECK_PASSED",
  "MAX_OPEN_CHANGED",
  "MAYBE_APPLIED",
  "MAYBE_BATCH_SENT",
  "MAYBE_BATCH_STARTED",
  "MAYBE_COMMITTED",
  "MAYBE_CREATED",
  "MAYBE_FIRED",
  "MAYBE_READ",
  "MAYBE_REGISTERED",
  "MAYBE_REMOVED",
  "MAYBE_RERUN",
  "MAYBE_SENT",
  "MAYBE_SIGNALED",
  "MAYBE_SIGNALED_OR_STARTED",
  "MAYBE_STARTED",
  "NODE_NOT_ENDED",
  "NOT_APPLIED",
  "NOT_CHECKED",
  "NOT_COMMITTED",
  "NOT_COMPLETED",
  "NOT_CREATED",
  "NOT_FIRED",
  "NOT_PUBLISHED_YET",
  "NOT_READ",
  "NOT_REGISTERED",
  "NOT_REMOVED",
  "NOT_RERUN",
  "NOT_SENT",
  "NOT_SIGNALED",
  "NOT_SIGNALED_OR_STARTED",
  "NOT_STARTED",
  "NOT_TESTED",
  "NO_CHANGE_YET",
  "NO_NEW_VALUE_YET",
  "NO_OUTPUT_YET",
  "NO_RUN_FOR_KEY",
  "NO_STOP_REQUEST",
  "OK",
  "OUTPUT_DONE",
  "OUTPUT_READ",
  "PUBLISHED",
  "READER_ALREADY_ABSENT",
  "READER_ALREADY_REGISTERED",
  "READER_REGISTERED",
  "READER_REMOVED",
  "REPLAY_CLEAN",
  "REPLAY_FOUND_PROBLEMS",
  "REPLAY_INCOMPLETE",
  "REPLIED",
  "REPLY_NOT_COMING",
  "RERUN",
  "RERUN_HELD",
  "RERUN_ON_COMMIT",
  "ROLLED_BACK",
  "RUN_ENDED_VALUE_TOO_LARGE",
  "SCHEDULE_NAME_TAKEN",
  "SECOND",
  "SEEN",
  "SEND_BATCH_HELD",
  "SEND_HELD",
  "SENT",
  "SENT_ON_COMMIT",
  "SEVENTH",
  "SIXTH",
  "SIGNALED",
  "SIGNALED_OPEN_RUN",
  "SIGNAL_HELD",
  "SIGNAL_OR_START_HELD",
  "SIGNAL_RECEIVED",
  "STARTED",
  "STARTED_WITH_SIGNAL",
  "START_BATCH_HELD",
  "START_HELD",
  "STILL_OPEN",
  "STOP_REQUESTED",
  "SUBJECT_NOT_ENDED",
  "THIRD",
  "TIME_REACHED",
  "VERSION_MOVE_RECORDED",
] as const;

export const REASON_KINDS = [
  "APPLY_REFUSED",
  "BATCH_ITEM_KEY_CONFLICT",
  "BATCH_ITEM_REFUSED",
  "BATCH_ITEM_RUN_LIMIT_FULL",
  "CALLER_TRANSACTION_FAILED",
  "CANCELLED",
  "CANCEL_REFUSED_TASK_RUNNING",
  "CHILD_STEP_RELEASED",
  "COMMAND_NOT_ALLOWED_IN_STATE",
  "COMMAND_ON_OWN_RUN",
  "DEADLINE_PASSED",
  "DEPLOY_ERROR",
  "END_JOIN_NOT_MET",
  "FAILED_OUTCOME_RETURNED",
  "FEED_GAP",
  "FEED_POSITION_AHEAD_OF_READER",
  "FEED_READER_NOT_REGISTERED",
  "FIRE_TIME_TAKEN_BY_ANOTHER_RUN",
  "GRAPH_NOT_BUILT_YET",
  "ID_RANGE_CLOSED",
  "INVALID_CALL",
  "INVALID_CONFIG",
  "KEY_RUN_ENDED_INSIDE_WINDOW",
  "KEY_RUN_ENDED_KEY_KEPT_FOREVER",
  "KEY_RUN_ENDING",
  "LOST_REPLY",
  "NEW_SEGMENT_WITH_OPEN_STEPS",
  "NODE_SKIPPED",
  "NOT_QUARANTINED",
  "OUTCOME_UNKNOWABLE",
  "QUARANTINE_NOT_CURRENT",
  "REPEAT_REFUSED_FIRST_CALL_NOT_COMMITTED",
  "RERUN_REFUSED_SOURCE_COMPLETED",
  "RERUN_REFUSED_SOURCE_NOT_ENDED",
  "RERUN_SOURCE_IS_CHILD",
  "RUN_ALREADY_ENDED",
  "RUN_DROPPED_BY_RETENTION",
  "RUN_LIMIT_FULL",
  "RUN_NOT_FOUND",
  "RUN_NOT_FOUND_MAY_STILL_COMMIT",
  "RUN_OF_ANOTHER_DEFINITION",
  "SCHEDULE_OWNED_BY_CODE",
  "SCHEDULE_WAS_REMOVED",
  "SIGNAL_BUFFER_FULL",
  "SIGNAL_DEDUP_KEY_CONFLICT",
  "SIGNAL_REFUSED_WORKFLOW_RUN_ENDING",
  "STEP_LIMIT_REACHED",
  "STEP_NOT_IN_GRAPH",
  "STEP_NOT_RECORDED_YET",
  "SYSTEM_FAILURE",
  "TASK_RUN_IS_STEP_OF_WORKFLOW_RUN",
  "TOKEN_OF_ANOTHER_RUN",
  "TRANSIENT_ERROR",
  "VALUE_ERASED",
  "VERSION_MOVE_CHANGES_RUN_LIMIT",
  "VERSION_MOVE_DROPS_BUFFERED_SIGNAL",
  "WAIT_TARGET_RUNS_INSIDE_WAKE_UP",
  "WORKER_ALREADY_DECLARED_DEAD",
  "WORKER_NOT_FOUND",
] as const;

/**
 * The kinds of the two values that a durable body returns to end (`endRunCancelled()`, `newSegment`'s result). The d.ts
 * does not list them as outcome kinds; the body-result decoder reads them by `kind`, so a declared error may not take
 * them either.
 */
export const BODY_RETURN_KINDS = ["END_RUN_CANCELLED", "NEW_SEGMENT"] as const;

type Missing<T extends string, L extends readonly string[]> = Exclude<T, L[number]>;

type Extra<T extends string, L extends readonly string[]> = Exclude<L[number], T>;

const outcomeKindsAreComplete: [Missing<OutcomeKind, typeof OUTCOME_KINDS>, Extra<OutcomeKind, typeof OUTCOME_KINDS>] extends [never, never] ? true : never = true;

const reasonKindsAreComplete: [
  Missing<Reason["kind"] | RunEndReason["kind"], typeof REASON_KINDS>,
  Extra<Reason["kind"] | RunEndReason["kind"], typeof REASON_KINDS>,
] extends [never, never]
  ? true
  : never = true;

/** True when `code` is an outcome kind or a reason kind of horsies. */
export function isReservedKind(code: string): boolean {
  void outcomeKindsAreComplete;
  void reasonKindsAreComplete;

  // SAFETY: the kind lists are string literal unions; widening them to `string` only lets `includes` take any text.
  return (
    (OUTCOME_KINDS as readonly string[]).includes(code) ||
    (REASON_KINDS as readonly string[]).includes(code) ||
    (BODY_RETURN_KINDS as readonly string[]).includes(code)
  );
}
