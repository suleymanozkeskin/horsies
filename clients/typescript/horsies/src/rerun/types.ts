// The command, the policy and the outcome of a rerun: a new task from the stored input of a retained
// terminal task. The rerun in the app's transaction (`app.rerunTask`) answers `RerunOutcome`; the rerun in the
// caller's transaction (`app.rerunTaskIn`) is a command whose answers are `RerunApplied` and `RerunRefused`.

import type { TaskAbsenceReason } from "../_catalog/history.ts";
import type { InputDisposition } from "../_catalog/send_in.ts";
import type { TaskId } from "../contract/ids.ts";
import type { CommandId } from "../send-in/types.ts";

/** The latest start of the new task: an instant, or the explicit choice of no limit. */
export type RerunDeadline = { readonly kind: "until"; readonly at: Temporal.Instant } | { readonly kind: "none" };

/** One rerun request. */
export interface RerunCommand {
  /** The task to run again. */
  readonly sourceTaskId: TaskId;
  /** The latest start of the new task, or no limit. A part below the microsecond is cut toward the past. */
  readonly goodUntil: RerunDeadline;
  /**
   * The idempotency key of the new task: a second rerun with the same key and the same command answers
   * `keyReplay`. Omitted: an unkeyed rerun.
   */
  readonly idempotencyKey?: string;
}

/** The retention of the new task: a finite period of whole days, or forever. */
export type RerunRetention = { readonly kind: "period"; readonly days: number } | { readonly kind: "forever" };

/** Whether the new task keeps its input for a later rerun of it. */
export type RerunInputChoice = "keep" | "drop";

/** The enqueue policy of the new task. */
export interface RerunEnqueuePolicy {
  readonly retention: RerunRetention;
  readonly retainRerunInput: RerunInputChoice;
  /**
   * How long the idempotency key holds the rerun: more than 0, at most 30 days, whole microseconds. Days,
   * hours and smaller units only: a year, a month or a week has no fixed length.
   */
  readonly reservationWindow: Temporal.Duration;
}

/** Why a history source is not eligible for a rerun. */
export type RerunNotEligibleReason = "COMPLETED_SOURCE" | "NOT_A_PLAIN_TASK";

/** The new task exists. The source task is not changed. */
export interface RerunEnqueued {
  readonly kind: "enqueued";
  readonly newTaskId: TaskId;
  readonly sourceTaskId: TaskId;
  /** The first task of the rerun chain: the source, or the root of the source. */
  readonly rerunRootTaskId: TaskId;
}

/** The source task is live: its own lifecycle owns its retry. Nothing is written. */
export interface RerunSourceLive {
  readonly kind: "sourceLive";
  readonly sourceTaskId: TaskId;
}

/** No live or history record has the source id. `reason` says whether retention can explain it. Nothing is written. */
export interface RerunSourceAbsent {
  readonly kind: "sourceAbsent";
  readonly sourceTaskId: TaskId;
  readonly reason: TaskAbsenceReason;
}

/** The history row of the source does not decode. Nothing is written; a repeat gives the same answer. */
export interface RerunSourceCorrupt {
  readonly kind: "sourceCorrupt";
  readonly sourceTaskId: TaskId;
  readonly detail: string;
}

/** The source is a workflow task, or it completed. Nothing is written. */
export interface RerunNotEligible {
  readonly kind: "notEligible";
  readonly sourceTaskId: TaskId;
  readonly reason: RerunNotEligibleReason;
}

/** The source stores no input. `disposition` is the stored reason, for example `DECLINED_BY_POLICY`. Nothing is written. */
export interface RerunInputUnavailable {
  readonly kind: "inputUnavailable";
  readonly sourceTaskId: TaskId;
  readonly disposition: string;
}

/** The stored input or its options fail their checks. Nothing is written. */
export interface RerunInputCorrupt {
  readonly kind: "inputCorrupt";
  readonly sourceTaskId: TaskId;
  readonly detail: string;
}

/** The idempotency key holds another command, the source's own included. Nothing is written. */
export interface RerunKeyConflict {
  readonly kind: "keyConflict";
  readonly sourceTaskId: TaskId;
  /** The task that holds the key. */
  readonly ownerTaskId: TaskId;
}

/** The idempotency key holds this rerun command already, as `existingTaskId`. Nothing is written. */
export interface RerunKeyReplay {
  readonly kind: "keyReplay";
  readonly existingTaskId: TaskId;
}

/** The outcome of one rerun. Only `enqueued` writes. */
export type RerunOutcome =
  | RerunEnqueued
  | RerunSourceLive
  | RerunSourceAbsent
  | RerunSourceCorrupt
  | RerunNotEligible
  | RerunInputUnavailable
  | RerunInputCorrupt
  | RerunKeyConflict
  | RerunKeyReplay;

/**
 * The applied answer of a rerun in the caller's transaction (`app.rerunTaskIn`): the rerun created the new task, or the
 * idempotency key holds the first new task of the same rerun command.
 */
export type RerunApplied = RerunEnqueued | RerunKeyReplay;

/**
 * The refused answer of a rerun in the caller's transaction, with its source task `sourceTaskId`. The rerun created no
 * task and claimed no key. Each one but `retentionClassNotRegistered` is recorded as the answer of the command, so
 * `app.commandResult` reads it after the caller's commit; an unregistered class wrote nothing, so the command id reads
 * `commandNotRecorded`. A `detail` is the core's text, at most 1,024 bytes.
 */
export type RerunRefused =
  /** The source is live: its own lifecycle owns its retry. A rerun of the same source can succeed after it ends. */
  | { readonly kind: "sourceLive"; readonly sourceTaskId: TaskId }
  /** No live or history record has the source id. `reason` says whether retention can explain it. */
  | { readonly kind: "sourceAbsent"; readonly sourceTaskId: TaskId; readonly reason: TaskAbsenceReason }
  /** The history row of the source does not decode. */
  | { readonly kind: "sourceCorrupt"; readonly sourceTaskId: TaskId; readonly detail: string }
  /** The source is a workflow task, or it completed. */
  | { readonly kind: "notEligible"; readonly sourceTaskId: TaskId; readonly reason: RerunNotEligibleReason }
  /** The source stores no input. `disposition` is the stored reason. */
  | { readonly kind: "inputUnavailable"; readonly sourceTaskId: TaskId; readonly disposition: InputDisposition }
  /** The stored input or its options fail their checks. */
  | { readonly kind: "inputCorrupt"; readonly sourceTaskId: TaskId; readonly detail: string }
  /** The idempotency key holds the task `ownerTaskId` with another command, the source's own included. */
  | { readonly kind: "keyConflict"; readonly sourceTaskId: TaskId; readonly ownerTaskId: TaskId }
  /** The database has no retention class `classKey` in the snapshot of the statement: register the class first. */
  | { readonly kind: "retentionClassNotRegistered"; readonly sourceTaskId: TaskId; readonly classKey: string };

/**
 * The command id of a rerun in the caller's transaction: the id of its new task. `app.commandResult` reads its
 * `RerunApplied` or `RerunRefused` answer; `app.parseRerunCommandId(text)` gives it for a stored text. A command id of a
 * task send is another type.
 */
export type RerunCommandId = CommandId<RerunApplied, RerunRefused>;
