// `rerun <task-id> [--reason TEXT]`: run a retained failed task again, in a transaction of the Acme store, with the
// store's audit row of the rerun in the same transaction (`app.rerunTaskIn` with the `pg` adapter of `horsies/caller/pg`).
// The rerun and the audit row commit together, or neither is written; `app.commandResult` reads the answer after the
// commit.

import { parseArgs } from "node:util";

import {
  type CommandReadError,
  type CommandResult,
  type RerunApplied,
  type RerunCommand,
  type RerunCommandId,
  type RerunEnqueuePolicy,
  type RerunInError,
  type RerunRefused,
  type Result,
  TaskId,
} from "horsies";
import { pgTransaction } from "horsies/caller/pg";

import type { ShowcaseApp } from "../app.ts";
import { err, ok } from "../result.ts";
import { inTransactionUntilFailure, type Store, type StoreClient, type StoreFailure, storeFailureText } from "../store/connection.ts";
import { RERUN_RETENTION_DAYS } from "../tuning.ts";

/** How long the caller key of a rerun holds it: a second rerun of the same source in this window is a replay. */
export const RERUN_KEY_WINDOW_HOURS = 24;

/** The longest `--reason` text. */
export const RERUN_REASON_MAX_LENGTH = 200;

/** The reason of a rerun that names none. */
export const DEFAULT_RERUN_REASON = "operator rerun";

/** The enqueue policy of every showcase rerun. */
export const RERUN_POLICY: RerunEnqueuePolicy = {
  retention: { kind: "period", days: RERUN_RETENTION_DAYS },
  retainRerunInput: "keep",
  reservationWindow: Temporal.Duration.from({ hours: RERUN_KEY_WINDOW_HOURS }),
};

/** Why a rerun wrote nothing, or why its answer could not be read. */
export type RerunFailure =
  | { readonly kind: "store"; readonly failure: StoreFailure }
  | { readonly kind: "rerun"; readonly error: RerunInError }
  | { readonly kind: "read"; readonly error: CommandReadError };

/** The caller key of a rerun of `sourceTaskId`: one rerun of a source per key window. Pure. */
export function rerunCallerKey(sourceTaskId: TaskId): string {
  return `acme-rerun:${sourceTaskId}`;
}

/**
 * The rerun of `sourceTaskId` and its audit row in one transaction of `store`, then the answer of the rerun command
 * after the commit. A refusal at the call rolls the transaction back.
 */
export async function rerunWithAudit(
  showcase: ShowcaseApp,
  store: Store,
  sourceTaskId: TaskId,
  reason: string,
): Promise<Result<CommandResult<RerunApplied, RerunRefused>, RerunFailure>> {
  const command: RerunCommand = { sourceTaskId, goodUntil: { kind: "none" }, idempotencyKey: rerunCallerKey(sourceTaskId) };

  const ran = await inTransactionUntilFailure(store, "rerun_with_audit", async (client) => {
    const queued = await showcase.app.rerunTaskIn({ transaction: pgTransaction(client), database: "core" }, command, RERUN_POLICY);

    if (!queued.ok) {
      return err(queued.error);
    }

    await recordRerun(client, queued.value.commandId, sourceTaskId, reason);

    return ok(queued.value.commandId);
  });

  if (!ran.ok) {
    return err({ kind: "store", failure: ran.error });
  }

  if (!ran.value.ok) {
    return err({ kind: "rerun", error: ran.value.error });
  }

  const answer = await showcase.app.commandResult(ran.value.value);

  return answer.ok ? ok(answer.value) : err({ kind: "read", error: answer.error });
}

/** The audit row of the rerun command `commandId`: the id of the new task when its answer is `enqueued`. */
async function recordRerun(client: StoreClient, commandId: RerunCommandId, sourceTaskId: TaskId, reason: string): Promise<void> {
  await client.query("INSERT INTO acme_reruns (rerun_id, source_task_id, command_id, reason) VALUES ($1, $2, $3, $4)", [
    `rerun_${commandId.text}`,
    sourceTaskId,
    commandId.text,
    reason,
  ]);
}

/** The line of the answer of a rerun command. Pure. */
export function rerunOutcomeLine(answer: CommandResult<RerunApplied, RerunRefused>): string {
  switch (answer.kind) {
    case "commandApplied":
      return appliedLine(answer.answer);
    case "commandRefused":
      return `the rerun was refused (${answer.refusal.kind}); its answer is recorded`;
    case "commandPending":
    case "commandNotRecorded":
      return `the rerun has no applied answer (${answer.kind})`;
    default: {
      const unexpected: never = answer;

      throw new TypeError(`rerunOutcomeLine: an answer outside its type: ${String(unexpected)}`);
    }
  }
}

/** The line of an applied rerun. Pure. */
function appliedLine(applied: RerunApplied): string {
  switch (applied.kind) {
    case "enqueued":
      return `enqueued ${applied.newTaskId} (source ${applied.sourceTaskId}, chain root ${applied.rerunRootTaskId}); audit row written`;
    case "keyReplay":
      return `this rerun exists already as ${applied.existingTaskId}; no new task`;
    default: {
      const unexpected: never = applied;

      throw new TypeError(`appliedLine: an answer outside its type: ${String(unexpected)}`);
    }
  }
}

/** The line of a rerun failure. Pure. */
export function rerunFailureLine(failure: RerunFailure): string {
  switch (failure.kind) {
    case "store":
      return `the store transaction failed: ${storeFailureText(failure.failure)}; nothing written`;
    case "rerun":
      return failure.error.kind === "refused"
        ? `the rerun was refused (${failure.error.refusal.kind}); the transaction rolled back`
        : `the rerun failed (${failure.error.code}); the transaction rolled back`;
    case "read":
      return `the rerun committed, and its answer could not be read (${failure.error.code})`;
    default: {
      const unexpected: never = failure;

      throw new TypeError(`rerunFailureLine: a failure outside its type: ${String(unexpected)}`);
    }
  }
}

/** The arguments of `rerun`. */
export type RerunArguments = { readonly sourceTaskId: TaskId; readonly reason: string };

/** The arguments of `rerun`, or the usage error. Pure. */
export function parseRerunArguments(args: readonly string[]): Result<RerunArguments, string> {
  let parsed: { readonly values: { readonly reason?: string | undefined }; readonly positionals: readonly string[] };

  try {
    parsed = parseArgs({ args: [...args], options: { reason: { type: "string" } }, strict: true, allowPositionals: true });
  } catch (cause) {
    return err(cause instanceof Error ? cause.message : String(cause));
  }

  const [text, ...rest] = parsed.positionals;

  if (text === undefined || rest.length > 0) {
    return err("rerun takes one task id");
  }

  const taskId = TaskId.parse(text);

  if (!taskId.ok) {
    return err(`${JSON.stringify(text)} is not a task id: ${taskId.error.detail}`);
  }

  const reason = parsed.values.reason ?? DEFAULT_RERUN_REASON;

  if (reason.length === 0 || reason.length > RERUN_REASON_MAX_LENGTH) {
    return err(`--reason must have 1 to ${String(RERUN_REASON_MAX_LENGTH)} characters`);
  }

  return ok({ sourceTaskId: taskId.value, reason });
}
