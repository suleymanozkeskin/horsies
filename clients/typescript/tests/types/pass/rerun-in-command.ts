// A rerun in the caller's transaction answers `Queued` with a rerun command id; `app.commandResult` of that id gives the
// rerun answers, and an exhaustive switch over them names each kind.

import type { CallerTransaction, Horsies, RerunApplied, RerunCommand, RerunEnqueuePolicy, RerunRefused } from "../../../horsies/src/index.ts";

declare const app: Horsies;
declare const transaction: CallerTransaction;
declare const command: RerunCommand;
declare const policy: RerunEnqueuePolicy;

function appliedLine(applied: RerunApplied): string {
  switch (applied.kind) {
    case "enqueued":
      return applied.newTaskId;
    case "keyReplay":
      return applied.existingTaskId;
    default: {
      const unexpected: never = applied;

      return unexpected;
    }
  }
}

function refusedLine(refused: RerunRefused): string {
  switch (refused.kind) {
    case "sourceLive":
    case "sourceAbsent":
    case "sourceCorrupt":
    case "notEligible":
    case "inputUnavailable":
    case "inputCorrupt":
    case "keyConflict":
    case "retentionClassNotRegistered":
      return refused.kind;
    default: {
      const unexpected: never = refused;

      return unexpected;
    }
  }
}

export async function rerunAndRead(): Promise<string> {
  const queued = await app.rerunTaskIn({ transaction, database: "core" }, command, policy);

  if (!queued.ok) {
    return queued.error.kind === "refused" ? refusedLine(queued.error.refusal) : queued.error.code;
  }

  const answer = await app.commandResult(queued.value.commandId);

  if (!answer.ok) {
    return answer.error.kind;
  }

  switch (answer.value.kind) {
    case "commandApplied":
      return appliedLine(answer.value.answer);
    case "commandRefused":
      return refusedLine(answer.value.refusal);
    case "commandPending":
    case "commandNotRecorded":
      return answer.value.kind;
    default: {
      const unexpected: never = answer.value;

      return unexpected;
    }
  }
}
