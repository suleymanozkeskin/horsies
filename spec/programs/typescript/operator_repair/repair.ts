// Operator repair commands with exhaustive outcome matching and single lost-reply repair.

import type { DurableRunRef, EncodedError, EncodedValue, Perennial, QuarantineId, Reason } from "perennial-engine";

/** A run that the operator tool read from a list: it has an id and no definition, so its values stay encoded. */
export type OperatorRunRef = DurableRunRef<EncodedValue, EncodedValue, EncodedError>;

function refusal(what: string, reason: Reason): string {
  return `${what} (${reason.code}, retry=${reason.retry}): ${reason.detail}`;
}

/** Unblocks one quarantined run. A lost reply is repaired once: a command sets a state, so the same command again
 * is safe. */
export async function unblockRun(
  app: Perennial,
  ref: OperatorRunRef,
  quarantine: QuarantineId,
  operatorReason: string,
): Promise<string> {
  const unblock = () => app.unblock(ref, { quarantine, reason: operatorReason });
  const first = await unblock();
  const lostReply = first.kind === "MAYBE_APPLIED";
  const result = lostReply ? await unblock() : first;
  const origin = lostReply ? " after a lost reply" : "";
  switch (result.kind) {
    case "APPLIED":
      return `unblocked${origin} at ${result.appliedAt}`;
    case "ALREADY_IN_TARGET_STATE":
      return `already in the unblocked state${origin}`;
    case "NOT_APPLIED":
      return refusal(`unblock refused${origin}`, result.reason);
    case "MAYBE_APPLIED":
      return refusal("unblock reply lost again", result.reason);
    default:
      return result satisfies never;
  }
}

/** Moves one quarantined run to another registered version. A lost reply is repaired once, by the same command
 * again. */
export async function moveRunToVersion(
  app: Perennial,
  ref: OperatorRunRef,
  version: number,
  operatorReason: string,
): Promise<string> {
  const move = () => app.moveToVersion(ref, { version, reason: operatorReason });
  const first = await move();
  const lostReply = first.kind === "MAYBE_APPLIED";
  const result = lostReply ? await move() : first;
  const origin = lostReply ? " after a lost reply" : "";
  switch (result.kind) {
    case "VERSION_MOVE_RECORDED":
      return `moved to version ${result.version}${origin}`;
    case "NOT_APPLIED":
      return refusal(`version move refused${origin}`, result.reason);
    case "MAYBE_APPLIED":
      return refusal("version move reply lost again", result.reason);
    default:
      return result satisfies never;
  }
}
