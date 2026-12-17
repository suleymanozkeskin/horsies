// The end-of-body rule of API v10: what a body that returned says about the failed outcomes of its calls.
//
// 1. A body that returns the failed outcome of one of its calls ends failed with `FAILED_OUTCOME_RETURNED`.
// 2. Else a Maybe outcome that the body never looked at ends it failed with `UNHANDLED_MAYBE_OUTCOME`. The Maybe wins
//    over a certain failure that nobody looked at: a retry policy may name `UNHANDLED_FAILED_OUTCOME`, and the write
//    of the Maybe may have happened.
// 3. Else a certain failed outcome that the body never looked at ends it failed with `UNHANDLED_FAILED_OUTCOME`.
// 4. Else the body ended as it chose.
// `ignore(outcome)` marks an outcome as looked at.

import { FAILED_OUTCOME_KINDS, MAYBE_OUTCOME_KINDS } from "../api/outcomes.ts";
import type { OutcomeLedger, UnlookedOutcome } from "../api/outcomes.ts";

/** What the end of a body says. */
export type BodyEndVerdict =
  | { readonly kind: "CLEAN" }
  | { readonly kind: "RETURNED_FAILED_OUTCOME"; readonly outcomeKind: string; readonly call: string }
  | { readonly kind: "UNLOOKED_MAYBE_OUTCOME"; readonly first: UnlookedOutcome; readonly count: number }
  | { readonly kind: "UNLOOKED_FAILED_OUTCOME"; readonly first: UnlookedOutcome; readonly count: number };

function isReason(value: unknown): value is { readonly kind: string; readonly subject?: { readonly call?: string } } {
  return (
    typeof value === "object" &&
    value !== null &&
    "retry" in value &&
    "subject" in value &&
    "code" in value &&
    "detail" in value
  );
}

function callOf(outcome: Record<string, unknown>, fallback: string): string {
  const reason = outcome["reason"] ?? outcome["error"];

  if (isReason(reason) && typeof reason.subject?.call === "string") {
    return reason.subject.call;
  }

  return fallback;
}

/** The failed outcome that `result` is, or `undefined` when `result` is not the failed outcome of a call. */
function returnedFailedOutcome(result: unknown): { readonly kind: string; readonly call: string } | undefined {
  if (typeof result !== "object" || result === null) {
    return undefined;
  }

  // SAFETY: the value is a non-null object, checked first; its members are read as unknown and tested one by one.
  const record = result as Record<string, unknown>;
  const kind = record["kind"];

  if (typeof kind !== "string" || !FAILED_OUTCOME_KINDS.has(kind)) {
    return undefined;
  }

  // An `Err` ends the body with a declared error; it is a failed outcome only when its error is a reason of horsies.
  if (kind === "ERR" && !isReason(record["error"])) {
    return undefined;
  }

  return { kind, call: callOf(record, kind) };
}

/** Judges a finished body. Reads `kind` of `result` (it marks that outcome as looked at). Pure apart from that. */
export function judgeBodyEnd(result: unknown, ledger: OutcomeLedger): BodyEndVerdict {
  const returned = returnedFailedOutcome(result);

  if (returned !== undefined) {
    return { kind: "RETURNED_FAILED_OUTCOME", outcomeKind: returned.kind, call: returned.call };
  }

  const unlooked = ledger.unlooked();
  const unlookedMaybes = unlooked.filter((outcome) => MAYBE_OUTCOME_KINDS.has(outcome.kind));
  const firstMaybe = unlookedMaybes[0];

  if (firstMaybe !== undefined) {
    return { kind: "UNLOOKED_MAYBE_OUTCOME", first: firstMaybe, count: unlookedMaybes.length };
  }

  const first = unlooked[0];

  if (first !== undefined) {
    return { kind: "UNLOOKED_FAILED_OUTCOME", first, count: unlooked.length };
  }

  return { kind: "CLEAN" };
}

/** The bridge end of a Maybe outcome that nobody looked at. The core builds the code and the message. */
export function unhandledMaybeOutcomeAnswer(
  verdict: Extract<BodyEndVerdict, { readonly kind: "UNLOOKED_MAYBE_OUTCOME" }>,
): { readonly kind: "UNHANDLED_MAYBE_OUTCOME"; readonly call: string; readonly outcome: string } {
  return { kind: "UNHANDLED_MAYBE_OUTCOME", call: verdict.first.subject, outcome: verdict.first.kind };
}

/** The text of an unhandled answer for a certain failure or a returned failed outcome. The code is the start of the
 * message. A Maybe outcome that nobody looked at is [`unhandledMaybeOutcomeAnswer`], not this text. */
export function failureTextOf(
  verdict: Exclude<BodyEndVerdict, { readonly kind: "CLEAN" | "UNLOOKED_MAYBE_OUTCOME" }>,
): string {
  switch (verdict.kind) {
    case "RETURNED_FAILED_OUTCOME":
      return `FAILED_OUTCOME_RETURNED: the body returned ${verdict.outcomeKind} of ${verdict.call}`;
    case "UNLOOKED_FAILED_OUTCOME":
      return `UNHANDLED_FAILED_OUTCOME: ${verdict.first.kind} of ${verdict.first.subject} was never looked at (${verdict.count} in all)`;
  }
}
