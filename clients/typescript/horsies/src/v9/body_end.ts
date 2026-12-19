// The end-of-body rule of API v10: what a body that returned says about the failed outcomes of its calls. The order is
// the order of the Python client (`judge_body_end`), so one program ends the same way in both.
//
// 1. A Maybe outcome that the body never looked at ends it failed with `UNHANDLED_MAYBE_OUTCOME`. The Maybe wins over
//    every other end: no retry takes this end, and the write of the Maybe may have happened.
// 2. Else a certain failed outcome that the body never looked at ends it failed with `UNHANDLED_FAILED_OUTCOME`.
// 3. Else a body that returns the failed outcome of one of its calls ends failed with `FAILED_OUTCOME_RETURNED` (the
//    returned outcome counts as looked at: it is the answer of the body).
// 4. Else the body ended as it chose.
// `ignore(outcome)` marks an outcome as looked at. The core builds the code and the message of each failed end from
// the names that the bridge answer carries (`BodyOutcomeEndAnswer`).

import { FAILED_OUTCOME_KINDS, MAYBE_OUTCOME_KINDS } from "../api/outcomes.ts";
import type { OutcomeLedger, UnlookedOutcome } from "../api/outcomes.ts";
import { HorsiesDefect } from "../defect.ts";

/** What the end of a body says. */
export type BodyEndVerdict =
  | { readonly kind: "CLEAN" }
  | {
    readonly kind: "RETURNED_FAILED_OUTCOME";
    readonly outcomeKind: string;
    readonly call: string;
    readonly reasonCode: string;
  }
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


/** The code of the reason of a failed outcome: `reason.code`, or `error.code` of an `Err` whose error is a reason of
 * horsies. Every failed outcome kind carries a reason, so a failed outcome without one is a defect of the client. */
function reasonCodeOf(outcome: Record<string, unknown>, kind: string): string {
  const reason = kind === "ERR" ? outcome["error"] : outcome["reason"];

  if (typeof reason === "object" && reason !== null) {
    // SAFETY: the reason is a non-null object, checked first; its `code` is read as unknown and tested.
    const code = (reason as Record<string, unknown>)["code"];

    if (typeof code === "string") {
      return code;
    }
  }

  throw new HorsiesDefect("judgeBodyEnd", `the returned failed outcome ${kind} carries no reason code`);
}

/** The failed outcome that `result` is, or `undefined` when `result` is not the failed outcome of a call. */
function returnedFailedOutcome(
  result: unknown,
  ledger: OutcomeLedger,
): { readonly kind: string; readonly call: string; readonly reasonCode: string } | undefined {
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

  // The call is the one that made the outcome in this body (the Python client's `call_of`); an outcome that no call of
  // this body made is named by its kind, as the Python client names it by its class.
  return { kind, call: ledger.callOf(result) ?? kind, reasonCode: reasonCodeOf(record, kind) };
}

/** Judges a finished body. Reads `kind` of `result` first (it marks that outcome as looked at), then the outcomes
 * that nobody looked at. Pure apart from that. */
export function judgeBodyEnd(result: unknown, ledger: OutcomeLedger): BodyEndVerdict {
  const returned = returnedFailedOutcome(result, ledger);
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

  if (returned !== undefined) {
    return {
      kind: "RETURNED_FAILED_OUTCOME",
      outcomeKind: returned.kind,
      call: returned.call,
      reasonCode: returned.reasonCode,
    };
  }

  return { kind: "CLEAN" };
}

/** The bridge answer of a failed end of a body. The core builds the code and the message from these names, so the
 * three clients end the same way. */
export type BodyOutcomeEndAnswer =
  | { readonly kind: "UNHANDLED_MAYBE_OUTCOME"; readonly call: string; readonly outcome: string }
  | { readonly kind: "UNHANDLED_FAILED_OUTCOME"; readonly call: string; readonly outcome: string }
  | {
    readonly kind: "FAILED_OUTCOME_RETURNED";
    readonly call: string;
    readonly outcome: string;
    readonly reasonCode: string;
  };

/** The bridge answer of a verdict that ends the body failed. Pure. */
export function bodyOutcomeEndAnswer(
  verdict: Exclude<BodyEndVerdict, { readonly kind: "CLEAN" }>,
): BodyOutcomeEndAnswer {
  switch (verdict.kind) {
    case "UNLOOKED_MAYBE_OUTCOME":
      return { kind: "UNHANDLED_MAYBE_OUTCOME", call: verdict.first.subject, outcome: verdict.first.kind };
    case "UNLOOKED_FAILED_OUTCOME":
      return { kind: "UNHANDLED_FAILED_OUTCOME", call: verdict.first.subject, outcome: verdict.first.kind };
    case "RETURNED_FAILED_OUTCOME":
      return {
        kind: "FAILED_OUTCOME_RETURNED",
        call: verdict.call,
        outcome: verdict.outcomeKind,
        reasonCode: verdict.reasonCode,
      };
  }
}

/** The text of the stored end of a task body, a database step or a stand-in that threw `thrown`: `Name: message` for an
 * `Error` (the `Type: message` of the Python client, so a `HorsiesDefect` is named in both), else the text of the
 * thrown value. Pure. */
export function thrownEndText(thrown: unknown): string {
  return thrown instanceof Error ? `${thrown.name}: ${thrown.message}` : String(thrown);
}
