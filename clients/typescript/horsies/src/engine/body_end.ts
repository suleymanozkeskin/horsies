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

import { FAILED_OUTCOME_KINDS, MAYBE_OUTCOME_KINDS, declaredErrorOf, kindOfMadeOutcome } from "../api/outcomes.ts";
import type { OutcomeLedger, UnlookedOutcome } from "../api/outcomes.ts";
import { HorsiesDefect } from "../defect.ts";
import { thrownText } from "../thrown-facts.ts";
import { MAX_STORED_JSON_DEPTH } from "./json_text.ts";
import { isInstant } from "./value_kinds.ts";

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
    "kind" in value &&
    "retry" in value &&
    "subject" in value &&
    "code" in value
  );
}

interface ReturnedFailedOutcomeInfo {
  readonly kind: string;
  readonly call: string;
  readonly reasonCode: string;
  readonly reason: Record<string, unknown> | undefined;
  readonly declaredError: boolean;
}

/** The failed outcome that `result` is, or `undefined` when `result` is not the failed outcome of a call. A returned
 * declared error of a call is one; it is marked as looked at in `ledger` (it is the answer of the body). */
function returnedFailedOutcome(result: unknown, ledger: OutcomeLedger | undefined): ReturnedFailedOutcomeInfo | undefined {
  if (typeof result !== "object" || result === null) {
    return undefined;
  }

  const declared = declaredErrorOf(result);

  if (declared !== undefined) {
    ledger?.looked(result);
    const call = declared.subject.split(" ")[0] ?? declared.subject;

    return { kind: declared.code, call, reasonCode: declared.code, reason: undefined, declaredError: true };
  }

  // SAFETY: the value is a non-null object, checked first; its members are read as unknown and tested one by one.
  const record = result as Record<string, unknown>;
  const kind = record["kind"];

  if (typeof kind !== "string" || !FAILED_OUTCOME_KINDS.has(kind)) {
    return undefined;
  }

  // The reason of a failed outcome: `reason`, or the error of an `Err` (an `Err` whose error is not a reason of horsies
  // ends the body with a declared error). Every outcome that a call gives carries a reason with a string code, so a
  // value without one is not the failed outcome of a call: the body returned a value that is not a task result.
  const rawReason = kind === "ERR" ? record["error"] : record["reason"];

  if (!isReason(rawReason)) {
    return undefined;
  }

  // SAFETY: `isReason` checked that the reason is a non-null object with its members; `code` is read and tested.
  const reason = rawReason as Record<string, unknown>;
  const reasonCode = reason["code"];

  if (typeof reasonCode !== "string") {
    return undefined;
  }

  // The call is the one that made the outcome in this body (the Python client's `call_of`); an outcome that no call of
  // this body made is named by its kind, as the Python client names it by its class.
  return { kind, call: ledger?.callOf(result) ?? kind, reasonCode, reason, declaredError: false };
}

/** Marks the error of a returned `Err` as looked at: it is the answer of the body. */
function markReturnedErrorAsLooked(result: unknown, ledger: OutcomeLedger): void {
  if (typeof result !== "object" || result === null || kindOfMadeOutcome(result) !== "ERR" || !("error" in result)) {
    return;
  }

  if (typeof result.error === "object" && result.error !== null) {
    ledger.looked(result.error);
  }
}

/** Judges a finished body. Reads `kind` of `result` first (it marks that outcome as looked at), then the outcomes
 * that nobody looked at. Pure apart from that. */
export function judgeBodyEnd(result: unknown, ledger: OutcomeLedger): BodyEndVerdict {
  const returned = returnedFailedOutcome(result, ledger);
  markReturnedErrorAsLooked(result, ledger);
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
  return thrownText(thrown);
}

function reasonExtraDataText(reason: Record<string, unknown>): string | null {
  if (reason["kind"] === "END_JOIN_NOT_MET") {
    const rawNotCompleted = reason["notCompleted"] ?? reason["not_completed_node_ids"];
    const notCompleted = Array.isArray(rawNotCompleted) ? rawNotCompleted.map(String) : [];
    const total = typeof reason["total"] === "number" ? reason["total"] : typeof reason["total_not_completed"] === "number" ? reason["total_not_completed"] : 0;

    return JSON.stringify({ not_completed_node_ids: notCompleted, total_not_completed: total });
  }

  if (reason["kind"] === "NODE_SKIPPED") {
    return JSON.stringify({ node: String(reason["node"] ?? "") });
  }

  if (reason["kind"] === "CHILD_STEP_KEPT_RUNNING") {
    const child = reason["child"];
    const parentEndedAt = reason["parentEndedAt"];

    return JSON.stringify({
      child: child === undefined || child === null ? null : String(child),
      parent_ended_at_micros: isInstant(parentEndedAt) ? Number(parentEndedAt.epochMicroseconds) : null,
    });
  }

  return null;
}

function endedAtMicros(reason: Record<string, unknown>): number | null {
  const ended = reason["endedAt"];

  return isInstant(ended) ? Number(ended.epochMicroseconds) : null;
}

function isObject(value: unknown): value is Record<string, unknown> {
  return typeof value === "object" && value !== null && !Array.isArray(value);
}

/** The envelope of the outcome that a body returned, as the core stores it with `FAILED_OUTCOME_RETURNED`. */
export function returnedOutcomeEnvelope(cause: unknown, depth = 1, seen: Set<object> = new Set()): Record<string, unknown> {
  if (!isObject(cause)) {
    throw new HorsiesDefect("body_end", "the returned failed outcome has no typed cause object");
  }

  if (depth > MAX_STORED_JSON_DEPTH) {
    throw new HorsiesDefect(
      "body_end",
      `the returned failed outcome cause nests deeper than ${MAX_STORED_JSON_DEPTH} levels`,
    );
  }

  if (seen.has(cause)) {
    throw new HorsiesDefect("body_end", "the returned failed outcome cause is cyclic");
  }

  seen.add(cause);
  const kind = cause["kind"];
  const rawDetail = cause["detail"];
  const detail = typeof rawDetail === "string" ? rawDetail : null;

  if (kind === "DECLARED_ERROR") {
    const code = cause["code"];
    const data = cause["data"];

    if (typeof code !== "string" || !isObject(data) || typeof data["text"] !== "string") {
      throw new HorsiesDefect("body_end", "the declared error cause has no code or encoded data");
    }

    return {
      v: 1,
      kind: "DECLARED_ERROR",
      outcome: "ReturnedDeclaredError",
      code,
      message: null,
      data_text: data["text"],
      ended_at_micros: null,
      cause: null,
    };
  }

  if (kind === "FAILED_OUTCOME") {
    const code = cause["code"];

    if (typeof code !== "string") {
      throw new HorsiesDefect("body_end", "the failed outcome cause has no reason code");
    }

    return {
      v: 1,
      kind: "FAILED_OUTCOME",
      outcome: "FailedOutcome",
      code,
      message: detail,
      data_text: null,
      ended_at_micros: null,
      cause: null,
    };
  }

  if (kind === "FAILED_OUTCOME_RETURNED") {
    return {
      v: 1,
      kind: "FAILED_OUTCOME",
      outcome: "FailedOutcomeWithCause",
      code: "FAILED_OUTCOME_RETURNED",
      message: detail,
      data_text: null,
      ended_at_micros: null,
      cause: returnedOutcomeEnvelope(cause["cause"], depth + 1, seen),
    };
  }

  throw new HorsiesDefect("body_end", "the returned failed outcome cause has an unknown kind");
}

function declaredErrorDataText(result: object): string {
  const fields: Record<string, unknown> = {};

  for (const [key, value] of Object.entries(result)) {
    if (key !== "kind" && value !== undefined) {
      fields[key] = value;
    }
  }

  try {
    return JSON.stringify(fields);
  } catch (error) {
    throw new HorsiesDefect("body_end", `the declared error cause data cannot be encoded as JSON: ${String(error)}`);
  }
}

/** The canonical error data of a failed outcome that a body returned, or `null` for any other value. */
export function encodeReturnedFailedOutcomeCause(result: unknown): Uint8Array | null {
  const info = returnedFailedOutcome(result, undefined);

  if (info === undefined) {
    return null;
  }

  if (info.declaredError) {
    if (!isObject(result)) {
      throw new HorsiesDefect("body_end", "the declared error cause is not an object");
    }

    const envelope = {
      v: 1,
      kind: "DECLARED_ERROR",
      outcome: "ReturnedDeclaredError",
      code: info.reasonCode,
      message: null,
      data_text: declaredErrorDataText(result),
      ended_at_micros: null,
      cause: null,
    };

    return new TextEncoder().encode(JSON.stringify(envelope));
  }

  if (info.reason === undefined) {
    return null;
  }

  const reason = info.reason;
  const rawDetail = reason["detail"];
  const detail = typeof rawDetail === "string" ? rawDetail : null;

  const envelope = {
    v: 1,
    kind: "FAILED_OUTCOME",
    outcome: info.kind,
    code: info.reasonCode,
    message: detail,
    data_text: reasonExtraDataText(reason),
    ended_at_micros: endedAtMicros(reason),
    cause: info.reasonCode === "FAILED_OUTCOME_RETURNED" ? returnedOutcomeEnvelope(reason["cause"]) : null,
  };

  return new TextEncoder().encode(JSON.stringify(envelope));
}
