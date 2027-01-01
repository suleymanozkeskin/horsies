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
import { STORED_VALUE_MAXIMUM } from "../_catalog/defaults.ts";
import { PerennialDefect } from "../defect.ts";
import { thrownText } from "../thrown-facts.ts";
import { UTF8_ENCODER } from "./ids.ts";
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

  // The reason of a failed outcome: `reason`, or the error of an `Err` (an `Err` whose error is not a reason of Perennial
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
  | {
    /** The data of the returned outcome is above the size that the core stores, so it is not sent. */
    readonly kind: "RETURNED_CAUSE_ABOVE_STORED_MAXIMUM";
    readonly call: string;
    readonly outcome: string;
    readonly reasonCode: string;
  }
  | { readonly kind: "UNHANDLED_MAYBE_OUTCOME"; readonly call: string; readonly outcome: string }
  | { readonly kind: "UNHANDLED_FAILED_OUTCOME"; readonly call: string; readonly outcome: string }
  | {
    readonly kind: "FAILED_OUTCOME_RETURNED";
    readonly call: string;
    readonly outcome: string;
    readonly reasonCode: string;
    /** Absent: the returned outcome has no reason to store. */
    readonly errorData?: Uint8Array;
  };

/** The bridge answer of an outcome that the body never looked at. Pure. */
export function bodyOutcomeEndAnswer(
  verdict: Exclude<BodyEndVerdict, { readonly kind: "CLEAN" | "RETURNED_FAILED_OUTCOME" }>,
): BodyOutcomeEndAnswer {
  switch (verdict.kind) {
    case "UNLOOKED_MAYBE_OUTCOME":
      return { kind: "UNHANDLED_MAYBE_OUTCOME", call: verdict.first.subject, outcome: verdict.first.kind };
    case "UNLOOKED_FAILED_OUTCOME":
      return { kind: "UNHANDLED_FAILED_OUTCOME", call: verdict.first.subject, outcome: verdict.first.kind };
  }
}

/** The text of the stored end of a task body, a database step or a stand-in that threw `thrown`: `Name: message` for an
 * `Error` (the `Type: message` of the Python client, so a `PerennialDefect` is named in both), else the text of the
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
    throw new PerennialDefect("body_end", "the returned failed outcome has no typed cause object");
  }

  if (depth > MAX_STORED_JSON_DEPTH) {
    throw new PerennialDefect(
      "body_end",
      `the returned failed outcome cause nests deeper than ${MAX_STORED_JSON_DEPTH} levels`,
    );
  }

  if (seen.has(cause)) {
    throw new PerennialDefect("body_end", "the returned failed outcome cause is cyclic");
  }

  seen.add(cause);
  const kind = cause["kind"];
  const rawDetail = cause["detail"];
  const detail = typeof rawDetail === "string" ? rawDetail : null;

  if (kind === "DECLARED_ERROR") {
    const code = cause["code"];
    const data = cause["data"];

    if (typeof code !== "string" || !isObject(data) || typeof data["text"] !== "string") {
      throw new PerennialDefect("body_end", "the declared error cause has no code or encoded data");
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
      throw new PerennialDefect("body_end", "the failed outcome cause has no reason code");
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

  throw new PerennialDefect("body_end", "the returned failed outcome cause has an unknown kind");
}

/** The JSON text of `value`, or `undefined` when it is longer than the longest string of the runtime. That string is
 * longer than every value that the core stores. The values here are read from stored records, so their depth is bounded
 * and the only `RangeError` is the one of the length. */
function jsonTextInRuntime(value: object): string | undefined {
  try {
    return JSON.stringify(value);
  } catch (error) {
    if (error instanceof RangeError) {
      return undefined;
    }

    throw new PerennialDefect("body_end", `the declared error cause data cannot be encoded as JSON: ${String(error)}`);
  }
}

function declaredErrorDataText(result: object): string | undefined {
  const fields: Record<string, unknown> = {};

  for (const [key, value] of Object.entries(result)) {
    if (key !== "kind" && value !== undefined) {
      fields[key] = value;
    }
  }

  return jsonTextInRuntime(fields);
}

/** The data of a returned failed outcome as the bridge takes it. */
type EncodedReturnedCause =
  | { readonly kind: "GIVEN"; readonly data: Uint8Array }
  | { readonly kind: "NOT_GIVEN" }
  | { readonly kind: "ABOVE_STORED_MAXIMUM" };

/** The bytes of the envelope `envelope`, or that it is above the size that the core stores. */
function encodedEnvelope(envelope: object): EncodedReturnedCause {
  const text = jsonTextInRuntime(envelope);

  // A UTF-16 unit is at least one byte of UTF-8, so a longer text is not encoded.
  if (text === undefined || text.length > STORED_VALUE_MAXIMUM) {
    return { kind: "ABOVE_STORED_MAXIMUM" };
  }

  const data = UTF8_ENCODER.encode(text);

  return data.length > STORED_VALUE_MAXIMUM ? { kind: "ABOVE_STORED_MAXIMUM" } : { kind: "GIVEN", data };
}

/** The canonical error data of a failed outcome that a body returned. */
function encodeReturnedFailedOutcomeCause(result: unknown): EncodedReturnedCause {
  const info = returnedFailedOutcome(result, undefined);

  if (info === undefined) {
    return { kind: "NOT_GIVEN" };
  }

  if (info.declaredError) {
    if (!isObject(result)) {
      throw new PerennialDefect("body_end", "the declared error cause is not an object");
    }

    const dataText = declaredErrorDataText(result);

    // Checked before the envelope is written: `JSON.stringify` of an object that holds a longer text with quotes can end
    // the process with an out-of-memory error, which no `catch` sees.
    if (dataText === undefined || dataText.length > STORED_VALUE_MAXIMUM) {
      return { kind: "ABOVE_STORED_MAXIMUM" };
    }

    return encodedEnvelope({
      v: 1,
      kind: "DECLARED_ERROR",
      outcome: "ReturnedDeclaredError",
      code: info.reasonCode,
      message: null,
      data_text: dataText,
      ended_at_micros: null,
      cause: null,
    });
  }

  if (info.reason === undefined) {
    return { kind: "NOT_GIVEN" };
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

  return encodedEnvelope(envelope);
}

/** The bridge answer of a body that returned the failed outcome `result`, which `verdict` names. The core ends it
 * `FAILED_OUTCOME_RETURNED`, or `RESULT_TOO_LARGE` when the data of the outcome is above the size that it stores. */
export function returnedOutcomeAnswer(
  result: unknown,
  verdict: Extract<BodyEndVerdict, { readonly kind: "RETURNED_FAILED_OUTCOME" }>,
): BodyOutcomeEndAnswer {
  const names = { call: verdict.call, outcome: verdict.outcomeKind, reasonCode: verdict.reasonCode };
  const cause = encodeReturnedFailedOutcomeCause(result);

  switch (cause.kind) {
    case "GIVEN":
      return { kind: "FAILED_OUTCOME_RETURNED", ...names, errorData: cause.data };
    case "NOT_GIVEN":
      return { kind: "FAILED_OUTCOME_RETURNED", ...names };
    case "ABOVE_STORED_MAXIMUM":
      return { kind: "RETURNED_CAUSE_ABOVE_STORED_MAXIMUM", ...names };
  }
}
