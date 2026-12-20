// The end-of-body rule of API v10: what a body that returned says about the failed outcomes of its calls.
//
// 1. A body that returns the failed outcome of one of its calls ends failed with `FAILED_OUTCOME_RETURNED`.
// 2. Else a Maybe outcome that the body never looked at ends it failed with `UNHANDLED_MAYBE_OUTCOME`. The Maybe wins
//    over a certain failure that nobody looked at: a retry policy may name `UNHANDLED_FAILED_OUTCOME`, and the write
//    of the Maybe may have happened.
// 3. Else a certain failed outcome that the body never looked at ends it failed with `UNHANDLED_FAILED_OUTCOME`.
// 4. Else the body ended as it chose.
// `ignore(outcome)` marks an outcome as looked at.

import { FAILED_OUTCOME_KINDS, MAYBE_OUTCOME_KINDS, declaredErrorOf } from "../api/outcomes.ts";
import { MAX_STORED_JSON_DEPTH } from "./json_text.ts";
import { HorsiesDefect } from "./results.ts";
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
    "kind" in value &&
    "retry" in value &&
    "subject" in value &&
    "code" in value
  );
}

function callOf(outcome: Record<string, unknown>, fallback: string): string {
  const reason = outcome["reason"] ?? outcome["error"];

  if (isReason(reason) && typeof reason.subject?.call === "string") {
    return reason.subject.call;
  }

  return fallback;
}

interface ReturnedFailedOutcomeInfo {
  readonly kind: string;
  readonly call: string;
  readonly reasonCode: string;
  readonly reason: Record<string, unknown> | undefined;
  readonly declaredError: boolean;
}

/** The failed outcome that `result` is, or `undefined` when `result` is not the failed outcome of a call. */
function returnedFailedOutcome(result: unknown): ReturnedFailedOutcomeInfo | undefined {
  if (typeof result !== "object" || result === null) {
    return undefined;
  }

  const declared = declaredErrorOf(result);

  if (declared !== undefined) {
    const call = declared.subject.split(" ")[0] ?? declared.subject;

    return { kind: declared.code, call, reasonCode: declared.code, reason: undefined, declaredError: true };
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

  const rawReason = kind === "ERR" ? record["error"] : record["reason"];

  if (!isReason(rawReason)) {
    return undefined;
  }

  // SAFETY: isReason checked that rawReason is an object with reason members and string keys.
  const reason = rawReason as Record<string, unknown>;
  const rawCode = reason["code"];
  const reasonCode = typeof rawCode === "string" && rawCode.length > 0 ? rawCode : kind;

  return { kind, call: callOf(record, kind), reasonCode, reason, declaredError: false };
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

/** The reason code of a returned failed outcome, or `null` when `result` is not one. */
export function returnedFailedOutcomeReasonCode(result: unknown): string | null {
  return returnedFailedOutcome(result)?.reasonCode ?? null;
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

  if (reason["kind"] === "CHILD_STEP_RELEASED") {
    const child = reason["child"];
    const released = reason["releasedAt"];

    return JSON.stringify({
      child: child === undefined || child === null ? null : String(child),
      released_at_micros: released instanceof Date ? Math.trunc(released.getTime() * 1000) : null,
    });
  }

  return null;
}

function endedAtMicros(reason: Record<string, unknown>): number | null {
  const ended = reason["endedAt"];

  return ended instanceof Date ? Math.trunc(ended.getTime() * 1000) : null;
}

function isObject(value: unknown): value is Record<string, unknown> {
  return typeof value === "object" && value !== null && !Array.isArray(value);
}

function returnedOutcomeEnvelope(cause: unknown, depth = 1, seen: Set<object> = new Set()): Record<string, unknown> {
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
    if (key !== "kind" && key !== "ok" && value !== undefined) {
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
  const info = returnedFailedOutcome(result);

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
