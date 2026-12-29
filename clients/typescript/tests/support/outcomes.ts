import assert from "node:assert/strict";

import { FAILED_OUTCOME_KINDS } from "../../perennial/src/api/outcomes.ts";
import type { Quarantine } from "../../perennial/src/api/types.ts";

/** Kinds whose `value` is the payload of the call. */
type ValueKind = "OK" | "COMPLETED" | "FOUND" | "SEEN" | "PUBLISHED" | "REPLIED";
/** Outcome kinds that are not a success of the call. */

type NotSuccessKind =
  | "ERR"
  | `NOT_${string}`
  | `MAYBE_${string}`
  | "STILL_OPEN"
  | "KEY_CONFLICT"
  | "NO_CHANGE_YET"
  | "NO_MORE_VALUES"
  | "NO_NEW_VALUE_YET"
  | "NO_OUTPUT_YET"
  | "REPLY_NOT_COMING"
  | "NO_RUN_FOR_KEY"
  | "SUBJECT_NOT_ENDED"
  | "SCHEDULE_ALREADY_CREATED"
  | "SCHEDULE_NAME_TAKEN"
  | "READER_ALREADY_REGISTERED"
  | "FEED_EMPTY"
  | "OUTPUT_CUT"
  | "OUTPUT_DONE"
  | "ALREADY_FIRED";

const NOT_SUCCESS_KINDS: ReadonlySet<string> = new Set([
  ...FAILED_OUTCOME_KINDS,
  "STILL_OPEN",
  "KEY_CONFLICT",
  "NO_CHANGE_YET",
  "NO_MORE_VALUES",
  "NO_NEW_VALUE_YET",
  "NO_OUTPUT_YET",
  "REPLY_NOT_COMING",
  "NO_RUN_FOR_KEY",
  "SUBJECT_NOT_ENDED",
  "SCHEDULE_ALREADY_CREATED",
  "SCHEDULE_NAME_TAKEN",
  "READER_ALREADY_REGISTERED",
  "FEED_EMPTY",
  "OUTPUT_CUT",
  "OUTPUT_DONE",
  "ALREADY_FIRED",
]);

const VALUE_KINDS: ReadonlySet<string> = new Set(["OK", "COMPLETED", "FOUND", "SEEN", "PUBLISHED", "REPLIED"]);

/** What `assertOk` gives for the outcome `O`: the payload of a value kind, else the outcome of a success kind. */
export type Unwrapped<O extends { readonly kind: string }> = O extends { readonly kind: NotSuccessKind }
  ? never
  : O extends { readonly kind: ValueKind; readonly value: infer V }
    ? V
    : O;

/**
 * Asserts that the call succeeded and gives its payload: `value` of `OK`, `COMPLETED`, `FOUND`, ...; the outcome itself
 * of a fact such as `SENT`. A failure outcome fails the assertion with its text.
 */
export function assertOk<O extends { readonly kind: string }>(outcome: O): Unwrapped<O> {
  if (NOT_SUCCESS_KINDS.has(outcome.kind)) {
    assert.fail(`expected a success, got ${JSON.stringify(outcome)}`);
  }

  // SAFETY: the type `Unwrapped` mirrors this branch.
  return (VALUE_KINDS.has(outcome.kind) ? (outcome as unknown as { value: unknown }).value : outcome) as Unwrapped<O>;
}

/** Asserts that a wait got an answer of its member, not `TIME_REACHED`, and narrows the type to that answer. */
export function assertCame<O extends object>(answer: O): Exclude<O, { readonly kind: "TIME_REACHED" }> {
  if ("kind" in answer && answer.kind === "TIME_REACHED") {
    assert.fail(`the wait reached its time: ${JSON.stringify(answer)}`);
  }

  // SAFETY: the assertion above refused `TIME_REACHED`.
  return answer as Exclude<O, { readonly kind: "TIME_REACHED" }>;
}

/** Asserts the kind of `outcome` and narrows it to that kind. */
export function assertKind<O extends { readonly kind: string }, K extends O["kind"]>(
  outcome: O,
  kind: K,
): Extract<O, { readonly kind: K }> {
  if (outcome.kind !== kind) {
    assert.fail(`expected ${kind}, got ${JSON.stringify(outcome)}`);
  }

  // SAFETY: the assertion above checked the kind.
  return outcome as Extract<O, { readonly kind: K }>;
}

/** The quarantine of a run summary or state row, or `undefined` when the run is not quarantined. */
export function quarantineOf(
  row: { readonly state: { readonly kind: string; readonly quarantine?: Quarantine } } | undefined,
): Quarantine | undefined {
  if (row === undefined) {
    return undefined;
  }

  return row.state.kind === "QUARANTINED" || row.state.kind === "QUARANTINED_WHILE_PAUSED" ? row.state.quarantine : undefined;
}

/** The quarantine of a row that must be quarantined; fails the test when it is not. */
export function requireQuarantine(
  row: { readonly state: { readonly kind: string; readonly quarantine?: Quarantine } } | undefined,
): Quarantine {
  const quarantine = quarantineOf(row);

  assert.ok(quarantine !== undefined, "the run is quarantined");

  return quarantine;
}

/** Asserts that `outcome` is a success and drops its value: for a call that the test makes only for its effect. */
export function assertDone(outcome: { readonly kind: string }): void {
  assertOk(outcome);
}

/** The state of a run as the code that it has in the model: `WAITING`, `ACTIVE`, `PAUSED`, `ENDED`, ... */
export function stateCodeText(status: { readonly kind: string; readonly code?: string }): string {
  return status.kind === "OPEN" || status.kind === "QUARANTINED" ? (status.code ?? status.kind) : status.kind;
}
