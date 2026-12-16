import assert from "node:assert/strict";

import { FAILED_OUTCOME_KINDS } from "../../horsies/src/api/outcomes.ts";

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
  | "NO_NEW_VALUE_YET"
  | "NO_OUTPUT_YET"
  | "REPLY_NOT_COMING";

const NOT_SUCCESS_KINDS: ReadonlySet<string> = new Set([
  ...FAILED_OUTCOME_KINDS,
  "STILL_OPEN",
  "KEY_CONFLICT",
  "NO_CHANGE_YET",
  "NO_NEW_VALUE_YET",
  "NO_OUTPUT_YET",
  "REPLY_NOT_COMING",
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
  assert.equal(NOT_SUCCESS_KINDS.has(outcome.kind), false, `expected a success, got ${JSON.stringify(outcome)}`);

  // SAFETY: the type `Unwrapped` mirrors this branch.
  return (VALUE_KINDS.has(outcome.kind) ? (outcome as unknown as { value: unknown }).value : outcome) as Unwrapped<O>;
}
