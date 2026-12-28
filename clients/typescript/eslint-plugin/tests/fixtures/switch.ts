// A user's switch statements over the kinds of a send outcome. Each line that ends with an `expect` comment gets the
// report of that rule and message id; no other line gets a report (tests/typescript-7-project.test.ts).

import type { SendOutcome } from "perennial-engine/sets";

/** A switch that misses the kinds of `SendOutcome` other than `SENT` and `NOT_SENT`. */
export function sentOf(outcome: SendOutcome): boolean {
  switch (outcome.kind) { // expect: @typescript-eslint/switch-exhaustiveness-check switchIsNotExhaustive
    case "SENT":
      return true;
    case "NOT_SENT":
      return false;
    default:
      return false; // expect: perennial/no-default-value-on-closed-union defaultReturnsValue
  }
}

/** A switch with a case for each kind of `SendOutcome`, and a `never` check. */
export function sendText(outcome: SendOutcome): string {
  switch (outcome.kind) {
    case "SENT":
      return "sent";
    case "NOT_SENT":
      return `not sent: ${outcome.reason.detail}`;
    case "MAYBE_SENT":
      return `maybe sent: ${outcome.reason.retry}`;
    default: {
      const unreachable: never = outcome;

      return unreachable;
    }
  }
}
