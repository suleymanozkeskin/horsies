// A user's switch statements over the kinds of a read refusal. Each line that ends with an `expect` comment gets the
// report of that rule and message id; no other line gets a report (tests/typescript-7-project.test.ts).

import type { ReadRefusal } from "horsies";

/** A switch that misses the kinds of `ReadRefusal` other than `TRANSIENT_ERROR` and `RUN_NOT_FOUND`. */
export function retryableOf(error: ReadRefusal): boolean {
  switch (error.kind) { // expect: @typescript-eslint/switch-exhaustiveness-check switchIsNotExhaustive
    case "TRANSIENT_ERROR":
      return true;
    case "RUN_NOT_FOUND":
      return false;
    default:
      return false;
  }
}

/** A switch with a case for each kind of `ReadRefusal`, and a `never` check. */
export function readRefusalText(error: ReadRefusal): string {
  switch (error.kind) {
    case "RUN_NOT_FOUND":
      return `no run: ${error.detail}`;
    case "RUN_DROPPED_BY_RETENTION":
      return `dropped by retention: ${error.detail}`;
    case "RUN_NOT_FOUND_MAY_STILL_COMMIT":
      return `may still commit: ${error.detail}`;
    case "RUN_OF_ANOTHER_DEFINITION":
      return `wrong definition: ${error.found.name}`;
    case "INVALID_CALL":
      return `invalid call on ${error.field}: ${error.detail}`;
    case "DEPLOY_ERROR":
      return `deploy error ${error.code}: ${error.detail}`;
    case "TRANSIENT_ERROR":
      return `transient error ${error.code}: ${error.detail}`;
    default: {
      const unreachable: never = error;

      return unreachable;
    }
  }
}
