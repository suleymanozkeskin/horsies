// The end of an attempt that Perennial ended: who recorded the end (`endedBy`) is a fact of the core. A missing value is
// a defect of the core fact, as in the Python client (`_attempt_ended_by` in `core/wire_reads.py`); the client never
// reads it as `WORKER`.

import assert from "node:assert/strict";
import { describe, it } from "node:test";

import type { ReadAttemptsAnsAttemptsItem } from "../../perennial/src/_catalog/wire_ops.ts";
import { decodeAttemptEnd } from "../../perennial/src/engine/app.ts";
import { PerennialDefect } from "../../perennial/src/engine/results.ts";

const ENDED_AT_US = 1_800_000_000_000_000;

function endedByEngine(endedBy: ReadAttemptsAnsAttemptsItem["endedBy"]): ReadAttemptsAnsAttemptsItem {
  return {
    attempt: 1,
    status: { kind: "final", end: "FAILED" },
    claims: 1,
    workerId: 1,
    claimedAt: ENDED_AT_US - 2_000_000,
    beganAt: ENDED_AT_US - 1_000_000,
    endedAt: ENDED_AT_US,
    retryDueAt: null,
    endedBy,
    endedHow: "TASK_TIMEOUT",
    exitKind: null,
    exitValue: null,
    cause: { kind: "built_in", code: "TASK_TIMEOUT" },
    errorCode: null,
    errorMessage: null,
    errorData: null,
  };
}

describe("the cause of a stopped attempt", () => {
  it("is the cancel cause of the core; a stop request without one is a defect", () => {
    const stopped = { ...endedByEngine("WORKER"), cause: { kind: "stopped_at_stop_request" } as const };

    assert.throws(
      () => decodeAttemptEnd(stopped),
      (error: unknown) => error instanceof PerennialDefect && /never as a stop request/u.test(error.message),
    );
  });
});

describe("the recorder of the end of an attempt that Perennial ended", () => {
  it("reads WORKER and RECOVERY as they are", () => {
    const endedByOf = (item: ReadAttemptsAnsAttemptsItem): string | undefined => {
      const end = decodeAttemptEnd(item);

      return end.ok && end.value.kind === "ATTEMPT_ENDED_BY_ENGINE" ? end.value.endedBy : undefined;
    };

    assert.equal(endedByOf(endedByEngine("WORKER")), "WORKER");
    assert.equal(endedByOf(endedByEngine("RECOVERY")), "RECOVERY");
  });

  it("refuses a missing value as a defect and never reads it as WORKER", () => {
    assert.throws(
      () => decodeAttemptEnd(endedByEngine(null)),
      (error: unknown) => error instanceof PerennialDefect && /core fact missing: an ended attempt has no endedBy/u.test(error.message),
    );
  });

  it("refuses a value that is neither WORKER nor RECOVERY as a defect", () => {
    const broken = endedByEngine("MOON" as unknown as "WORKER");

    assert.throws(
      () => decodeAttemptEnd(broken),
      (error: unknown) => error instanceof PerennialDefect && /core fact broken: the endedBy of an ended attempt is "MOON"/u.test(error.message),
    );
  });
});
