import assert from "node:assert/strict";
import { describe, it } from "node:test";

import { HorsiesDefect } from "../../horsies/src/index.ts";
import { decodeStepOutcome, failureMessageText, requireEndedFailure } from "../../horsies/src/v9/context.ts";

const RELEASED_AT_MICROS = 1_765_800_000_000_001;
const CHILD_RUN = "01990000-0000-7000-8000-000000000001";

describe("the facts that the core gives a durable body", () => {
  it("a released step answer decodes to a ChildStepReleased with its child run and its release time", () => {
    const outcome = decodeStepOutcome(
      { kind: "released", childRun: CHILD_RUN, releasedAt: RELEASED_AT_MICROS },
      // SAFETY: a released answer returns before the output schema is read.
      null as never,
      [],
      undefined,
      undefined,
    );

    // SAFETY: the released answer decodes to the ChildStepReleased record; the test reads two of its fields.
    const released = outcome as unknown as { readonly kind: string; readonly releasedAt: Date };

    assert.equal(released.kind, "CHILD_STEP_RELEASED");
    assert.equal(released.releasedAt.getTime(), Math.floor(RELEASED_AT_MICROS / 1000));
  });

  it("a failure with a given message gives its text", () => {
    const failure = requireEndedFailure("task_ended", {
      errorCode: "MY_ERROR",
      message: { kind: "given", text: "it broke" },
    });

    assert.equal(failure.errorCode, "MY_ERROR");
    assert.equal(failureMessageText(failure.message), "it broke");
  });

  it("a failure with a message not given gives the empty public detail", () => {
    const failure = requireEndedFailure("workflow_ended", {
      errorCode: "FAILED_BY_OPERATOR",
      message: { kind: "not_given" },
    });

    assert.equal(failureMessageText(failure.message), "");
  });

  it("a failed run whose fact holds no failure is a defect", () => {
    assert.throws(() => requireEndedFailure("task_ended", null), HorsiesDefect);
  });
});
