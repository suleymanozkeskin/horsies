import assert from "node:assert/strict";
import { describe, it } from "node:test";

import { defineDurableFunction, Duration, h, PerennialDefect, Queue, Retention, RunDeadline } from "../../perennial/src/index.ts";
import {
  createWorkflowContext,
  decodeStepOutcome,
  failureMessageText,
  requireEndedFailure,
} from "../../perennial/src/engine/context.ts";
import type { Instant } from "../../perennial/src/engine/value_kinds.ts";

const PARENT_ENDED_AT_MICROS = 1_765_800_000_000_001;
const CHILD_RUN = "01990000-0000-7000-8000-000000000001";

describe("the facts that the core gives a durable body", () => {
  it("a kept step answer decodes to a ChildStepKeptRunning with its child run and its release time", () => {
    const outcome = decodeStepOutcome(
      { kind: "kept_running", childRun: CHILD_RUN, parentEndedAt: PARENT_ENDED_AT_MICROS },
      // SAFETY: a released answer returns before the output schema is read.
      null as never,
      [],
      undefined,
      undefined,
    );

    // SAFETY: the released answer decodes to NOT_COMPLETED whose reason is the ChildStepKeptRunning record.
    const released = outcome as unknown as {
      readonly kind: string;
      readonly reason: { readonly kind: string; readonly parentEndedAt: Instant };
    };

    assert.equal(released.kind, "NOT_COMPLETED");
    assert.equal(released.reason.kind, "CHILD_STEP_KEPT_RUNNING");
    assert.equal(released.reason.parentEndedAt.epochMicroseconds, BigInt(PARENT_ENDED_AT_MICROS));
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

    assert.equal(failureMessageText(failure.message), undefined);
  });

  it("a failed run whose fact holds no failure is a defect", () => {
    assert.throws(() => requireEndedFailure("task_ended", null), PerennialDefect);
  });

  it("newSegment naming another workflow is a defect before any call to the core", () => {
    const queue = Queue("facts", { priority: 1 });

    const other = defineDurableFunction({
      name: "orders.refund",
      version: 1,
      input: h.object({ orderId: h.string() }), output: h.string(),
      execution: "SHARED_ASYNC", queue: queue,
      deadline: RunDeadline.after(Duration.minutes(10)),
      retention: Retention.days(7),
    });

    let nativeCalls = 0;
    const originJson = JSON.stringify({ kind: "SENT_BY_CALLER" });

    // SAFETY: the fake core context answers the two calls that the test makes and counts every other call.
    const fakeCore = {
      metadata: () => ({
        kind: "value",
        value: { input: new Uint8Array(), originJson, rootOriginJson: originJson },
      }),
      newSegment: () => {
        nativeCalls += 1;
      },
    } as never;

    const ctx = createWorkflowContext(fakeCore, { workflowName: "orders.process" });

    assert.throws(() => ctx.newSegment(other, { orderId: "o-1" }), PerennialDefect);
    assert.equal(nativeCalls, 0);
  });
});
