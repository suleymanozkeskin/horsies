// `passedUp(outcome)`: the outcome of a step or a child as a durable body returns it, one test per member.

import assert from "node:assert/strict";
import { describe, it } from "node:test";

import { makeDeclaredError, makeOutcome, OutcomeLedger } from "../../perennial/src/api/outcomes.ts";
import { judgeBodyEnd } from "../../perennial/src/engine/body_end.ts";
import { ok, passedUp } from "../../perennial/src/index.ts";
import type { Completed, DeclaredError, WorkflowResult } from "../../perennial/src/index.ts";
import type { StepEndReason, StepOutcome } from "../../perennial/src/sets.ts";

type OutOfStock = DeclaredError<"OUT_OF_STOCK", { sku: string }>;

type Step = StepOutcome<number, OutOfStock>;

const REASON = {
  kind: "BUILT_IN_FAILURE",
  code: "TASK_TIMEOUT",
  retry: "NEVER",
  subject: { call: "STEP" },
  detail: "planned",
};

function declaredError(ledger: OutcomeLedger): Step {
  // SAFETY: the object has the kind and the data of `OutOfStock`.
  return makeDeclaredError("OUT_OF_STOCK", { sku: "a" }, ledger, "ctx.runStep") as OutOfStock;
}

function notCompleted(ledger: OutcomeLedger): Step {
  // SAFETY: the reason has the members that the body end reads.
  return makeOutcome("NOT_COMPLETED", { reason: REASON as unknown as StepEndReason }, ledger, "ctx.runStep");
}

/** The form that the pages teach: one return for every failure. */
function body(step: Step): WorkflowResult<number, OutOfStock> {
  const reserved = passedUp(step);

  if (reserved.kind !== "COMPLETED") {
    return reserved;
  }

  return ok(reserved.value + 1);
}

describe("passedUp", () => {
  it("gives a completed step as it is", () => {
    const completed: Completed<number> = makeOutcome("COMPLETED", { value: 1 }, undefined, "ctx.runStep");

    assert.equal(passedUp(completed), completed);
    const returned = body(completed);

    assert.ok(returned.kind === "OK" && returned.value === 2);
  });

  it("gives a declared error in an ERR, and the body ends with that error", () => {
    const ledger = new OutcomeLedger();
    const error = declaredError(ledger);
    const returned = body(error);

    assert.ok(returned.kind === "ERR");
    assert.equal(returned.error, error);
    assert.deepEqual(judgeBodyEnd(returned, ledger), { kind: "CLEAN" });
  });

  it("gives a step that did not complete as it is, and the body ends with that step as the cause", () => {
    const ledger = new OutcomeLedger();
    const failure = notCompleted(ledger);
    const returned = body(failure);

    assert.equal(returned, failure);
    assert.equal(judgeBodyEnd(returned, ledger).kind, "RETURNED_FAILED_OUTCOME");
  });

  for (const [name, failed] of [["a declared error", declaredError], ["a step that did not complete", notCompleted]] as const) {
    it(`leaves ${name} unhandled when the body drops it`, () => {
      const ledger = new OutcomeLedger();

      // eslint-disable-next-line perennial/no-dropped-result -- the test drops the outcome on purpose
      void passedUp(failed(ledger));
      assert.equal(judgeBodyEnd(ok(1), ledger).kind, "UNLOOKED_FAILED_OUTCOME");
    });
  }
});
