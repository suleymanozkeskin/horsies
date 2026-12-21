// The end of a failed step, node or child run from the code that the core wrote (`reviveFailedStep`): classified by the
// cause lists of the core, as the Python client's `decode_error_outcome` classifies them. A cancel cause is
// `Cancelled`, a deadline cause is `DeadlinePassed`, an unmet end join is `EndJoinNotMet` (from its stored detail), and
// any other code of horsies is a `SystemFailure`.

import assert from "node:assert/strict";
import { describe, it } from "node:test";

import { reviveFailedStep } from "../../horsies/src/engine/schema.ts";

const ENDED_AT = new Date("2026-12-19T08:00:00.000Z");
const FACTS = { endedAt: ENDED_AT, cancelCause: undefined, deadlineCause: undefined };

function reasonOf(code: string, data: unknown = undefined): Record<string, unknown> {
  const revived = reviveFailedStep("test", code, "a message", data, [], FACTS);

  assert.ok(revived.ok, JSON.stringify(revived));

  const outcome = revived.value as { readonly kind: string; readonly reason: Record<string, unknown> };

  assert.equal(outcome.kind, "NOT_COMPLETED");

  return outcome.reason;
}

describe("reviveFailedStep", () => {
  it("a cancel cause as the code is Cancelled with that cause", () => {
    const reason = reasonOf("CANCELLED_BY_OPERATOR");

    assert.deepEqual([reason["kind"], reason["code"], reason["endedAt"]], ["CANCELLED", "CANCELLED_BY_OPERATOR", ENDED_AT]);
    // The detail is the message that the core stored with the end.
    assert.equal(reason["detail"], "a message");
  });

  it("a deadline cause as the code is DeadlinePassed with that cause", () => {
    const reason = reasonOf("WORKFLOW_RUN_DEADLINE_PASSED");

    assert.deepEqual([reason["kind"], reason["code"]], ["DEADLINE_PASSED", "WORKFLOW_RUN_DEADLINE_PASSED"]);
  });

  it("an unmet end join is EndJoinNotMet with the members of its stored detail", () => {
    const reason = reasonOf("END_JOIN_NOT_MET", { not_completed_node_ids: ["seal"], total_not_completed: 1 });

    assert.deepEqual([reason["kind"], reason["notCompleted"], reason["total"]], ["END_JOIN_NOT_MET", ["seal"], 1]);
  });

  it("an unmet end join with no stored detail does not fit", () => {
    assert.equal(reviveFailedStep("test", "END_JOIN_NOT_MET", undefined, undefined, [], FACTS).ok, false);
  });

  it("a failure cause of a workflow run and a built-in code are SystemFailure", () => {
    assert.deepEqual([reasonOf("FAILED_BY_OPERATOR")["kind"], reasonOf("UNHANDLED_EXCEPTION")["kind"]], ["SYSTEM_FAILURE", "SYSTEM_FAILURE"]);
  });
});
