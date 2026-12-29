// The end of a failed step, node or child run from the code that the core wrote (`reviveFailedStep`): classified by the
// cause lists of the core, as the Python client's `decode_error_outcome` classifies them. A cancel cause is
// `Cancelled`, a deadline cause is `DeadlinePassed`, an unmet end join is `EndJoinNotMet` (from its stored detail), and
// any other code of Perennial is a `BuiltInFailure`.

import assert from "node:assert/strict";
import { describe, it } from "node:test";

import { defineError } from "../../perennial/src/engine/definitions.ts";
import { h, reviveFailedStep } from "../../perennial/src/engine/schema.ts";
import { Instant } from "../../perennial/src/engine/value_kinds.ts";

const ENDED_AT = Instant.fromDate(new Date("2026-12-19T08:00:00.000Z"));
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

  it("a failure cause of a workflow run and a built-in code are BuiltInFailure", () => {
    assert.deepEqual([reasonOf("FAILED_BY_OPERATOR")["kind"], reasonOf("UNHANDLED_EXCEPTION")["kind"]], ["BUILT_IN_FAILURE", "BUILT_IN_FAILURE"]);
  });

  for (const [members, sku] of [
    ["needed", h.string()],
    ["optional", h.optional(h.string())],
  ] as const) {
    it(`a declared error whose data is not stored does not read, also when its members are ${members}`, () => {
      const declared = defineError("OUT_OF_STOCK", h.object({ sku }));
      const revived = reviveFailedStep("test", "OUT_OF_STOCK", undefined, undefined, [declared], FACTS);

      assert.ok(!revived.ok, JSON.stringify(revived));
      assert.equal(revived.error.kind, "ERROR_DATA_NOT_STORED");
      assert.match(revived.error.message, /the data of the error 'OUT_OF_STOCK' is not stored/u);
    });
  }

  it("a declared error whose optional members were left out reads with no member", () => {
    const declared = defineError("OUT_OF_STOCK", h.object({ sku: h.optional(h.string()) }));
    const revived = reviveFailedStep("test", "OUT_OF_STOCK", undefined, {}, [declared], FACTS);

    assert.ok(revived.ok, JSON.stringify(revived));
    assert.deepEqual(revived.value, { kind: "OUT_OF_STOCK" });
  });
});
