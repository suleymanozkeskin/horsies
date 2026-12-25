// The three reasons of an unknown outcome, read from the refusal record of the core.
import assert from "node:assert/strict";
import { describe, it } from "node:test";

// The module of the ids gives the decoder its id makers when it loads.
import "../../horsies/src/engine/ids.ts";
import { refusalFromRecord } from "../../horsies/src/engine/results.ts";
import { refusalRecordOf } from "../support/refusal_records.ts";

const LOST_CALL = { keying: "UNKEYED", text: "t", new_runs: [] };

function whyOf(why: Record<string, string | number>): unknown {
  const refusal = refusalFromRecord(refusalRecordOf({ code: "OUTCOME_UNKNOWN", payload: { why, lost_call: LOST_CALL } }));

  assert.equal(refusal.kind, "LOST_REPLY");

  return "why" in refusal ? refusal.why : undefined;
}

describe("the reason of an unknown outcome", () => {
  it("is read for each of its three kinds", () => {
    assert.deepEqual(whyOf({ kind: "ANSWER_LOST" }), { kind: "ANSWER_LOST" });
    assert.deepEqual(whyOf({ kind: "REPEAT_REFUSED_FIRST_STILL_RUNS", refusal: "RUN_LIMIT_FULL" }), {
      kind: "REPEAT_REFUSED_FIRST_STILL_RUNS",
      refusal: "RUN_LIMIT_FULL",
    });
  });

  it("gives an instant that is never before the one of the core", () => {
    for (const [micros, millis] of [[1_000_000, 1_000], [1_000_001, 1_001], [1_000_999, 1_001]] as const) {
      const why = { kind: "REPEAT_REFUSED_FIRST_MAY_ARRIVE", refusal: "TASK_NOT_REGISTERED", final_from: micros };

      assert.deepEqual(whyOf(why), {
        kind: "REPEAT_REFUSED_FIRST_MAY_ARRIVE",
        refusal: "TASK_NOT_REGISTERED",
        finalFrom: new Date(millis),
      });
    }
  });

  it("is refused when the client does not know its kind", () => {
    assert.throws(() => whyOf({ kind: "ANOTHER" }), /ANOTHER is no reason of an unknown outcome/u);
  });
});
