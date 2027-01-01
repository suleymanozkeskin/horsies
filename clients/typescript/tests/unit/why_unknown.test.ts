// The four reasons of an unknown outcome, read from the refusal record of the core.
import assert from "node:assert/strict";
import { describe, it } from "node:test";

// The module of the ids gives the decoder its id makers when it loads.
import "../../perennial/src/engine/ids.ts";
import { Instant } from "../../perennial/src/engine/value_kinds.ts";
import { refusalFromRecord } from "../../perennial/src/engine/results.ts";
import { refusalRecordOf } from "../support/refusal_records.ts";

const LOST_CALL = { keying: "UNKEYED", text: "t", new_runs: [] };

function whyOf(why: Record<string, string | number>): unknown {
  const refusal = refusalFromRecord(refusalRecordOf({ code: "OUTCOME_UNKNOWN", payload: { why, lost_call: LOST_CALL } }));

  assert.equal(refusal.kind, "LOST_REPLY");

  return "why" in refusal ? refusal.why : undefined;
}

describe("the reason of an unknown outcome", () => {
  it("is read for each of its kinds", () => {
    assert.deepEqual(whyOf({ kind: "REPLY_LOST" }), { kind: "REPLY_LOST" });
    assert.deepEqual(whyOf({ kind: "WORK_ENDED_WITH_NO_ANSWER" }), { kind: "WORK_ENDED_WITH_NO_ANSWER" });
    assert.deepEqual(whyOf({ kind: "REPEAT_REFUSED_FIRST_STILL_RUNS", refusal: "RUN_LIMIT_FULL" }), {
      kind: "REPEAT_REFUSED_FIRST_STILL_RUNS",
      refusal: "RUN_LIMIT_FULL",
    });
  });

  it("gives the instant of the core with its microseconds", () => {
    const why = { kind: "REPEAT_REFUSED_FIRST_MAY_ARRIVE", refusal: "TASK_NOT_REGISTERED", final_from: 1_000_001 };

    assert.deepEqual(whyOf(why), {
      kind: "REPEAT_REFUSED_FIRST_MAY_ARRIVE",
      refusal: "TASK_NOT_REGISTERED",
      finalFrom: Instant.fromEpochMicroseconds(1_000_001n),
    });
  });

  it("gives the code of a repeat that had other options or met a key conflict", () => {
    assert.deepEqual(whyOf({ kind: "REPEAT_REFUSED_FIRST_STILL_RUNS", refusal: "OPTIONS_OF_DEFINITION_DIFFER" }), {
      kind: "REPEAT_REFUSED_FIRST_STILL_RUNS",
      refusal: "OPTIONS_OF_DEFINITION_DIFFER",
    });
    assert.deepEqual(whyOf({ kind: "REPEAT_REFUSED_FIRST_MAY_ARRIVE", refusal: "KEY_CONFLICT", final_from: 1_000_001 }), {
      kind: "REPEAT_REFUSED_FIRST_MAY_ARRIVE",
      refusal: "KEY_CONFLICT",
      finalFrom: Instant.fromEpochMicroseconds(1_000_001n),
    });
    assert.deepEqual(whyOf({ kind: "REPEAT_REFUSED_FIRST_STILL_RUNS", refusal: "KEY_CONFLICT" }), {
      kind: "REPEAT_REFUSED_FIRST_STILL_RUNS",
      refusal: "KEY_CONFLICT",
    });
  });

  it("is refused when the client does not know its kind or refusal code", () => {
    assert.throws(() => whyOf({ kind: "ANOTHER" }), /ANOTHER is no reason of an unknown outcome/u);
    assert.throws(() => whyOf({ kind: "REPEAT_REFUSED_FIRST_STILL_RUNS", refusal: "NO_SUCH_CODE" }), /NO_SUCH_CODE is no refusal code of a repeat/u);
  });
});
