// The text forms of the state unions, `isWireReason` and the reply-loss calls of the test runtime.
// Needs the addon for the id text forms: set HORSIES_NATIVE_ADDON_PATH.

import assert from "node:assert/strict";
import { describe, it } from "node:test";

import type { RefusalRecord } from "../../horsies/src/_catalog/wire_common.ts";
import { getAddon, unwrapSync } from "../../horsies/src/v9/bridge.ts";
import { isWireReason, refusalFromRecord } from "../../horsies/src/v9/results.ts";
import type { Quarantine } from "../../horsies/src/index.ts";
import { taskRunStatus, workflowRunStatus } from "../../horsies/src/v9/wire_convert.ts";

const SAMPLE_UUID = "01945a2b-7c3d-7e8f-9a0b-1c2d3e4f5a6b";

function record(code: string, payload: RefusalRecord["payload"] = {}): RefusalRecord {
  return {
    refusalClass: "Refusal",
    code,
    retry: "NEVER",
    call: "SEND",
    target: null,
    detail: "detail text",
    field: null,
    payload,
  };
}

describe("isWireReason", () => {
  it("is true for a reason", () => {
    assert.equal(isWireReason(refusalFromRecord(record("RUN_DROPPED_BY_RETENTION"))), true);
  });

  it("is false for a key conflict", () => {
    const taskIdText = unwrapSync("formatTaskRunId", () => getAddon().formatTaskRunId(SAMPLE_UUID)).value!;
    const wire = refusalFromRecord(record("KEY_CONFLICT", { existing: taskIdText }));

    assert.equal(wire.kind, "KEY_CONFLICT");
    assert.equal(isWireReason(wire), false);
  });

  it("is false for a taken schedule name", () => {
    const wire = refusalFromRecord(record("SCHEDULE_NAME_TAKEN"));

    assert.equal(wire.kind, "SCHEDULE_NAME_TAKEN");
    assert.equal(isWireReason(wire), false);
  });

  it("is false for a wire defect", () => {
    const wire = refusalFromRecord(record("SIGNAL_ALREADY_REPLIED"));

    assert.equal(wire.kind, "DEFECT");
    assert.equal(isWireReason(wire), false);
  });
});

describe("text forms of the run states", () => {
  const quarantine: Quarantine = {
    id: /* SAFETY: the id is not read by the text form. */ {} as Quarantine["id"],
    reason: "JOURNAL_MISMATCH",
    detail: "d",
    since: new Date(0),
  };

  it("a task run state", () => {
    assert.equal(taskRunStatus("RUNNING", undefined, "t").text, "OPEN RUNNING");
    assert.equal(taskRunStatus("ENDED", "COMPLETED", "t").text, "ENDED COMPLETED");
  });

  it("a workflow run state", () => {
    const none = { end: undefined, pauseReason: undefined, quarantine: undefined };

    assert.equal(workflowRunStatus("ACTIVE", none, "t").text, "OPEN ACTIVE");
    assert.equal(workflowRunStatus("PAUSED", { ...none, pauseReason: "OPERATOR" }, "t").text, "PAUSED OPERATOR");
    assert.equal(
      workflowRunStatus("QUARANTINED_WHILE_ENDING", { ...none, quarantine }, "t").text,
      "QUARANTINED_WHILE_ENDING JOURNAL_MISMATCH",
    );
    assert.equal(
      workflowRunStatus("QUARANTINED_WHILE_PAUSED", { ...none, quarantine, pauseReason: "RUN" }, "t").text,
      "QUARANTINED_WHILE_PAUSED JOURNAL_MISMATCH RUN",
    );
    assert.equal(workflowRunStatus("ENDED", { ...none, end: "FAILED" }, "t").text, "ENDED FAILED");
  });
});
