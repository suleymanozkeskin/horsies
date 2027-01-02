// A member of a refusal record that the core always writes is a defect when it is missing. The key spellings and the shapes are
// the ones of `core/operations/src/operations/wire/refusal_record.rs`. Needs the addon for the id constructors: set PERENNIAL_NATIVE_ADDON_PATH.

import assert from "node:assert/strict";
import { describe, it } from "node:test";

import { decodeRefusalRecord } from "../../perennial/src/_catalog/wire_common.ts";
import type { RefusalRecord, WireJsonObject } from "../../perennial/src/_catalog/wire_common.ts";
import "../../perennial/src/engine/ids.ts";
import { PerennialDefect, isWireReason, refusalFromRecord } from "../../perennial/src/engine/results.ts";
import { refusalRecords } from "../support/recorded_outcomes.ts";
import { refusalRecordOf } from "../support/refusal_records.ts";

const RUN_UUID = "01945a2b-7c3d-7e8f-9a0b-1c2d3e4f5a6b";

/** The codes that the core refuses no call with: how a step ended, and a cause of `CALLER_TRANSACTION_FAILED`. */
const NO_REFUSAL_OF_A_CALL = ["CHILD_STEP_KEPT_RUNNING", "TRANSACTION_ALREADY_ABORTED"];

/** The refusals that the client turns into a defect: the client makes each command id, so no caller can reuse one. */
const DEFECT_IN_THE_CLIENT = ["COMMAND_ID_REUSED"];

function record(code: string, payload: WireJsonObject): RefusalRecord {
  return refusalRecordOf({ code, payload });
}

function defectCause(action: () => unknown): string {
  try {
    action();
  } catch (error) {
    assert.ok(error instanceof PerennialDefect);

    return error.cause;
  }

  return assert.fail("expected a PerennialDefect");
}

describe("a refusal record that lacks a member of its class is a defect", () => {
  it("RUN_LIMIT_FULL without max_open", () => {
    assert.match(defectCause(() => refusalFromRecord(record("RUN_LIMIT_FULL", { limit: "api" }))), /no whole number at key max_open/);
  });

  it("RUN_LIMIT_FULL without limit", () => {
    assert.match(defectCause(() => refusalFromRecord(record("RUN_LIMIT_FULL", { max_open: 3 }))), /no text at key limit/);
  });

  it("ITEM_LIMIT_REACHED without items", () => {
    assert.match(defectCause(() => refusalFromRecord(record("ITEM_LIMIT_REACHED", {}))), /key items/);
  });

  it("a key conflict whose existing run is a text, not the record {kind, id}", () => {
    assert.match(defectCause(() => refusalFromRecord(record("KEY_CONFLICT", { existing: RUN_UUID }))), /no run id record at key existing/);
  });

  it("a run id of an unknown kind", () => {
    assert.match(
      defectCause(() => refusalFromRecord(record("KEY_CONFLICT", { existing: { kind: "moon", id: RUN_UUID } }))),
      /neither task nor workflow/,
    );
  });

  it("an instant that is not whole microseconds", () => {
    assert.match(defectCause(() => refusalFromRecord(record("WORKER_ALREADY_DECLARED_DEAD", { dead_at: "yesterday" }))), /no instant/);
  });

  it("a batch item refusal whose cause class is not InvalidCall", () => {
    assert.match(
      defectCause(() => refusalFromRecord(record("BATCH_ITEM_REFUSED", { item: 1, cause: { class: "Moon", code: "X", field: "f" } }))),
      /cause class Moon/,
    );
  });

  it("an InvalidCall record without its field", () => {
    assert.match(defectCause(() => refusalRecordOf({ refusalClass: "InvalidCall", code: "INPUT_REFUSED" })), /^refusal\.field: expected string/);
  });

  it("a quarantine that is not current names its kind", () => {
    assert.match(
      defectCause(() => refusalFromRecord(record("QUARANTINE_NOT_CURRENT", { current: { kind: "moon" } }))),
      /current quarantine kind moon/,
    );
  });

  it("a feed gap without the position text", () => {
    assert.match(defectCause(() => refusalFromRecord(record("FEED_GAP", { lowest_position: {} }))), /key text/);
  });
});

describe("a refusal record with a text that the client does not know is a defect", () => {
  it("a code", () => {
    assert.match(defectCause(() => refusalRecordOf({ code: "NOT_A_CODE" })), /^refusal\.code: unexpected choice "NOT_A_CODE"/);
  });

  it("a code of a shared list under a class that is not the one of its list", () => {
    assert.match(
      defectCause(() => refusalRecordOf({ refusalClass: "TRANSIENT_ERROR", code: "DATABASE_UNREACHABLE" })),
      /^refusal\.code: unexpected choice "DATABASE_UNREACHABLE"/,
    );
  });

  it("the end kind of a run that ended", () => {
    assert.match(defectCause(() => refusalFromRecord(record("RUN_ALREADY_ENDED", { end: "SIDEWAYS", ended_at: 1 }))), /end kind "SIDEWAYS"/);
  });

  for (const code of NO_REFUSAL_OF_A_CALL) {
    it(`${code}, which is no refusal of a call`, () => {
      assert.match(defectCause(() => refusalFromRecord(record(code, {}))), new RegExp(`refused with ${code}`, "u"));
    });
  }
});

describe("a refusal record of the core shape decodes", () => {
  it("each recorded refusal of a call, with the retry condition of the core", () => {
    const encoder = new TextEncoder();
    const refusals = refusalRecords().filter(({ code }) => ![...NO_REFUSAL_OF_A_CALL, ...DEFECT_IN_THE_CLIENT].includes(code));

    assert.ok(refusals.length > 200, `only ${String(refusals.length)} records`);

    for (const refusal of refusals) {
      const read = refusalFromRecord(decodeRefusalRecord(encoder.encode(JSON.stringify(refusal))));

      // A call turns the other facts (a key conflict, a schedule name in use, a defect) into its own outcome: they have no retry.
      if (isWireReason(read)) {
        assert.equal(read.retry, refusal["retry"], refusal.code);
      }
    }
  });

  it("a key conflict of a batch item has its own class with item and existing run", () => {
    const reason = refusalFromRecord(record("BATCH_ITEM_KEY_CONFLICT", { item: 4, existing: { kind: "workflow", id: RUN_UUID } }));

    assert.equal(reason.kind, "BATCH_ITEM_KEY_CONFLICT");
    assert.equal("item" in reason ? reason.item : -1, 4);
  });

  it("no_quarantine is a current quarantine that is not there", () => {
    const reason = refusalFromRecord(record("QUARANTINE_NOT_CURRENT", { current: { kind: "no_quarantine" } }));

    assert.equal(reason.kind, "QUARANTINE_NOT_CURRENT");
    assert.equal("current" in reason, false);
  });

  it("a reused command id is a defect, because the client makes each id", () => {
    assert.match(defectCause(() => refusalFromRecord(record("COMMAND_ID_REUSED", {}))), /was used for another command/);
  });

  it("no_run_exists is an unknowable outcome with no run ids", () => {
    const reason = refusalFromRecord(record("OUTCOME_UNKNOWABLE", { run_ids: { kind: "no_run_exists" } }));

    assert.equal(reason.kind, "OUTCOME_UNKNOWABLE");
    assert.deepEqual("runIds" in reason ? reason.runIds : undefined, []);
  });
});
