// A member of a refusal record that the core always writes is a defect when it is missing. The key spellings and the shapes are
// the ones of `core/src/operations/wire/refusal_record.rs`. Needs the addon for the id constructors: set HORSIES_NATIVE_ADDON_PATH.

import assert from "node:assert/strict";
import { describe, it } from "node:test";

import type { RefusalRecord } from "../../horsies/src/_catalog/wire_common.ts";
import "../../horsies/src/engine/ids.ts";
import { HorsiesDefect, refusalFromRecord } from "../../horsies/src/engine/results.ts";

const RUN_UUID = "01945a2b-7c3d-7e8f-9a0b-1c2d3e4f5a6b";

function record(code: string, payload: RefusalRecord["payload"], field: string | null = null): RefusalRecord {
  return { refusalClass: "Refusal", code, retry: "NEVER", call: "SEND", target: null, detail: "detail text", field, payload };
}

function defectCause(action: () => unknown): string {
  try {
    action();
  } catch (error) {
    assert.ok(error instanceof HorsiesDefect);

    return error.cause;
  }

  return assert.fail("expected a HorsiesDefect");
}

describe("a refusal record that lacks a member of its class is a defect", () => {
  it("RUN_LIMIT_FULL without max_open", () => {
    assert.match(defectCause(() => refusalFromRecord(record("RUN_LIMIT_FULL", { limit: "api" }))), /no whole number at key max_open/);
  });

  it("RUN_LIMIT_FULL without limit", () => {
    assert.match(defectCause(() => refusalFromRecord(record("RUN_LIMIT_FULL", { max_open: 3 }))), /no text at key limit/);
  });

  it("STEP_LIMIT_REACHED without steps", () => {
    assert.match(defectCause(() => refusalFromRecord(record("STEP_LIMIT_REACHED", {}))), /key steps/);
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
    const invalid = { ...record("INPUT_REFUSED", {}), refusalClass: "InvalidCall" };

    assert.match(defectCause(() => refusalFromRecord(invalid)), /InvalidCall record has no field/);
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

describe("a refusal record of the core shape decodes", () => {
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

  it("COMMAND_ID_REUSED is its own after-call-change reason", () => {
    const reason = refusalFromRecord(record("COMMAND_ID_REUSED", {}));

    assert.equal(reason.kind, "COMMAND_ID_REUSED");
    assert.equal(reason.code, "COMMAND_ID_REUSED");
    assert.equal(reason.retry, "AFTER_CALL_CHANGE");
  });

  it("no_run_exists is an unknowable outcome with no run ids", () => {
    const reason = refusalFromRecord(record("OUTCOME_UNKNOWABLE", { run_ids: { kind: "no_run_exists" } }));

    assert.equal(reason.kind, "OUTCOME_UNKNOWABLE");
    assert.deepEqual("runIds" in reason ? reason.runIds : undefined, []);
  });
});
