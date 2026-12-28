import assert from "node:assert/strict";
import { describe, it } from "node:test";

import { PerennialDefect } from "../../perennial/src/engine/results.ts";
import { parseOriginJson } from "../../perennial/src/engine/wire_convert.ts";

const RUN_UUID = "00000000-0000-0000-0000-0000000000aa";

function defectMessage(action: () => unknown): string {
  try {
    action();
  } catch (error) {
    assert.ok(error instanceof PerennialDefect);

    return error.message;
  }

  return assert.fail("expected a PerennialDefect");
}

describe("a fact that the core always gives is a defect when the wire lacks it", () => {
  it("an origin of the five kinds is read", () => {
    assert.deepEqual(parseOriginJson('{"kind":"SENT_BY_CALLER"}'), { kind: "SENT_BY_CALLER" });
    assert.equal(parseOriginJson(`{"kind":"SENT_BY_RUN","run_id":"${RUN_UUID}","run_kind":"TASK","step":null}`).kind, "SENT_BY_RUN");
    assert.equal(parseOriginJson(`{"kind":"END_HOOK_OF","run_id":"${RUN_UUID}","step":4}`).kind, "END_HOOK_OF");
  });

  it("an origin with no kind is a defect", () => {
    assert.match(defectMessage(() => parseOriginJson("{}")), /origin of a run names no kind/);
  });

  it("an origin of an unknown kind is a defect", () => {
    assert.match(defectMessage(() => parseOriginJson('{"kind":"SENT_BY_MOON"}')), /none of the five origins/);
  });

  it("a scheduled fire without its schedule is a defect", () => {
    assert.match(defectMessage(() => parseOriginJson('{"kind":"SCHEDULED_FIRE","fire_time_us":1}')), /names no schedule/);
  });

  it("a scheduled fire without its fire time is a defect", () => {
    assert.match(defectMessage(() => parseOriginJson('{"kind":"SCHEDULED_FIRE","schedule":"s"}')), /names no fire_time_us/);
  });

  it("a run origin without its run id is a defect", () => {
    assert.match(defectMessage(() => parseOriginJson('{"kind":"SENT_BY_RUN","run_kind":"TASK","step":null}')), /names no run_id/);
  });

  it("a run origin without a step field is a defect", () => {
    assert.match(defectMessage(() => parseOriginJson(`{"kind":"END_HOOK_OF","run_id":"${RUN_UUID}"}`)), /names no step field/);
  });
});

describe("the fencing token of an attempt", () => {
  it("a missing token is a defect", async () => {
    const { requiredFencingToken } = await import("../../perennial/src/engine/attempt.ts");

    assert.match(defectMessage(() => requiredFencingToken(null)), /no fencing token/);
    assert.match(defectMessage(() => requiredFencingToken(undefined)), /no fencing token/);
    assert.equal(requiredFencingToken(7n), 7);
  });
});
