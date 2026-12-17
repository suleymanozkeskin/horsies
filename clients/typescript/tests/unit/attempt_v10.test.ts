// The end-of-body rule of API v10 (pure): what `judgeBodyEnd` says about the failed outcomes of a body.

import assert from "node:assert/strict";
import { describe, it } from "node:test";

import { ignoreOutcome, makeDeclaredError, makeOutcome, OutcomeLedger } from "../../horsies/src/api/outcomes.ts";
import { failureTextOf, judgeBodyEnd } from "../../horsies/src/v9/body_end.ts";

const REASON = {
  kind: "TRANSIENT_ERROR",
  code: "DATABASE_UNREACHABLE",
  retry: "LATER",
  subject: { call: "SEND" },
  detail: "database down",
};

describe("end of body", () => {
  it("a body with no failed outcome is clean", () => {
    const ledger = new OutcomeLedger();

    makeOutcome("SENT", { run: 1 }, ledger, "app.send");
    assert.deepEqual(judgeBodyEnd({ ok: true, kind: "OK", value: 1 }, ledger), { kind: "CLEAN" });
  });

  it("a failed outcome that nobody looked at is UNHANDLED_FAILED_OUTCOME", () => {
    const ledger = new OutcomeLedger();

    makeOutcome("NOT_SENT", { reason: REASON }, ledger, "app.send");
    const verdict = judgeBodyEnd({ ok: true, kind: "OK", value: 1 }, ledger);

    assert.equal(verdict.kind, "UNLOOKED_FAILED_OUTCOME");
    assert.match(failureTextOf(verdict as Exclude<typeof verdict, { kind: "CLEAN" }>), /^UNHANDLED_FAILED_OUTCOME: NOT_SENT of app\.send/);
  });

  it("a declared error that nobody looked at is UNHANDLED_FAILED_OUTCOME, like an unlooked NOT_COMPLETED", () => {
    const ledger = new OutcomeLedger();

    makeDeclaredError("OUT_OF_STOCK", {}, ledger, "STEP (declared error OUT_OF_STOCK)");
    const verdict = judgeBodyEnd({ ok: true, kind: "OK", value: 1 }, ledger);

    assert.equal(verdict.kind, "UNLOOKED_FAILED_OUTCOME");
    assert.match(failureTextOf(verdict as Exclude<typeof verdict, { kind: "CLEAN" }>), /^UNHANDLED_FAILED_OUTCOME: OUT_OF_STOCK of STEP/);
  });

  it("a declared error that the body looked at is clean", () => {
    const ledger = new OutcomeLedger();
    const error = makeDeclaredError("OUT_OF_STOCK", { sku: "a" }, ledger, "STEP");

    assert.equal(error.kind, "OUT_OF_STOCK");
    assert.deepEqual(judgeBodyEnd({ ok: true, kind: "OK", value: 1 }, ledger), { kind: "CLEAN" });
  });

  it("reading kind counts as looking at the outcome", () => {
    const ledger = new OutcomeLedger();
    const outcome = makeOutcome("NOT_SENT", { reason: REASON }, ledger, "app.send");

    assert.equal(outcome.kind, "NOT_SENT");
    assert.deepEqual(judgeBodyEnd({ ok: true, kind: "OK", value: 1 }, ledger), { kind: "CLEAN" });
  });

  it("ignore counts as looking at the outcome", () => {
    const ledger = new OutcomeLedger();

    ignoreOutcome(makeOutcome("MAYBE_SENT", { reason: REASON }, ledger, "app.send"));
    assert.deepEqual(judgeBodyEnd({ ok: true, kind: "OK", value: 1 }, ledger), { kind: "CLEAN" });
  });

  it("a returned failed outcome is FAILED_OUTCOME_RETURNED and names its call", () => {
    const ledger = new OutcomeLedger();
    const outcome = makeOutcome("NOT_SENT", { reason: REASON }, ledger, "app.send");
    const verdict = judgeBodyEnd(outcome, ledger);

    assert.deepEqual(verdict, { kind: "RETURNED_FAILED_OUTCOME", outcomeKind: "NOT_SENT", call: "SEND" });
    assert.match(failureTextOf(verdict as Exclude<typeof verdict, { kind: "CLEAN" }>), /^FAILED_OUTCOME_RETURNED: .*NOT_SENT of SEND/);
  });

  it("a returned failed outcome wins over an unlooked one", () => {
    const ledger = new OutcomeLedger();

    makeOutcome("NOT_READ", { reason: REASON }, ledger, "app.input");
    const returned = makeOutcome("MAYBE_SENT", { reason: REASON }, ledger, "app.send");

    assert.equal(judgeBodyEnd(returned, ledger).kind, "RETURNED_FAILED_OUTCOME");
  });

  it("an Err with a declared error ends the body as the author chose", () => {
    const ledger = new OutcomeLedger();
    const declared = makeOutcome("ERR", { ok: false, error: { kind: "CARD_DECLINED" } }, undefined, "err");

    assert.deepEqual(judgeBodyEnd(declared, ledger), { kind: "CLEAN" });
  });

  it("an Err that holds a reason of horsies is a returned failed outcome", () => {
    const ledger = new OutcomeLedger();
    const failed = makeOutcome("ERR", { ok: false, error: REASON }, ledger, "ctx.record");

    assert.equal(judgeBodyEnd(failed, ledger).kind, "RETURNED_FAILED_OUTCOME");
  });

  it("an answer that is not a failure is never a returned failed outcome", () => {
    const ledger = new OutcomeLedger();
    const answer = makeOutcome("KEY_CONFLICT", { run: 1 }, ledger, "app.sendKeyed");

    assert.deepEqual(judgeBodyEnd(answer, ledger), { kind: "CLEAN" });
  });
});
