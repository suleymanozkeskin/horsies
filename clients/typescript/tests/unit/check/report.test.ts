// The text of a check report and of a passing check, and the outcome of the live steps.

import assert from "node:assert/strict";
import { describe, test } from "node:test";

import { refusal } from "../../../horsies/src/app/refusal.ts";
import { liveCheckOutcome } from "../../../horsies/src/check/live-check.ts";
import {
  type CheckPassed,
  checkReport,
  type KeyHorizonTexts,
  passedText,
  reportText,
} from "../../../horsies/src/check/report.ts";
import { catalogRefusal } from "../app/support.ts";
import { ClientDefect } from "../../../horsies/src/thrown-errors.ts";

/** The key horizons of a check with no task: the app's only. */
const APP_HORIZON_ONLY: KeyHorizonTexts = { app: "1 d (app)", tasks: new Map() };

/** The last line of the success text of `APP_HORIZON_ONLY`. */
const APP_HORIZON_LINE = "  idempotency key horizon: 1 d (app)";

const PASSED: CheckPassed = { taskCount: 2, declaredErrorCodes: new Map(), crashRules: new Map(), keyHorizons: APP_HORIZON_ONLY };

describe("the check report", () => {
  test("each refusal with its catalog code and help lines, then the count", () => {
    const report = checkReport(
      "check",
      refusal("HRS-300", "tasks[1] charge", "the contract has no implementation in this entry", ["call app.implement"]),
      [refusal("HRS-227", "payload.warnBytes.bytes", "below 1", [])],
    );

    assert.equal(
      reportText(report),
      [
        "error[HRS-300]: tasks[1] charge: the contract has no implementation in this entry",
        "  = help: call app.implement",
        "error[HRS-227]: payload.warnBytes.bytes: below 1",
        "error: aborting due to 2 previous errors",
      ].join("\n"),
    );
  });

  test("a passing check with no declared code", () => {
    assert.equal(
      passedText(PASSED),
      `ok: all validations passed\n  2 task(s) registered\n  declared error codes: none\n${APP_HORIZON_LINE}`,
    );
  });

  test("a passing check lists the declared codes of each task", () => {
    const passed: CheckPassed = {
      taskCount: 1,
      declaredErrorCodes: new Map([["charge", ["CARD_DECLINED", "BANK_DOWN"]]]),
      crashRules: new Map(),
      keyHorizons: APP_HORIZON_ONLY,
    };

    assert.equal(
      passedText(passed),
      `ok: all validations passed\n  1 task(s) registered\n  declared error codes:\n    charge: CARD_DECLINED, BANK_DOWN\n${APP_HORIZON_LINE}`,
    );
  });

  test("a task that ends FAILED on a crash and a task that is retried after one, in the order given", () => {
    const passed: CheckPassed = {
      taskCount: 2,
      declaredErrorCodes: new Map(),
      crashRules: new Map([
        ["charge", "ends FAILED on a crash; a crash is never retried"],
        ["sync", "retried after a crash, at most 4 attempts"],
      ]),
      keyHorizons: APP_HORIZON_ONLY,
    };

    assert.equal(
      passedText(passed),
      [
        "ok: all validations passed",
        "  2 task(s) registered",
        "  declared error codes: none",
        "  after a worker crash (WORKER_CRASHED):",
        "    charge: ends FAILED on a crash; a crash is never retried",
        "    sync: retried after a crash, at most 4 attempts",
        APP_HORIZON_LINE,
      ].join("\n"),
    );
  });

  test("the crash rule section follows the declared codes", () => {
    const passed: CheckPassed = {
      taskCount: 1,
      declaredErrorCodes: new Map([["charge", ["CARD_DECLINED"]]]),
      crashRules: new Map([["charge", "retried after a crash, at most 2 attempts"]]),
      keyHorizons: APP_HORIZON_ONLY,
    };

    assert.equal(
      passedText(passed),
      [
        "ok: all validations passed",
        "  1 task(s) registered",
        "  declared error codes:",
        "    charge: CARD_DECLINED",
        "  after a worker crash (WORKER_CRASHED):",
        "    charge: retried after a crash, at most 2 attempts",
        APP_HORIZON_LINE,
      ].join("\n"),
    );
  });

  test("no task: no crash rule section", () => {
    assert.ok(
      !passedText({ taskCount: 0, declaredErrorCodes: new Map(), crashRules: new Map(), keyHorizons: APP_HORIZON_ONLY }).includes(
        "WORKER_CRASHED",
      ),
    );
  });

  test("the key horizon section follows the crash rules: the app's horizon, then each task's in the order given", () => {
    const passed: CheckPassed = {
      taskCount: 2,
      declaredErrorCodes: new Map(),
      crashRules: new Map([
        ["receipt", "ends FAILED on a crash; a crash is never retried"],
        ["refund", "ends FAILED on a crash; a crash is never retried"],
      ]),
      keyHorizons: {
        app: "36 h (app)",
        tasks: new Map([
          ["receipt", "7 d (task)"],
          ["refund", "36 h (app)"],
        ]),
      },
    };

    assert.equal(
      passedText(passed),
      [
        "ok: all validations passed",
        "  2 task(s) registered",
        "  declared error codes: none",
        "  after a worker crash (WORKER_CRASHED):",
        "    receipt: ends FAILED on a crash; a crash is never retried",
        "    refund: ends FAILED on a crash; a crash is never retried",
        "  idempotency key horizon: 36 h (app)",
        "    receipt: 7 d (task)",
        "    refund: 36 h (app)",
      ].join("\n"),
    );
  });

  test("no task: the key horizon section holds the app's horizon only", () => {
    const text = passedText({ taskCount: 0, declaredErrorCodes: new Map(), crashRules: new Map(), keyHorizons: APP_HORIZON_ONLY });

    assert.ok(text.endsWith(`declared error codes: none\n${APP_HORIZON_LINE}`), text);
  });
});

describe("the live steps", () => {
  test("every step passed keeps the static summary", () => {
    assert.deepEqual(liveCheckOutcome(PASSED, { kind: "passed" }), { kind: "passed", passed: PASSED });
  });

  test("a refused connect or SELECT 1 is a connectivity refusal with the core's cause", () => {
    const outcome = liveCheckOutcome(PASSED, { kind: "connectivityRefused", step: "MAIN_URL", message: "connection refused" });

    assert.equal(outcome.kind, "refused");
    assert.deepEqual(
      outcome.kind === "refused" ? outcome.report.refusals.map((refused) => [refused.code, refused.message]) : [],
      [["HRS-203", "database: broker connectivity check failed; connection refused"]],
    );
  });

  test("a LISTEN probe that got no NOTIFY is the listener refusal", () => {
    const outcome = liveCheckOutcome(PASSED, { kind: "connectivityRefused", step: "LISTENER", message: "timed out" });

    assert.ok(outcome.kind === "refused" && outcome.report.refusals[0].message.includes("listener capability check failed"));
  });

  test("each profile that does not fit the connection limit is one refusal with HRS-219", () => {
    const outcome = liveCheckOutcome(PASSED, {
      kind: "connectionsRefused",
      refusals: [catalogRefusal("HRS-219", "profile io needs 41 connections"), catalogRefusal("HRS-219", "profile cpu needs 90")],
    });

    assert.deepEqual(
      outcome.kind === "refused" ? outcome.report.refusals.map((refused) => refused.code) : [],
      ["HRS-219", "HRS-219"],
    );
  });

  test("a connections refusal with no refusal is a defect", () => {
    assert.throws(() => liveCheckOutcome(PASSED, { kind: "connectionsRefused", refusals: [] }), ClientDefect);
  });
});
