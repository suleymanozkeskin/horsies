// The Maybe rule of API v10: the looked-at ledger ends a body that never looked at a Maybe outcome with
// `UNHANDLED_MAYBE_OUTCOME` (a certain failure keeps `UNHANDLED_FAILED_OUTCOME`), and `check` and `Perennial.create`
// refuse a retry policy that names `UNHANDLED_MAYBE_OUTCOME` (`RETRY_ON_UNHANDLED_MAYBE_OUTCOME`).

import assert from "node:assert/strict";
import { describe, it } from "node:test";

import {
  check,
  defineDatabaseStepTask,
  defineTask,
  Definitions,
  Duration,
  h,
  Perennial,
  implement,
  ok,
  PROCESS_LOSS_CODES,
  Retention,
  Retry,
} from "../../perennial/src/index.ts";
import { FAILED_OUTCOME_KINDS, makeOutcome, MAYBE_OUTCOME_KINDS, OutcomeLedger } from "../../perennial/src/api/outcomes.ts";
import { bodyOutcomeEndAnswer, judgeBodyEnd } from "../../perennial/src/engine/body_end.ts";
import type { BodyEndVerdict } from "../../perennial/src/engine/body_end.ts";

const REASON = {
  kind: "LOST_REPLY",
  code: "LOST_REPLY",
  retry: "ONLY_AS_REPEAT",
  subject: { call: "SEND" },
  detail: "the reply was lost",
};

const CERTAIN_REASON = { ...REASON, kind: "TRANSIENT_ERROR", code: "DATABASE_UNREACHABLE", retry: "LATER" };
const COMPLETED = { kind: "OK", value: 1 };

function answerOf(verdict: BodyEndVerdict): ReturnType<typeof bodyOutcomeEndAnswer> {
  if (verdict.kind === "CLEAN" || verdict.kind === "RETURNED_FAILED_OUTCOME") {
    throw new Error(`the body looked at each outcome: ${verdict.kind}`);
  }

  return bodyOutcomeEndAnswer(verdict);
}

describe("the looked-at ledger: a Maybe that nobody looked at", () => {
  it("ends the body with UNHANDLED_MAYBE_OUTCOME", () => {
    const ledger = new OutcomeLedger();

    makeOutcome("MAYBE_SENT", { reason: REASON }, ledger, "app.send");
    const verdict = judgeBodyEnd(COMPLETED, ledger);

    assert.equal(verdict.kind, "UNLOOKED_MAYBE_OUTCOME");

    if (verdict.kind === "UNLOOKED_MAYBE_OUTCOME") {
      assert.deepEqual(bodyOutcomeEndAnswer(verdict), {
        kind: "UNHANDLED_MAYBE_OUTCOME",
        call: "app.send",
        outcome: "MAYBE_SENT",
      });
    }
  });

  it("wins over a certain failure that nobody looked at, whatever the order of the calls", () => {
    const certainFirst = new OutcomeLedger();

    makeOutcome("NOT_SENT", { reason: CERTAIN_REASON }, certainFirst, "app.send");
    makeOutcome("MAYBE_STARTED", { reason: REASON }, certainFirst, "app.start");
    assert.equal(judgeBodyEnd(COMPLETED, certainFirst).kind, "UNLOOKED_MAYBE_OUTCOME");

    const maybeFirst = new OutcomeLedger();

    makeOutcome("MAYBE_STARTED", { reason: REASON }, maybeFirst, "app.start");
    makeOutcome("NOT_SENT", { reason: CERTAIN_REASON }, maybeFirst, "app.send");
    assert.equal(judgeBodyEnd(COMPLETED, maybeFirst).kind, "UNLOOKED_MAYBE_OUTCOME");
  });

  it("counts only the Maybe outcomes", () => {
    const ledger = new OutcomeLedger();

    makeOutcome("NOT_SENT", { reason: CERTAIN_REASON }, ledger, "app.send");
    makeOutcome("MAYBE_SENT", { reason: REASON }, ledger, "app.send");
    makeOutcome("MAYBE_APPLIED", { reason: REASON }, ledger, "app.cancel");

    const verdict = judgeBodyEnd(COMPLETED, ledger);

    assert.equal(verdict.kind, "UNLOOKED_MAYBE_OUTCOME");

    if (verdict.kind === "UNLOOKED_MAYBE_OUTCOME") {
      assert.equal(verdict.count, 2);
      assert.equal(verdict.first.kind, "MAYBE_SENT");
    }
  });

  it("does not end the body when the body looked at it", () => {
    const ledger = new OutcomeLedger();
    const maybe = makeOutcome("MAYBE_SENT", { reason: REASON }, ledger, "app.send");

    assert.equal(maybe.kind, "MAYBE_SENT");
    assert.deepEqual(judgeBodyEnd(COMPLETED, ledger), { kind: "CLEAN" });
  });

  it("leaves a certain failure that nobody looked at as UNHANDLED_FAILED_OUTCOME", () => {
    const ledger = new OutcomeLedger();

    makeOutcome("NOT_SENT", { reason: CERTAIN_REASON }, ledger, "app.send");
    makeOutcome("NOT_COMPLETED", { reason: CERTAIN_REASON }, ledger, "ctx.wait");
    const verdict = judgeBodyEnd(COMPLETED, ledger);

    assert.equal(verdict.kind, "UNLOOKED_FAILED_OUTCOME");
    assert.deepEqual(answerOf(verdict), { kind: "UNHANDLED_FAILED_OUTCOME", call: "app.send", outcome: "NOT_SENT" });
  });

  it("a Maybe that nobody looked at and that the body returns is FAILED_OUTCOME_RETURNED (a keyed Maybe is returnable)", () => {
    const ledger = new OutcomeLedger();
    const maybe = makeOutcome("MAYBE_SENT", { reason: { ...REASON, retry: "SAME_CALL_AGAIN" } }, ledger, "app.sendKeyed");

    assert.equal(judgeBodyEnd(maybe, ledger).kind, "RETURNED_FAILED_OUTCOME");
  });
});

describe("the kinds that count as a Maybe", () => {
  it("are the MAYBE_ kinds of the failed outcome kinds, and no other", () => {
    assert.ok(MAYBE_OUTCOME_KINDS.size > 0);

    for (const kind of FAILED_OUTCOME_KINDS) {
      assert.equal(MAYBE_OUTCOME_KINDS.has(kind), kind.startsWith("MAYBE_"), kind);
    }

    for (const kind of MAYBE_OUTCOME_KINDS) {
      assert.ok(FAILED_OUTCOME_KINDS.has(kind), kind);
    }
  });
});

describe("UNHANDLED_MAYBE_OUTCOME is no process loss code", () => {
  it("is not in PROCESS_LOSS_CODES", () => {
    assert.equal((PROCESS_LOSS_CODES as readonly string[]).includes("UNHANDLED_MAYBE_OUTCOME"), false);
  });
});

function taskWithRetryOn(name: string, on: readonly string[]) {
  // The cast stands for an untyped caller: the type of `on` refuses the code (typing tests v10-29).
  const definition = defineTask({
    name,
    input: h.none(),
    output: h.none(),
    execution: "SHARED_ASYNC",
    timeout: Duration.seconds(30),
    retry: Retry.fixed({ maxAttempts: 3, delay: Duration.seconds(1), on: on as never }),
    retention: Retention.days(7),
  });

  return implement(definition, async () => ok(null));
}

function exponentialTaskWithRetryOn(name: string, on: readonly string[]) {
  const definition = defineTask({
    name,
    input: h.none(),
    output: h.none(),
    execution: "SHARED_ASYNC",
    timeout: Duration.seconds(30),
    retry: Retry.exponential({
      maxAttempts: 3,
      base: Duration.seconds(1),
      maxDelay: Duration.seconds(8),
      jitterPct: 0,
      on: on as never,
    }),
    retention: Retention.days(7),
  });

  return implement(definition, async () => ok(null));
}

function databaseStepWithRetryOn(name: string, on: readonly string[]) {
  const definition = defineDatabaseStepTask({
    name,
    input: h.none(),
    output: h.none(),
    timeout: Duration.seconds(5),
    retry: Retry.fixed({ maxAttempts: 3, delay: Duration.seconds(1), on: on as never }),
  });

  return implement(definition, async () => ok(null));
}

describe("check refuses a retry policy that names UNHANDLED_MAYBE_OUTCOME", () => {
  it("refuses a fixed policy of a task, with the subject and the severity", () => {
    const res = check(Definitions({ tasks: [taskWithRetryOn("maybe_fixed", ["UNHANDLED_MAYBE_OUTCOME"])] }));

    assert.equal(res.kind, "ERR");
    assert.equal(res.error.subject.call, "CHECK");
    assert.equal(res.error.problems.length, 1);
    assert.equal(res.error.problems[0].code, "RETRY_ON_UNHANDLED_MAYBE_OUTCOME");
    assert.equal(res.error.problems[0].severity, "PROBLEM");
    assert.equal(res.error.problems[0].subject.text, "task maybe_fixed");
  });

  it("refuses an exponential policy of a task", () => {
    const res = check(Definitions({ tasks: [exponentialTaskWithRetryOn("maybe_exp", ["UNHANDLED_MAYBE_OUTCOME"])] }));

    assert.equal(res.kind, "ERR");
    assert.deepEqual(res.error.problems.map((p) => p.code), ["RETRY_ON_UNHANDLED_MAYBE_OUTCOME"]);
  });

  it("refuses the policy of a database step task", () => {
    const res = check(Definitions({ tasks: [databaseStepWithRetryOn("maybe_step", ["UNHANDLED_MAYBE_OUTCOME"])] }));

    assert.equal(res.kind, "ERR");
    assert.equal(res.error.problems[0].code, "RETRY_ON_UNHANDLED_MAYBE_OUTCOME");
    assert.equal(res.error.problems[0].subject.text, "task maybe_step");
  });

  it("gives one problem for each task that names it, and none for a task that does not", () => {
    const res = check(
      Definitions({
        tasks: [
          taskWithRetryOn("first_maybe", ["TASK_TIMEOUT", "UNHANDLED_MAYBE_OUTCOME"]),
          taskWithRetryOn("plain", ["UNHANDLED_FAILED_OUTCOME", "FAILED_OUTCOME_RETURNED"]),
          taskWithRetryOn("second_maybe", ["UNHANDLED_MAYBE_OUTCOME"]),
        ],
      }),
    );

    assert.equal(res.kind, "ERR");
    assert.deepEqual(res.error.problems.map((p) => p.subject.text), ["task first_maybe", "task second_maybe"]);
  });

  it("passes a policy that names the other forgotten-outcome codes", () => {
    const res = check(Definitions({ tasks: [taskWithRetryOn("plain", ["UNHANDLED_FAILED_OUTCOME", "FAILED_OUTCOME_RETURNED"])] }));

    assert.equal(res.kind, "OK", res.kind === "OK" ? "" : JSON.stringify(res.error.problems));
  });
});

describe("Perennial.create refuses a retry policy that names UNHANDLED_MAYBE_OUTCOME", () => {
  it("gives INVALID_CONFIG with the problem, before it opens a connection", () => {
    const res = Perennial.create(Definitions({ tasks: [taskWithRetryOn("maybe_create", ["UNHANDLED_MAYBE_OUTCOME"])] }), {
      database: { url: "postgresql://postgres:secret@127.0.0.1:5432/perennial_test" },
    });

    assert.equal(res.kind, "ERR");
    assert.equal(res.error.kind, "INVALID_CONFIG");
    assert.equal(res.error.subject.call, "CREATE");
    assert.deepEqual(res.error.problems.map((p) => p.code), ["RETRY_ON_UNHANDLED_MAYBE_OUTCOME"]);
    assert.equal(res.error.problems[0].subject.text, "task maybe_create");
  });
});
