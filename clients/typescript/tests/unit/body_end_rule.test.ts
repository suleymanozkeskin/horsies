// The end-of-body rule of API v10 (pure): what `judgeBodyEnd` says about the failed outcomes of a body.

import assert from "node:assert/strict";
import { describe, it } from "node:test";

import { ignoreOutcome, makeDeclaredError, makeOutcome, OutcomeLedger } from "../../perennial/src/api/outcomes.ts";
import { decodeDeclaredOrSystemErrorOutcome } from "../../perennial/src/engine/app.ts";
import { bodyOutcomeEndAnswer, judgeBodyEnd, returnedOutcomeAnswer } from "../../perennial/src/engine/body_end.ts";
import type { BodyEndVerdict, BodyOutcomeEndAnswer } from "../../perennial/src/engine/body_end.ts";
import { reviveDeclaredOrSystemError } from "../../perennial/src/engine/schema.ts";
import { Instant } from "../../perennial/src/engine/value_kinds.ts";

function answerOf(verdict: BodyEndVerdict): BodyOutcomeEndAnswer {
  if (verdict.kind === "CLEAN" || verdict.kind === "RETURNED_FAILED_OUTCOME") {
    throw new Error(`the body looked at each outcome: ${verdict.kind}`);
  }

  return bodyOutcomeEndAnswer(verdict);
}

/** The bridge answer of a body that returned `outcome`. */
function answerOfReturned(outcome: object, ledger: OutcomeLedger): BodyOutcomeEndAnswer {
  const verdict = judgeBodyEnd(outcome, ledger);

  if (verdict.kind !== "RETURNED_FAILED_OUTCOME") {
    throw new Error(`the body returned a failed outcome, got ${verdict.kind}`);
  }

  return returnedOutcomeAnswer(outcome, verdict);
}

/** The error data that the bridge answer of a body that returned `outcome` carries. */
function dataOfReturned(outcome: object, ledger: OutcomeLedger): Uint8Array {
  const answer = answerOfReturned(outcome, ledger);

  if (answer.kind !== "FAILED_OUTCOME_RETURNED" || answer.errorData === undefined) {
    throw new Error(`the answer carries error data, got ${answer.kind}`);
  }

  return answer.errorData;
}

const MEBIBYTE_TEXT = "x".repeat(1024 * 1024);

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
    assert.deepEqual(judgeBodyEnd({ kind: "OK", value: 1 }, ledger), { kind: "CLEAN" });
  });

  it("a failed outcome that nobody looked at is UNHANDLED_FAILED_OUTCOME", () => {
    const ledger = new OutcomeLedger();

    makeOutcome("NOT_SENT", { reason: REASON }, ledger, "app.send");
    const verdict = judgeBodyEnd({ kind: "OK", value: 1 }, ledger);

    assert.equal(verdict.kind, "UNLOOKED_FAILED_OUTCOME");
    assert.deepEqual(answerOf(verdict), { kind: "UNHANDLED_FAILED_OUTCOME", call: "app.send", outcome: "NOT_SENT" });
  });

  it("a declared error that nobody looked at is UNHANDLED_FAILED_OUTCOME, like an unlooked NOT_COMPLETED", () => {
    const ledger = new OutcomeLedger();

    makeDeclaredError("OUT_OF_STOCK", {}, ledger, "STEP (declared error OUT_OF_STOCK)");
    const verdict = judgeBodyEnd({ kind: "OK", value: 1 }, ledger);

    assert.equal(verdict.kind, "UNLOOKED_FAILED_OUTCOME");
    assert.deepEqual(answerOf(verdict), {
      kind: "UNHANDLED_FAILED_OUTCOME",
      call: "STEP (declared error OUT_OF_STOCK)",
      outcome: "OUT_OF_STOCK",
    });
  });

  it("a declared error that the body looked at is clean", () => {
    const ledger = new OutcomeLedger();
    const error = makeDeclaredError("OUT_OF_STOCK", { sku: "a" }, ledger, "STEP");

    assert.equal(error.kind, "OUT_OF_STOCK");
    assert.deepEqual(judgeBodyEnd({ kind: "OK", value: 1 }, ledger), { kind: "CLEAN" });
  });

  it("reading kind counts as looking at the outcome", () => {
    const ledger = new OutcomeLedger();
    const outcome = makeOutcome("NOT_SENT", { reason: REASON }, ledger, "app.send");

    assert.equal(outcome.kind, "NOT_SENT");
    assert.deepEqual(judgeBodyEnd({ kind: "OK", value: 1 }, ledger), { kind: "CLEAN" });
  });

  it("ignore counts as looking at the outcome", () => {
    const ledger = new OutcomeLedger();

    ignoreOutcome(makeOutcome("MAYBE_SENT", { reason: REASON }, ledger, "app.send"));
    assert.deepEqual(judgeBodyEnd({ kind: "OK", value: 1 }, ledger), { kind: "CLEAN" });
  });

  for (const [name, failed] of [
    ["a failed outcome", (ledger: OutcomeLedger) => makeOutcome("NOT_COMPLETED", { reason: REASON }, ledger, "ctx.wait")],
    ["a declared error", (ledger: OutcomeLedger) => makeDeclaredError("OUT_OF_STOCK", {}, ledger, "STEP")],
  ] as const) {
    it(`ignore of the named answer of a wait drops ${name} in it`, () => {
      const ledger = new OutcomeLedger();

      ignoreOutcome(makeOutcome("FIRST", { member: "second", answer: failed(ledger) }, ledger, "ctx.waitFirst"));
      assert.deepEqual(judgeBodyEnd({ kind: "OK", value: 1 }, ledger), { kind: "CLEAN" });
    });

    it(`ignore of the list answer of a wait drops ${name} in it`, () => {
      const ledger = new OutcomeLedger();

      ignoreOutcome(makeOutcome("FIRST_OF_LIST", { index: 1, answer: failed(ledger) }, ledger, "ctx.waitFirstList"));
      assert.deepEqual(judgeBodyEnd({ kind: "OK", value: 1 }, ledger), { kind: "CLEAN" });
    });
  }

  it("a look at the named answer of a wait is no look at the failed outcome in it", () => {
    const ledger = new OutcomeLedger();
    const answer = makeOutcome("NOT_COMPLETED", { reason: REASON }, ledger, "ctx.wait");
    const first = makeOutcome("FIRST", { member: "first", answer }, ledger, "ctx.waitFirst");

    assert.equal(first.kind, "FIRST");
    assert.equal(judgeBodyEnd({ kind: "OK", value: 1 }, ledger).kind, "UNLOOKED_FAILED_OUTCOME");
  });

  it("a returned failed outcome is FAILED_OUTCOME_RETURNED and names the call that made it and its reason code", () => {
    const ledger = new OutcomeLedger();
    const outcome = makeOutcome("NOT_SENT", { reason: REASON }, ledger, "app.send");
    const verdict = judgeBodyEnd(outcome, ledger);

    assert.deepEqual(verdict, {
      kind: "RETURNED_FAILED_OUTCOME",
      outcomeKind: "NOT_SENT",
      call: "app.send",
      reasonCode: "DATABASE_UNREACHABLE",
    });
    const { kind, call, outcome: outcomeKind, ...rest } = answerOfReturned(outcome, ledger);

    assert.deepEqual([kind, call, outcomeKind], ["FAILED_OUTCOME_RETURNED", "app.send", "NOT_SENT"]);
    assert.equal("reasonCode" in rest && rest.reasonCode, "DATABASE_UNREACHABLE");
  });

  // 257 MiB is above the stored maximum; 1024 MiB is also past the longest string of the runtime.
  for (const mebibytes of [257, 1024]) {
    it(`a returned declared error with ${mebibytes} MiB of data names the outcome and sends no data`, () => {
      const ledger = new OutcomeLedger();
      const rows = Array.from({ length: mebibytes }, () => MEBIBYTE_TEXT);
      const error = makeDeclaredError("TOO_MUCH", { rows }, ledger, "STEP");

      const { kind, ...names } = answerOfReturned(error, ledger);

      assert.equal(kind, "RETURNED_CAUSE_ABOVE_STORED_MAXIMUM");
      assert.deepEqual(Object.keys(names).sort(), ["call", "outcome", "reasonCode"]);
      assert.equal("reasonCode" in names && names.reasonCode, "TOO_MUCH");
    });
  }

  it("a returned NOT_COMPLETED whose system failure has no detail names its reason code", () => {
    const ledger = new OutcomeLedger();
    const reason = { kind: "BUILT_IN_FAILURE", code: "UNHANDLED_EXCEPTION", retry: "NEVER", subject: {}, endedAt: Instant.fromDate(new Date(0)) };
    const outcome = makeOutcome("NOT_COMPLETED", { reason }, ledger, "ctx.runStep");

    assert.deepEqual(judgeBodyEnd(outcome, ledger), {
      kind: "RETURNED_FAILED_OUTCOME",
      outcomeKind: "NOT_COMPLETED",
      call: "ctx.runStep",
      reasonCode: "UNHANDLED_EXCEPTION",
    });
  });

  it("a returned failed outcome carries its reason code and canonical cause in error_data", () => {
    const ledger = new OutcomeLedger();

    const outcome = makeOutcome(
      "NOT_COMPLETED",
      {
        reason: {
          kind: "FAILED_OUTCOME_RETURNED",
          code: "FAILED_OUTCOME_RETURNED",
          retry: "NEVER",
          subject: { call: "RUN_CHILD" },
          detail: "the code returned the failed outcome NotCompleted (UNHANDLED_EXCEPTION) of the call RUN_STEP",
          endedAt: Instant.fromDate(new Date(0)),
          cause: { kind: "FAILED_OUTCOME", code: "UNHANDLED_EXCEPTION" },
        },
      },
      ledger,
      "ctx.run_child",
    );

    const data = dataOfReturned(outcome, ledger);

    const envelope = JSON.parse(new TextDecoder().decode(data)) as Record<string, unknown>;

    assert.equal(envelope["v"], 1);
    assert.equal(envelope["kind"], "FAILED_OUTCOME");
    assert.equal(envelope["code"], "FAILED_OUTCOME_RETURNED");
    assert.deepEqual(envelope["cause"], {
      v: 1,
      kind: "FAILED_OUTCOME",
      outcome: "FailedOutcome",
      code: "UNHANDLED_EXCEPTION",
      message: null,
      data_text: null,
      ended_at_micros: null,
      cause: null,
    });
  });

  it("a reader decodes a nested returned failed outcome cause into the typed reason", () => {
    const ledger = new OutcomeLedger();

    const outcome = makeOutcome(
      "NOT_COMPLETED",
      {
        reason: {
          kind: "FAILED_OUTCOME_RETURNED",
          code: "FAILED_OUTCOME_RETURNED",
          retry: "NEVER",
          subject: { call: "RUN_CHILD" },
          detail: "outer text",
          endedAt: Instant.fromDate(new Date(0)),
          cause: {
            kind: "FAILED_OUTCOME_RETURNED",
            detail: "inner text",
            cause: {
              kind: "DECLARED_ERROR",
              code: "WHY",
              data: { text: JSON.stringify({ reason: "nested" }), sizeBytes: JSON.stringify({ reason: "nested" }).length },
            },
          },
        },
      },
      ledger,
      "ctx.run_child",
    );

    const data = dataOfReturned(outcome, ledger);

    const revived = reviveDeclaredOrSystemError(
      "FAILED_OUTCOME_RETURNED",
      "core message",
      JSON.parse(new TextDecoder().decode(data)),
      [],
      Instant.fromDate(new Date(0)),
    );

    assert.equal(revived.ok, true);

    if (!revived.ok) {
      return;
    }

    const revivedOutcome = revived.value as {
      readonly kind: string;
      readonly reason: {
        readonly kind: string;
        readonly cause: {
          readonly kind: string;
          readonly detail: string;
          readonly cause: {
            readonly kind: string;
            readonly detail: string;
            readonly cause: { readonly kind: string; readonly code: string; readonly data: { readonly text: string } };
          };
        };
      };
    };

    assert.equal(revivedOutcome.kind, "NOT_COMPLETED");
    assert.equal(revivedOutcome.reason.kind, "FAILED_OUTCOME_RETURNED");
    assert.equal(revivedOutcome.reason.cause.kind, "FAILED_OUTCOME_RETURNED");
    assert.equal(revivedOutcome.reason.cause.detail, "outer text");
    assert.equal(revivedOutcome.reason.cause.cause.kind, "FAILED_OUTCOME_RETURNED");
    assert.equal(revivedOutcome.reason.cause.cause.detail, "inner text");
    assert.equal(revivedOutcome.reason.cause.cause.cause.kind, "DECLARED_ERROR");
    assert.equal(revivedOutcome.reason.cause.cause.cause.code, "WHY");
    assert.equal(revivedOutcome.reason.cause.cause.cause.data.text, JSON.stringify({ reason: "nested" }));
  });

  it("an unlooked failed outcome wins over a returned one, as in the Python client", () => {
    const ledger = new OutcomeLedger();

    makeOutcome("NOT_READ", { reason: REASON }, ledger, "app.input");
    const returned = makeOutcome("NOT_SENT", { reason: REASON }, ledger, "app.send");
    const verdict = judgeBodyEnd(returned, ledger);

    assert.equal(verdict.kind, "UNLOOKED_FAILED_OUTCOME");
    assert.deepEqual(answerOf(verdict), { kind: "UNHANDLED_FAILED_OUTCOME", call: "app.input", outcome: "NOT_READ" });
  });

  it("an unlooked Maybe wins over a returned failed outcome, as in the Python client", () => {
    const ledger = new OutcomeLedger();

    makeOutcome("MAYBE_SENT", { reason: REASON }, ledger, "app.send");
    const returned = makeOutcome("NOT_READ", { reason: REASON }, ledger, "app.input");

    assert.equal(judgeBodyEnd(returned, ledger).kind, "UNLOOKED_MAYBE_OUTCOME");
  });

  it("an Err with a declared error ends the body as the author chose", () => {
    const ledger = new OutcomeLedger();
    const declared = makeOutcome("ERR", { error: { kind: "CARD_DECLINED" } }, undefined, "err");

    assert.deepEqual(judgeBodyEnd(declared, ledger), { kind: "CLEAN" });
  });

  it("an Err that holds a reason of Perennial is a returned failed outcome", () => {
    const ledger = new OutcomeLedger();
    const failed = makeOutcome("ERR", { error: REASON }, ledger, "ctx.record");

    assert.equal(judgeBodyEnd(failed, ledger).kind, "RETURNED_FAILED_OUTCOME");
  });

  it("an answer that is not a failure is never a returned failed outcome", () => {
    const ledger = new OutcomeLedger();
    const answer = makeOutcome("KEY_CONFLICT", { run: 1 }, ledger, "app.sendKeyed");

    assert.deepEqual(judgeBodyEnd(answer, ledger), { kind: "CLEAN" });
  });

  it("a declared error object returned directly is a returned declared-error outcome", () => {
    const ledger = new OutcomeLedger();
    const declared = makeDeclaredError("WHY", { secret: "hidden" }, ledger, "STEP");

    assert.deepEqual(judgeBodyEnd(declared, ledger), {
      kind: "RETURNED_FAILED_OUTCOME",
      outcomeKind: "WHY",
      call: "STEP",
      reasonCode: "WHY",
    });
  });

  it("a returned cause envelope refuses unknown reason codes, missing declared data, and a deep cause", () => {
    const endedAt = Instant.fromDate(new Date(0));

    const unknown = reviveDeclaredOrSystemError(
      "FAILED_OUTCOME_RETURNED",
      "outer",
      { v: 1, kind: "FAILED_OUTCOME", code: "NOT_A_REAL_CODE", message: "x", data_text: null, ended_at_micros: null, cause: null },
      [],
      endedAt,
    );

    assert.equal(unknown.ok, false);

    const declaredWithoutData = reviveDeclaredOrSystemError(
      "FAILED_OUTCOME_RETURNED",
      "outer",
      { v: 1, kind: "DECLARED_ERROR", code: "WHY", message: null, data_text: null, ended_at_micros: null, cause: null },
      [],
      endedAt,
    );

    assert.equal(declaredWithoutData.ok, false);

    const missing = reviveDeclaredOrSystemError("FAILED_OUTCOME_RETURNED", "outer", undefined, [], endedAt);

    assert.equal(missing.ok, false);

    let cause: Record<string, unknown> = {
      v: 1,
      kind: "DECLARED_ERROR",
      code: "WHY",
      message: null,
      data_text: "{}",
      ended_at_micros: null,
      cause: null,
    };

    for (let index = 0; index < 400; index += 1) {
      cause = {
        v: 1,
        kind: "FAILED_OUTCOME",
        code: "FAILED_OUTCOME_RETURNED",
        message: "nested",
        data_text: null,
        ended_at_micros: null,
        cause,
      };
    }

    const deep = reviveDeclaredOrSystemError("FAILED_OUTCOME_RETURNED", "outer", cause, [], endedAt);

    assert.equal(deep.ok, false);
  });

  it("a declared error with no encoded data member has no data, and never null", () => {
    const ledger = new OutcomeLedger();
    const declared = makeDeclaredError("OUT_OF_STOCK", {}, ledger, "STEP");

    assert.equal("data" in declared, false);
  });

  it("an untyped read of FAILED_OUTCOME_RETURNED gives the typed returned reason and invalid data is NOT_READ", () => {
    const envelope = new TextEncoder().encode(
      JSON.stringify({
        v: 1,
        kind: "FAILED_OUTCOME",
        code: "UNHANDLED_EXCEPTION",
        message: "boom",
        data_text: null,
        ended_at_micros: null,
        cause: null,
      }),
    );

    const typed = decodeDeclaredOrSystemErrorOutcome(
      "FAILED_OUTCOME_RETURNED",
      "outer",
      envelope,
      [],
      Instant.fromDate(new Date(0)),
      true,
      "WAIT",
      undefined,
    );

    assert.equal(typed.ok, true);

    if (typed.ok) {
      const outcome = typed.value as {
        readonly kind: string;
        readonly reason: { readonly kind: string; readonly cause: { readonly kind: string; readonly code: string } };
      };

      assert.equal(outcome.kind, "NOT_COMPLETED");
      assert.equal(outcome.reason.kind, "FAILED_OUTCOME_RETURNED");
      assert.equal(outcome.reason.cause.kind, "FAILED_OUTCOME");
      assert.equal(outcome.reason.cause.code, "UNHANDLED_EXCEPTION");
    }

    const invalid = decodeDeclaredOrSystemErrorOutcome(
      "FAILED_OUTCOME_RETURNED",
      "outer",
      new TextEncoder().encode("not json"),
      [],
      Instant.fromDate(new Date(0)),
      true,
      "WAIT",
      undefined,
    );

    assert.equal(invalid.ok, false);
  });
});
