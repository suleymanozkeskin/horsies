// The answer of the client for the end of a task body, before it reaches the addon: one built-in code for each way
// that a value does not fit. No addon and no database.

import assert from "node:assert/strict";
import { describe, it } from "node:test";

import { makeDeclaredError, makeOutcome, OutcomeLedger } from "../../horsies/src/api/outcomes.ts";
import { encodeDurableResultToNativeAnswer, encodeTaskResultToNativeAnswer, storedInputUnreadableAnswer } from "../../horsies/src/engine/app.ts";
import { err, ok } from "../../horsies/src/engine/results.ts";
import { h } from "../../horsies/src/engine/schema.ts";

describe("the answer for the end of a task body", () => {
  it("a value that fits is OK with its bytes", () => {
    const answer = encodeTaskResultToNativeAnswer(ok(3), h.int(), [], new OutcomeLedger());

    assert.equal(answer.kind, "OK");
    assert.deepEqual(answer.output, new TextEncoder().encode("3"));
  });

  it("a value of the wrong type is RETURN_TYPE_MISMATCH and carries no output", () => {
    const answer = encodeTaskResultToNativeAnswer(ok("x"), h.int(), [], new OutcomeLedger());

    assert.equal(answer.kind, "DECLARED_ERROR");
    assert.equal(answer.errorCode, "RETURN_TYPE_MISMATCH");
    assert.equal(answer.output, undefined);
    assert.equal(answer.errorMessage, "the return value does not fit the declared type: $: expected safe integer, got string");
  });

  it("a number that is not finite is RETURN_VALUE_NOT_STORABLE, in a task and in a durable function", () => {
    for (const value of [Number.NaN, Number.POSITIVE_INFINITY]) {
      const task = encodeTaskResultToNativeAnswer(ok(value), h.float(), [], new OutcomeLedger());
      const durable = encodeDurableResultToNativeAnswer(ok(value), h.float(), [], new OutcomeLedger());

      assert.equal(task.errorCode, "RETURN_VALUE_NOT_STORABLE");
      assert.deepEqual([durable.kind, durable.errorCode], ["RETURN_REFUSED", "RETURN_VALUE_NOT_STORABLE"]);
    }
  });

  it("a durable function that returns another type or no result is refused with its reason", () => {
    const ends = [ok("x"), "text"].map((returned) => encodeDurableResultToNativeAnswer(returned, h.int(), [], new OutcomeLedger()));

    assert.deepEqual(ends.map((end) => [end.kind, end.errorCode]), [
      ["RETURN_REFUSED", "RETURN_TYPE_MISMATCH"],
      ["RETURN_REFUSED", "RETURN_NOT_A_TASK_RESULT"],
    ]);
  });

  it("a value of another kind that has no text is RETURN_TYPE_MISMATCH", () => {
    const answer = encodeTaskResultToNativeAnswer(ok(new Date("invalid")), h.instant(), [], new OutcomeLedger());

    assert.equal(answer.errorCode, "RETURN_TYPE_MISMATCH");
  });

  it("a return value that does not fit an enum schema stores no part of the refused value", () => {
    const answer = encodeTaskResultToNativeAnswer(ok("secretMARKS"), h.enumOf(["OK"]), [], new OutcomeLedger());

    assert.equal(answer.errorCode, "RETURN_TYPE_MISMATCH");
    assert.doesNotMatch(answer.errorMessage ?? "", /secretMARKS/u);
  });

  it("a declared error value with no string kind is RETURN_TYPE_MISMATCH", () => {
    const answer = encodeTaskResultToNativeAnswer(err({ nokind: 1 } as never), h.int(), [], new OutcomeLedger());

    assert.equal(answer.errorCode, "RETURN_TYPE_MISMATCH");
  });

  it("a body that returns nothing is RETURN_NOT_A_TASK_RESULT", () => {
    for (const nothing of [undefined, null, 4, "text"]) {
      const answer = encodeTaskResultToNativeAnswer(nothing, h.int(), [], new OutcomeLedger());

      assert.equal(answer.kind, "DECLARED_ERROR");
      assert.equal(answer.errorCode, "RETURN_NOT_A_TASK_RESULT");
    }
  });

  it("a malformed returned failed outcome without a valid reason is refused, not sent without a cause", () => {
    const answer = encodeTaskResultToNativeAnswer({ kind: "NOT_SENT" }, h.int(), [], new OutcomeLedger());

    assert.equal(answer.kind, "DECLARED_ERROR");
    assert.equal(answer.errorCode, "RETURN_NOT_A_TASK_RESULT");
  });

  it("a declared error object returned directly is a returned declared-error cause", () => {
    const ledger = new OutcomeLedger();
    const declared = makeDeclaredError("WHY", { secret: "hidden" }, ledger, "STEP");
    const answer = encodeTaskResultToNativeAnswer(declared, h.int(), [], ledger);

    assert.equal(answer.kind, "FAILED_OUTCOME_RETURNED");
    assert.equal(answer.reasonCode, "WHY");
    const data = answer.kind === "FAILED_OUTCOME_RETURNED" ? answer.errorData : undefined;
    assert.ok(data !== undefined && data !== null);
    const envelope = JSON.parse(new TextDecoder().decode(data)) as Record<string, unknown>;
    assert.equal(envelope["kind"], "DECLARED_ERROR");
    assert.equal(envelope["code"], "WHY");
    assert.match(String(envelope["data_text"]), /hidden/);
  });

  it("a returned failed outcome whose cause nests deeper than the stored JSON bound is refused", () => {
    let cause: Record<string, unknown> = { kind: "FAILED_OUTCOME", code: "NOT_SENT", detail: "innermost" };

    for (let level = 0; level < 400; level += 1) {
      cause = { kind: "FAILED_OUTCOME_RETURNED", detail: "nested", cause };
    }

    const returned = {
      kind: "NOT_SENT",
      reason: {
        kind: "NOT_SENT",
        retry: "NO",
        subject: { call: "SEND" },
        code: "FAILED_OUTCOME_RETURNED",
        cause,
      },
    };

    assert.throws(
      () => encodeTaskResultToNativeAnswer(returned, h.int(), [], new OutcomeLedger()),
      /nests deeper than 300 levels/,
    );
  });

  it("a StopRequested returned by a task body encodes as kind STOP_REQUESTED", () => {
    const ledger = new OutcomeLedger();

    const stop = makeOutcome(
      "STOP_REQUESTED",
      { cause: "WORKER_DRAINING", requestedAt: new Date("2026-12-22T00:00:00.000Z") },
      ledger,
      "attempt.stopRequest",
    );

    const answer = encodeTaskResultToNativeAnswer(stop, h.int(), [], ledger);

    assert.deepEqual(answer, { kind: "STOP_REQUESTED" });
  });

  it("a stored input that does not decode is STORED_INPUT_UNREADABLE", () => {
    const answer = storedInputUnreadableAnswer({
      kind: "VALUE_DOES_NOT_FIT",
      path: "$.x",
      expected: "safe integer",
      message: "$.x: expected safe integer",
    });

    assert.equal(answer.kind, "DECLARED_ERROR");
    assert.equal(answer.errorCode, "STORED_INPUT_UNREADABLE");
    assert.match(answer.errorMessage ?? "", /\$\.x: expected safe integer/);
  });
});
