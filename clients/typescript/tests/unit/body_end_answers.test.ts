// The answer of the client for the end of a task body, before it reaches the addon: one built-in code for each way
// that a value does not fit. No addon and no database.

import assert from "node:assert/strict";
import { describe, it } from "node:test";

import { makeDeclaredError, makeOutcome, OutcomeLedger } from "../../perennial/src/api/outcomes.ts";
import { encodeDurableResultToNativeAnswer, encodeTaskResultToNativeAnswer, storedInputUnreadableAnswer } from "../../perennial/src/engine/app.ts";
import { defineError } from "../../perennial/src/engine/definitions.ts";
import { err, ok } from "../../perennial/src/engine/results.ts";
import { h } from "../../perennial/src/engine/schema.ts";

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

  it("a declared error with no data schema refuses extra members with RETURN_TYPE_MISMATCH, names the error, leaks no key, and never calls JSON.stringify or toJSON", () => {
    const Plain = defineError("PLAIN");
    let toJsonCalled = false;
    let stringifyCalls = 0;
    const origStringify = JSON.stringify;

    JSON.stringify = ((...args: Parameters<typeof JSON.stringify>) => {
      stringifyCalls += 1;

      return origStringify(...args);
    }) as typeof JSON.stringify;

    try {
      const withExtra = {
        kind: "PLAIN",
        secretExtraKey: {
          bad: Number.NaN,
          toJSON() {
            toJsonCalled = true;

            return 1;
          },
        },
      };

      const task = encodeTaskResultToNativeAnswer({ kind: "ERR", error: withExtra }, h.int(), [Plain], new OutcomeLedger());
      const durable = encodeDurableResultToNativeAnswer({ kind: "ERR", error: withExtra }, h.int(), [Plain], new OutcomeLedger());

      assert.equal(task.kind, "DECLARED_ERROR");
      assert.equal(task.errorCode, "RETURN_TYPE_MISMATCH");
      assert.equal(task.errorData, undefined);
      assert.match(task.errorMessage ?? "", /the data of the declared error PLAIN/u);
      assert.match(task.errorMessage ?? "", /\$\[entry 0\]/u);
      assert.doesNotMatch(task.errorMessage ?? "", /secretExtraKey/u);

      assert.equal(durable.kind, "RETURN_REFUSED");
      assert.equal(durable.errorCode, "RETURN_TYPE_MISMATCH");
      assert.match(durable.message ?? "", /the data of the declared error PLAIN/u);
      assert.match(durable.message ?? "", /\$\[entry 0\]/u);
      assert.doesNotMatch(durable.message ?? "", /secretExtraKey/u);

      assert.equal(toJsonCalled, false, "toJSON must never run on refused undeclared error members");
      assert.equal(stringifyCalls, 0, "JSON.stringify must never run on user error data");

      const validPlain = encodeTaskResultToNativeAnswer(err(Plain()), h.int(), [Plain], new OutcomeLedger());
      const validDurable = encodeDurableResultToNativeAnswer(err(Plain()), h.int(), [Plain], new OutcomeLedger());
      const withUndefined = encodeTaskResultToNativeAnswer({ kind: "ERR", error: { kind: "PLAIN", ignored: undefined } }, h.int(), [Plain], new OutcomeLedger());

      assert.deepEqual(validPlain, { kind: "DECLARED_ERROR", errorCode: "PLAIN" });
      assert.deepEqual(validDurable, { kind: "FAILED", errorCode: "PLAIN" });
      assert.deepEqual(withUndefined, { kind: "DECLARED_ERROR", errorCode: "PLAIN" });

      const undeclaredTask = encodeTaskResultToNativeAnswer({ kind: "ERR", error: { kind: "OTHER", secret: 1 } }, h.int(), [Plain], new OutcomeLedger());
      const undeclaredDurable = encodeDurableResultToNativeAnswer({ kind: "ERR", error: { kind: "OTHER", secret: 1 } }, h.int(), [Plain], new OutcomeLedger());

      assert.equal(undeclaredTask.kind, "DECLARED_ERROR");
      assert.equal(undeclaredTask.errorCode, "RETURN_TYPE_MISMATCH");
      assert.equal(undeclaredTask.errorData, undefined);
      assert.match(undeclaredTask.errorMessage ?? "", /does not declare the error code OTHER/u);

      assert.equal(undeclaredDurable.kind, "RETURN_REFUSED");
      assert.equal(undeclaredDurable.errorCode, "RETURN_TYPE_MISMATCH");
      assert.match(undeclaredDurable.message ?? "", /does not declare the error code OTHER/u);
      assert.equal(stringifyCalls, 0, "JSON.stringify must never run on undeclared error code data");
    } finally {
      JSON.stringify = origStringify;
    }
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
