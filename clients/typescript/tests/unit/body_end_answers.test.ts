// The answer of the client for the end of a task body, before it reaches the addon: one built-in code for each way
// that a value does not fit. No addon and no database.

import assert from "node:assert/strict";
import { describe, it } from "node:test";

import { OutcomeLedger } from "../../horsies/src/api/outcomes.ts";
import { encodeTaskResultToNativeAnswer, storedInputUnreadableAnswer } from "../../horsies/src/v9/app.ts";
import { err, ok } from "../../horsies/src/v9/results.ts";
import { h } from "../../horsies/src/v9/schema.ts";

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
    assert.match(answer.errorMessage ?? "", /expected safe integer/);
  });

  it("a value that cannot be encoded is RETURN_TYPE_MISMATCH", () => {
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
