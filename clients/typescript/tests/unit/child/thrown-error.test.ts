// The exception record of a thrown value: an `Error`, its cause chain, the text cuts, a `ZodError` summary, and each
// type rule of a value that is not an `Error`.

import assert from "node:assert/strict";
import { describe, test } from "node:test";

import { z } from "zod";

import {
  EXCEPTION_CUT_MARK,
  MAX_EXCEPTION_TEXT_BYTES,
  MAX_TRACEBACK_BYTES,
  MIN_STORED_SIZE,
} from "../../../horsies/src/_catalog/codec_bounds.ts";
import {
  boundBytes,
  CAUSE_SEPARATOR,
  cutExceptionText,
  MAX_CAUSE_LINKS,
  thrownRecord,
} from "../../../horsies/src/child/thrown-error.ts";

class MyFailure {
  readonly reason = "declined";
}

function utf8Length(text: string): number {
  return new TextEncoder().encode(text).length;
}

describe("the record of a thrown Error", () => {
  test("the name, the message, a repr equal to the message, and the stack", () => {
    const error = new TypeError("x is not a function");
    const record = thrownRecord(error);

    assert.equal(record.type, "TypeError");
    assert.equal(record.message, "x is not a function");
    assert.equal(record.repr, record.message);
    assert.equal(record.traceback, error.stack);
  });

  test("the stack of each cause follows the stack of the error", () => {
    const root = new RangeError("the pool is full");
    const error = new Error("the charge failed", { cause: root });
    const record = thrownRecord(error);

    assert.equal(record.traceback, `${String(error.stack)}${CAUSE_SEPARATOR}${String(root.stack)}`);
  });

  test("a cause chain is cut at 64 links, and a cycle ends it", () => {
    let error = new Error("link 0");

    for (let index = 1; index <= MAX_CAUSE_LINKS + 5; index += 1) {
      error = new Error(`link ${String(index)}`, { cause: error });
    }

    const long = thrownRecord(error).traceback;

    assert.equal(long.split(CAUSE_SEPARATOR).length, MAX_CAUSE_LINKS);
    assert.match(long, /older causes not shown/u);

    const first = new Error("first");
    const second = new Error("second", { cause: first });

    Object.defineProperty(first, "cause", { value: second });
    assert.equal(thrownRecord(second).traceback.split(CAUSE_SEPARATOR).length, 2);
  });

  test("a text at its bound is kept whole", () => {
    const error = new Error("é".repeat(MAX_EXCEPTION_TEXT_BYTES / 2));

    error.stack = "ğ".repeat(MAX_TRACEBACK_BYTES / 2);

    const record = thrownRecord(error);

    assert.equal(record.message, "é".repeat(MAX_EXCEPTION_TEXT_BYTES / 2));
    assert.equal(record.traceback, "ğ".repeat(MAX_TRACEBACK_BYTES / 2));
  });

  test("a text one byte over its bound is cut, with the mark inside the bound", () => {
    const error = new Error("x".repeat(MAX_EXCEPTION_TEXT_BYTES + 1));

    error.stack = "y".repeat(MAX_TRACEBACK_BYTES + 1);

    const record = thrownRecord(error);

    assert.equal(utf8Length(record.message), MAX_EXCEPTION_TEXT_BYTES);
    assert.equal(record.message, `${"x".repeat(MAX_EXCEPTION_TEXT_BYTES - EXCEPTION_CUT_MARK.length)}${EXCEPTION_CUT_MARK}`);
    assert.equal(record.repr, record.message);
    assert.equal(utf8Length(record.traceback), MAX_TRACEBACK_BYTES);
    assert.ok(record.traceback.endsWith(EXCEPTION_CUT_MARK));
  });

  test("each bound names its size", () => {
    assert.equal(boundBytes("text"), MAX_EXCEPTION_TEXT_BYTES);
    assert.equal(boundBytes("traceback"), MAX_TRACEBACK_BYTES);
  });

  test("a cut falls on a character boundary, and a four-byte character is not split", () => {
    const mark = EXCEPTION_CUT_MARK.length;
    const beforeThreeBytes = "x".repeat(MAX_EXCEPTION_TEXT_BYTES - mark - 1);
    const beforeFourBytes = "x".repeat(MAX_EXCEPTION_TEXT_BYTES - mark - 2);
    const fourBytesToTheBudget = "x".repeat(MAX_EXCEPTION_TEXT_BYTES - mark - 4);

    assert.equal(cutExceptionText(`${beforeThreeBytes}✓✓✓`, "text"), `${beforeThreeBytes}${EXCEPTION_CUT_MARK}`);
    assert.equal(cutExceptionText(`${beforeFourBytes}😀😀`, "text"), `${beforeFourBytes}${EXCEPTION_CUT_MARK}`);
    assert.equal(
      cutExceptionText(`${fourBytesToTheBudget}😀😀😀`, "text"),
      `${fourBytesToTheBudget}😀${EXCEPTION_CUT_MARK}`,
    );
  });

  test("the largest thrown-error envelope fits the least stored size", () => {
    const control = "\u0001";
    const error = new Error(control.repeat(MAX_EXCEPTION_TEXT_BYTES + 1), { cause: new Error("c") });

    error.name = control.repeat(MAX_EXCEPTION_TEXT_BYTES + 1);
    error.stack = control.repeat(MAX_TRACEBACK_BYTES + 1);

    const record = thrownRecord(error);

    const taskName = control.repeat(255);

    const envelope = JSON.stringify({
      __h_task_result__: true,
      ok: null,
      err: {
        exception: { type: record.type, module: "", message: record.message, repr: record.repr, traceback: record.traceback },
        error_code: { __builtin_task_code__: "UNHANDLED_EXCEPTION" },
        data: { exception_type: record.type, task_name: taskName },
        message: `Unhandled exception in task ${taskName}: ${record.type}: ${record.message}`,
      },
    });

    assert.ok(utf8Length(envelope) <= MIN_STORED_SIZE, `${String(utf8Length(envelope))} bytes`);
  });

  test("a ZodError stores the paths and codes of its issues, never a value", () => {
    const parsed = z.object({ email: z.string(), age: z.number() }).safeParse({ email: 4, age: "secret-value" });

    assert.equal(parsed.success, false);

    const record = thrownRecord(parsed.error);

    assert.equal(record.type, "ZodError");
    assert.equal(record.message, "email: [invalid_type]; age: [invalid_type]");
    assert.equal(record.repr, record.message);
    assert.equal(record.traceback, record.message);
    assert.doesNotMatch(`${record.message}${record.traceback}`, /secret-value/u);
  });
});

describe("the record of a thrown value that is not an Error", () => {
  test("each type rule", () => {
    assert.deepEqual(thrownRecord(null), { type: "null", message: "null", repr: "null", traceback: "" });
    assert.deepEqual(thrownRecord(undefined), { type: "undefined", message: "undefined", repr: "undefined", traceback: "" });
    assert.equal(thrownRecord({ code: 1 }).type, "Object");
    assert.equal(thrownRecord(Object.create(null)).type, "Object");
    assert.equal(thrownRecord(new MyFailure()).type, "MyFailure");
    assert.deepEqual(thrownRecord(42), { type: "number", message: "42", repr: "42", traceback: "" });
    assert.equal(thrownRecord("declined").type, "string");
    assert.equal(thrownRecord(5n).type, "bigint");
    assert.equal(thrownRecord(false).type, "boolean");
    assert.equal(thrownRecord(Symbol("s")).type, "symbol");
  });

  test("a value whose String throws gives the text of its type", () => {
    const record = thrownRecord(Object.create(null));

    assert.equal(record.message, "value of type Object");
    assert.equal(record.repr, "value of type Object");
  });
});
