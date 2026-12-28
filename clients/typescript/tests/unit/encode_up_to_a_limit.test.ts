// The encode of a returned value stops at the limit of a stored value, and reads no more of the value then.

import assert from "node:assert/strict";
import { describe, test } from "node:test";

import { OutcomeLedger } from "../../perennial/src/api/outcomes.ts";
import { encodeDurableResultToNativeAnswer, encodeTaskResultToNativeAnswer } from "../../perennial/src/engine/app.ts";
import { WalkWork, atOnce } from "../../perennial/src/engine/pieces.ts";
import { encodeInPieces, encodeSchemaBytes } from "../../perennial/src/engine/schema.ts";
import { defineError, err, h, ok } from "../../perennial/src/index.ts";

const row = h.object({ label: h.string(), parts: h.array(h.int()) });

describe("the encode of a value with a limit", () => {
  const values = [
    [h.none(), null],
    [h.string(), "a \"text\" with \u00e9"],
    [h.array(row), [{ label: "x", parts: [1, 2] }, { label: "", parts: [] }]],
    [h.map(h.array(h.float())), new Map([["key", [1.5]], ["other", []]])],
    [h.optional(h.array(h.string())), ["a", "b"]],
    [h.json(), { rows: [1, "two", null, { deep: [true] }], text: "é" }],
    [h.array(h.json()), ["text", [], { a: 1 }]],
  ] as const;

  for (const [index, [schema, value]] of values.entries()) {
    test(`never counts more than the text has (${String(index)})`, () => {
      const work = new WalkWork(1_000_000);
      const encoded = encodeSchemaBytes(schema as never, value as never);

      assert.ok(atOnce(encodeInPieces(schema as never, value as never, work)).ok);
      assert.ok(encoded.ok);
      // Each part is counted with its separator, and the outermost value has none.
      assert.ok(work.textAtLeast - 1 <= encoded.value.byteLength, `${String(work.textAtLeast - 1)} of ${String(encoded.value.byteLength)}`);
      assert.deepEqual(atOnce(encodeInPieces(schema as never, value as never, new WalkWork(encoded.value.byteLength))), encoded);
    });
  }

  test("stops at the limit and reads no later row", () => {
    let reads = 0;

    const counted = {
      get label(): string {
        reads += 1;

        return "x".repeat(97);
      },
      parts: [],
    };

    const stopped = atOnce(encodeInPieces(h.array(row), Array.from({ length: 1_000 }, () => counted), new WalkWork(1_000)));

    assert.equal(stopped.ok ? "OK" : stopped.error.kind, "TEXT_ABOVE_LIMIT");
    assert.ok(reads < 30, `the label was read ${String(reads)} times`);
  });

  test("ends a body with RESULT_TOO_LARGE", () => {
    const answer = encodeTaskResultToNativeAnswer(ok("x".repeat(2_000)), h.string(), [], new OutcomeLedger(), 1_000);

    assert.equal(answer.kind, "DECLARED_ERROR");
    assert.equal(answer.errorCode, "RESULT_TOO_LARGE");
  });

  test("stops inside a JSON value of any shape", () => {
    let reads = 0;

    const counted = {
      get label(): string {
        reads += 1;

        return "x".repeat(97);
      },
    };

    const stopped = atOnce(encodeInPieces(h.json(), Array.from({ length: 1_000 }, () => counted), new WalkWork(1_000)));

    assert.equal(stopped.ok ? "OK" : stopped.error.kind, "TEXT_ABOVE_LIMIT");
    assert.ok(reads < 30, `the label was read ${String(reads)} times`);
  });

  const TooMuch = defineError("TOO_MUCH", h.object({ rows: h.array(h.string()) }));
  const tooMuch = err(TooMuch({ rows: ["x".repeat(2_000)] }));

  test("ends a task whose error data is above it with RESULT_TOO_LARGE, and names the error", () => {
    const answer = encodeTaskResultToNativeAnswer(tooMuch, h.string(), [TooMuch], new OutcomeLedger(), 1_000);

    assert.equal(answer.kind, "DECLARED_ERROR");
    assert.equal(answer.errorCode, "RESULT_TOO_LARGE");
    assert.match(answer.errorMessage ?? "", /TOO_MUCH/u);
    assert.equal(answer.errorData, undefined);
  });

  test("ends a durable body above it with the end that the core makes RESULT_TOO_LARGE", () => {
    const output = encodeDurableResultToNativeAnswer(ok("x".repeat(2_000)), h.string(), [], new OutcomeLedger(), 1_000);
    const data = encodeDurableResultToNativeAnswer(tooMuch, h.string(), [TooMuch], new OutcomeLedger(), 1_000);

    assert.deepEqual(output, { kind: "OUTPUT_ABOVE_STORED_MAXIMUM" });
    assert.deepEqual(data, { kind: "ERROR_DATA_ABOVE_STORED_MAXIMUM", errorCode: "TOO_MUCH" });
  });

  test("refuses extra members on a declared error with no data schema, even when deeply nested, with RETURN_TYPE_MISMATCH and no data", () => {
    const levels = 200_000;
    let deep: unknown = 1;

    for (let level = 0; level < levels; level += 1) {
      deep = [deep];
    }

    const Plain = defineError("PLAIN");
    const answer = encodeTaskResultToNativeAnswer({ kind: "ERR", error: { kind: "PLAIN", deep } }, h.string(), [Plain], new OutcomeLedger());

    assert.equal(answer.kind, "DECLARED_ERROR");
    assert.equal(answer.errorCode, "RETURN_TYPE_MISMATCH");
    assert.match(answer.errorMessage ?? "", /the data of the declared error PLAIN/u);
    assert.match(answer.errorMessage ?? "", /\$\[entry 0\]/u);
    assert.doesNotMatch(answer.errorMessage ?? "", /\bdeep\b/u);
    assert.equal(answer.errorData, undefined);
  });
});
