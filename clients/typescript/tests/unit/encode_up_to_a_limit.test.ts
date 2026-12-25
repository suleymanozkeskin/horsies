// The encode of a returned value stops at the limit of a stored value, and reads no more of the value then.

import assert from "node:assert/strict";
import { describe, test } from "node:test";

import { OutcomeLedger } from "../../horsies/src/api/outcomes.ts";
import { encodeTaskResultToNativeAnswer } from "../../horsies/src/engine/app.ts";
import { encodeSchemaBytes, toWireJsonValue } from "../../horsies/src/engine/schema.ts";
import type { TextSize } from "../../horsies/src/engine/schema.ts";
import { h, ok } from "../../horsies/src/index.ts";

const row = h.object({ label: h.string(), parts: h.array(h.int()) });

describe("the encode of a value with a limit", () => {
  const values = [
    [h.none(), null],
    [h.string(), "a \"text\" with \u00e9"],
    [h.array(row), [{ label: "x", parts: [1, 2] }, { label: "", parts: [] }]],
    [h.map(h.array(h.float())), new Map([["key", [1.5]], ["other", []]])],
    [h.optional(h.array(h.string())), ["a", "b"]],
  ] as const;

  for (const [index, [schema, value]] of values.entries()) {
    test(`never counts more than the text has (${String(index)})`, () => {
      const size: TextSize = { atLeast: 0, limitBytes: 1_000_000 };
      const encoded = encodeSchemaBytes(schema as never, value as never);

      assert.ok(toWireJsonValue(schema as never, value, "$", size).ok);
      assert.ok(encoded.ok);
      assert.ok(size.atLeast <= encoded.value.byteLength, `${String(size.atLeast)} of ${String(encoded.value.byteLength)}`);
      assert.deepEqual(encodeSchemaBytes(schema as never, value as never, encoded.value.byteLength), encoded);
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

    const stopped = encodeSchemaBytes(h.array(row), Array.from({ length: 1_000 }, () => counted), 1_000);

    assert.equal(stopped.ok ? "OK" : stopped.error.kind, "TEXT_ABOVE_LIMIT");
    assert.ok(reads < 30, `the label was read ${String(reads)} times`);
  });

  test("ends a body with RESULT_TOO_LARGE", () => {
    const answer = encodeTaskResultToNativeAnswer(ok("x".repeat(2_000)), h.string(), [], new OutcomeLedger(), 1_000);

    assert.equal(answer.kind, "DECLARED_ERROR");
    assert.equal(answer.errorCode, "RESULT_TOO_LARGE");
  });
});
