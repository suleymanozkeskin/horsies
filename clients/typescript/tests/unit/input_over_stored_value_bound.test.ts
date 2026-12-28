// A value whose text is over the stored value bound is refused with `VALUE_TOO_LARGE`: it never throws, and no text past
// the longest string of the runtime is built.

import assert from "node:assert/strict";
import { describe, it } from "node:test";

import { STORED_VALUE_MAXIMUM } from "../../perennial/src/_catalog/defaults.ts";
import { OutcomeLedger } from "../../perennial/src/api/outcomes.ts";
import { encodeDurableResultToNativeAnswer, encodeTaskResultToNativeAnswer } from "../../perennial/src/engine/app.ts";
import { writeJsonTextInPieces } from "../../perennial/src/engine/json_text.ts";
import type { WireValue } from "../../perennial/src/engine/json_text.ts";
import { WalkWork, atOnce } from "../../perennial/src/engine/pieces.ts";
import { defineError } from "../../perennial/src/index.ts";
import { err, ok } from "../../perennial/src/engine/results.ts";
import { encodeSchemaBytes, h } from "../../perennial/src/engine/schema.ts";

/** `count` references to one text: the value is small in memory, and its JSON text is `count` times the text. */
function repeated(text: string, count: number): string[] {
  return Array.from({ length: count }, () => text);
}

const MEBIBYTE_TEXT = "x".repeat(1024 * 1024);

/** The text of `value` when it has at most `maximum` UTF-8 bytes. */
function textWithin(value: WireValue, maximum: number): string | undefined {
  return atOnce(writeJsonTextInPieces(value, maximum, new WalkWork(undefined)));
}

describe("the text of a value within a bound", () => {
  it("gives the text up to the maximum, and nothing past it", () => {
    assert.equal(textWithin(["ab"], 6), '["ab"]');
    assert.equal(textWithin(["ab"], 5), undefined);
    assert.equal(textWithin({ a: 1 }, 7), '{"a":1}');
    assert.equal(textWithin({ a: 1 }, 6), undefined);
    assert.equal(textWithin("ab", 4), '"ab"');
    assert.equal(textWithin("ab", 3), undefined);
  });

  it("counts UTF-8 bytes, not UTF-16 units", () => {
    for (const [text, bytes] of [["é", 4], ["€", 5], ["𝄞", 6]] as const) {
      assert.notEqual(textWithin(text, bytes), undefined);
      assert.equal(textWithin(text, bytes - 1), undefined);
    }
  });
});

describe("a value over the stored value bound", () => {
  const schema = h.array(h.string());

  it("is refused when its text is over the bound", () => {
    const count = Math.ceil(STORED_VALUE_MAXIMUM / MEBIBYTE_TEXT.length) + 1;
    const encoded = encodeSchemaBytes(schema, repeated(MEBIBYTE_TEXT, count));

    assert.equal(encoded.ok, false);
    assert.equal(!encoded.ok && encoded.error.kind, "VALUE_TOO_LARGE");
  });

  it("is refused when its text is past the longest string of the runtime", () => {
    const encoded = encodeSchemaBytes(schema, repeated(MEBIBYTE_TEXT, 4096));

    assert.equal(!encoded.ok && encoded.error.kind, "VALUE_TOO_LARGE");
  });

  it("ends the body that returned it, and does not throw", () => {
    const answer = encodeTaskResultToNativeAnswer(ok(repeated(MEBIBYTE_TEXT, 4096)), schema, [], new OutcomeLedger());

    assert.equal(answer.kind, "DECLARED_ERROR");
    assert.equal(answer.errorCode, "RESULT_TOO_LARGE");
  });

  it("ends the durable body that returned it, and nothing of it is sent", () => {
    const TooMuch = defineError("TOO_MUCH", h.object({ rows: schema }));
    const rows = repeated(MEBIBYTE_TEXT, 4096);

    assert.deepEqual(encodeDurableResultToNativeAnswer(ok(rows), schema, [TooMuch], new OutcomeLedger()), {
      kind: "OUTPUT_ABOVE_STORED_MAXIMUM",
    });
    assert.deepEqual(encodeDurableResultToNativeAnswer(err(TooMuch({ rows })), schema, [TooMuch], new OutcomeLedger()), {
      kind: "ERROR_DATA_ABOVE_STORED_MAXIMUM",
      errorCode: "TOO_MUCH",
    });
  });
});
