// A value whose text is over the stored value bound is refused with `VALUE_TOO_LARGE`: it never throws, and no text past
// the longest string of the runtime is built.

import assert from "node:assert/strict";
import { describe, it } from "node:test";

import { STORED_VALUE_MAXIMUM } from "../../horsies/src/_catalog/defaults.ts";
import { OutcomeLedger } from "../../horsies/src/api/outcomes.ts";
import { encodeTaskResultToNativeAnswer } from "../../horsies/src/engine/app.ts";
import { writeJsonTextWithin } from "../../horsies/src/engine/json_text.ts";
import { ok } from "../../horsies/src/engine/results.ts";
import { encodeSchemaBytes, h } from "../../horsies/src/engine/schema.ts";

/** `count` references to one text: the value is small in memory, and its JSON text is `count` times the text. */
function repeated(text: string, count: number): string[] {
  return Array.from({ length: count }, () => text);
}

const MEBIBYTE_TEXT = "x".repeat(1024 * 1024);

describe("writeJsonTextWithin", () => {
  it("gives the text up to the maximum, and nothing past it", () => {
    assert.equal(writeJsonTextWithin(["ab"], 6), '["ab"]');
    assert.equal(writeJsonTextWithin(["ab"], 5), undefined);
    assert.equal(writeJsonTextWithin({ a: 1 }, 7), '{"a":1}');
    assert.equal(writeJsonTextWithin({ a: 1 }, 6), undefined);
    assert.equal(writeJsonTextWithin("ab", 4), '"ab"');
    assert.equal(writeJsonTextWithin("ab", 3), undefined);
  });

  it("counts UTF-8 bytes, not UTF-16 units", () => {
    for (const [text, bytes] of [["é", 4], ["€", 5], ["𝄞", 6]] as const) {
      assert.notEqual(writeJsonTextWithin(text, bytes), undefined);
      assert.equal(writeJsonTextWithin(text, bytes - 1), undefined);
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
});
