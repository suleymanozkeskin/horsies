// The text of a refused read or write is stored, and the value codec of the app does not cover it. So it holds no part of the
// value: no text, no number, no key of a mapping and no name of a member that the schema does not name. It names the place by
// the names of the schema and by positions.

import assert from "node:assert/strict";
import { describe, test } from "node:test";

import { h } from "../../perennial/src/index.ts";
import type { Schema } from "../../perennial/src/index.ts";
import { decodeSchemaBytes, encodeSchemaBytes } from "../../perennial/src/engine/schema.ts";

const TEXT = "secretMARKER";
const NUMBER = 7_316_498_205;
const Prices = h.map(h.int());
const Named = h.object({ note: h.string(), prices: h.optional(Prices) });

/** The name of the case, the schema, the stored text, and the place that the refusal names. */
const REFUSED_READS: readonly (readonly [string, Schema<unknown>, string, string])[] = [
  ["a text for an integer", h.int() as Schema<unknown>, JSON.stringify(TEXT), "$: "],
  ["a number for a text", h.string() as Schema<unknown>, String(NUMBER), "$: "],
  ["a text for an enum", h.enumOf(["a", "b"]) as Schema<unknown>, JSON.stringify(TEXT), "$: "],
  ["a number for an integer enum", h.intEnumOf([1, 2]) as Schema<unknown>, String(NUMBER), "$: "],
  ["a text for a uuid", h.uuid() as Schema<unknown>, JSON.stringify(TEXT), "$: "],
  ["a text for a decimal", h.decimal() as Schema<unknown>, JSON.stringify(TEXT), "$: "],
  ["a text for an instant", h.instant() as Schema<unknown>, JSON.stringify(TEXT), "$: "],
  ["a text for bytes", h.bytes() as Schema<unknown>, JSON.stringify(`${TEXT}!`), "$: "],
  ["the key of a mapping", Prices as Schema<unknown>, `{"a":1,"${TEXT}":"x"}`, "$[entry 1]: "],
  ["the key of a mapping in an object", Named as Schema<unknown>, `{"note":"n","prices":{"${TEXT}":"x"}}`, "$.prices[entry 0]: "],
  ["a number as the key of a mapping", Prices as Schema<unknown>, `{"b":1,"${String(NUMBER)}":"x"}`, "$[entry 1]: "],
  ["a member that the schema does not name", Named as Schema<unknown>, `{"note":"n","${TEXT}":${String(NUMBER)}}`, "$[entry 1]: "],
  ["a key that stands twice", Prices as Schema<unknown>, `{"${TEXT}":1,"${TEXT}":2}`, "a repeated member name at character 18"],
  ["a text that is no JSON", h.string() as Schema<unknown>, `${TEXT}`, "not a JSON value at character 0"],
];

/** The name of the case, the schema, the value, and the place that the refusal names. */
const REFUSED_WRITES: readonly (readonly [string, Schema<unknown>, unknown, string])[] = [
  ["a text for an integer", h.int() as Schema<unknown>, TEXT, "$: "],
  ["a number for a text", h.string() as Schema<unknown>, NUMBER, "$: "],
  ["the key of a mapping", Prices as Schema<unknown>, new Map<string, unknown>([["a", 1], [TEXT, "x"]]), "$[entry 1]: "],
  ["the key of a mapping in an object", Named as Schema<unknown>, { note: "n", prices: new Map([[TEXT, 1.5]]) }, "$.prices[entry 0]: "],
  ["a member that the schema does not name", Named as Schema<unknown>, { note: "n", [TEXT]: NUMBER }, "$[entry 1]: "],
  ["a key in a JSON value", h.json() as Schema<unknown>, { a: 1, [TEXT]: { [TEXT]: Number.NaN } }, "$[entry 1][entry 0]: "],
  ["a key of a JSON value with an object of a class", h.json() as Schema<unknown>, { [TEXT]: [new Date(0)] }, "$[entry 0][0]: "],
];

function assertHoldsNoPartOfTheValue(message: string): void {
  assert.ok(!message.includes(TEXT) && !message.includes(String(NUMBER)), message);
}

describe("the text of a refused value holds no part of the value", () => {
  for (const [name, schema, stored, place] of REFUSED_READS) {
    test(`a read: ${name}`, () => {
      const read = decodeSchemaBytes(schema, new TextEncoder().encode(stored));

      assert.ok(!read.ok, "the value was read");
      assertHoldsNoPartOfTheValue(JSON.stringify(read.error));
      assert.ok(read.error.message.startsWith(place), read.error.message);
    });
  }

  for (const [name, schema, value, place] of REFUSED_WRITES) {
    test(`a write: ${name}`, () => {
      const written = encodeSchemaBytes(schema, value);

      assert.ok(!written.ok, "the value was written");
      assertHoldsNoPartOfTheValue(JSON.stringify(written.error));
      assert.ok(written.error.message.startsWith(place), written.error.message);
    });
  }
});
