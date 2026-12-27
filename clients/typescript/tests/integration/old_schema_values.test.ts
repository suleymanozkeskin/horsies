// Two behaviours of the old reader that the schema of 0.9.0 does not keep. Each passes now (no `test.failing` is
// left). They live in a bun-run file because `node --test` has no such form.

import assert from "node:assert/strict";
import { describe, test } from "bun:test";

import { h } from "../../perennial/src/engine/schema.ts";
import { decodeSchemaBytes } from "../support/schema_throwing.ts";

const bytes = (text: string): Uint8Array => new TextEncoder().encode(text);

describe("what a read gives for a stored value", () => {
  test("the integer text -0 reads as the number 0 (it reads as -0, which Object.is tells from 0)", () => {
    assert.ok(Object.is(decodeSchemaBytes(h.int(), bytes("-0")), 0));
  });

  test("an optional member that is absent has no own key (it has the key with the value undefined)", () => {
    const value = decodeSchemaBytes(h.object({ a: h.int(), b: h.optional(h.string()) }), bytes('{"a":1}'));

    assert.equal(Object.hasOwn(value, "b"), false);
  });
});
