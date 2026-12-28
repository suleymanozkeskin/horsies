// The wire schema rejects invalid runtime types on encode and decode.

import assert from "node:assert/strict";
import { describe, it } from "node:test";

import { h } from "../../perennial/src/index.ts";
import { requireDevAddon } from "../../perennial/src/native/dev-addon.ts";
import { fromWireJsonValue } from "../../perennial/src/engine/schema.ts";
import { toWireJsonValue } from "../support/schema_throwing.ts";

requireDevAddon();

describe("wire codec rejections", () => {
  it("wire schema rejects invalid types on encode and decode", () => {
    const intSchema = h.int();

    for (const bad of [1.5, "1", Number.NaN, Number.POSITIVE_INFINITY, null, true, {}]) {
      assert.equal(toWireJsonValue(intSchema, bad).ok, false, `encode accepted ${String(bad)}`);
      assert.equal(fromWireJsonValue(intSchema, bad).ok, false, `decode accepted ${String(bad)}`);
    }

    const listSchema = h.array(h.int());

    assert.equal(toWireJsonValue(listSchema, "not-a-list").ok, false);
    assert.equal(toWireJsonValue(listSchema, [1, 2.5]).ok, false);
    assert.equal(fromWireJsonValue(listSchema, [1, "2"]).ok, false);

    const okEnc = toWireJsonValue(listSchema, [1, 2, 3]);

    assert.equal(okEnc.ok, true);

    if (okEnc.ok) {
      const okDec = fromWireJsonValue(listSchema, okEnc.value);

      assert.equal(okDec.ok, true);
    }
  });
});
