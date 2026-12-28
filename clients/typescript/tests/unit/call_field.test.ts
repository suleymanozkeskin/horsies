// A refusal of a durable body names its argument in the form of TypeScript, as a refusal of the app does.

import assert from "node:assert/strict";
import { describe, it } from "node:test";

import { CALL_FIELDS } from "../../perennial/src/_catalog/catalog.ts";
import { callFieldOfWire } from "../../perennial/src/engine/call_field.ts";

describe("the argument that a refusal of a durable body names", () => {
  for (const [wire, expected] of [
    ["key", "key"],
    ["key.keep", "key.keep"],
    ["match_key", "matchKey"],
    ["wake_up_crash_limit", "wakeUpCrashLimit"],
  ] as const) {
    it(`is ${expected} for ${wire}`, () => {
      const field = callFieldOfWire(wire);

      assert.equal(field, expected);
      assert.ok(CALL_FIELDS.includes(field));
    });
  }
});
