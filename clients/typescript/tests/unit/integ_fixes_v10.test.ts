import assert from "node:assert/strict";
import { describe, test } from "node:test";

import { makeDeferredCall } from "../../horsies/src/v9/ids.ts";

describe("deferred call of a parsed text", () => {
  test("a dump of the call does not read its missing verb", () => {
    const parsed = makeDeferredCall("held:text", undefined);

    assert.doesNotThrow(() => JSON.stringify(parsed));
    assert.deepEqual(Object.keys(parsed).includes("verb"), false);
    assert.throws(() => parsed.verb, /names no verb/);
  });

  test("a call that was made with a verb lists it", () => {
    const made = makeDeferredCall("held:text", "SEND");

    assert.equal(made.verb, "SEND");
    assert.equal(Object.keys(made).includes("verb"), true);
  });
});
