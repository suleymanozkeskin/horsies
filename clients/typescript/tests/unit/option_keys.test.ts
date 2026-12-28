// The option check of a call that has no refusal outcome, and of one that has.

import assert from "node:assert/strict";
import { test } from "node:test";

import { requireKnownOptions, SEND_KEYS, STEP_KEYS, unknownOption } from "../../perennial/src/engine/option_keys.ts";
import { PerennialDefect } from "../../perennial/src/index.ts";

test("a key that the call takes, and a key with no value, are no unknown option", () => {
  assert.equal(unknownOption({ priority: 1, among: undefined }, SEND_KEYS), undefined);
  assert.equal(unknownOption(undefined, SEND_KEYS), undefined);
});

test("an unknown key is OPTION_KEY_UNKNOWN with the key as its field", () => {
  assert.deepEqual(unknownOption({ among: [] }, SEND_KEYS), {
    code: "OPTION_KEY_UNKNOWN",
    field: "among",
    message: 'the call takes no option "among"',
  });
});

test("a body call with an unknown key is a defect that names the call and the key", () => {
  assert.throws(
    () => requireKnownOptions("ctx.runStep", { queue: 1 }, STEP_KEYS),
    (thrown) => thrown instanceof PerennialDefect && thrown.message.includes("ctx.runStep") && thrown.message.includes("queue"),
  );
});
