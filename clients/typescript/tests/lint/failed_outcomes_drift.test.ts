// `FAILED_OUTCOME_KINDS` (`perennial/src/api/outcomes.ts`) names the outcomes that end a body as failed when nobody looked at
// them. The API model says for each outcome what it is (`fact` in `spec/model/outcomes.toml`). This test fails when a
// failure of the model is not in the list, or when the list holds an outcome that is no failure.

import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import { describe, it } from "node:test";
import { fileURLToPath } from "node:url";

import { TOML } from "bun";

import { FAILED_OUTCOME_KINDS } from "../../perennial/src/api/outcomes.ts";

const MODEL_PATH = fileURLToPath(new URL("../../../../spec/model/outcomes.toml", import.meta.url));

/** Every `fact` of the model, and whether an outcome of it is a failure. */
const IS_FAILURE: Readonly<Record<string, boolean>> = {
  happened: false,
  not: true,
  maybe: true,
  other: false,
  held: false,
  answer: false,
  not_read: true,
  ended: true,
  ok: false,
  err: true,
};

/** `NotSent` of the model as the client names it: `NOT_SENT`. */
function kindOf(name: string): string {
  return name.replaceAll(/(?<!^)(?=[A-Z])/gu, "_").toUpperCase();
}

function modelOutcomes(): readonly (readonly [name: string, fact: string])[] {
  const parsed: unknown = TOML.parse(readFileSync(MODEL_PATH, "utf8"));
  const outcomes = (parsed as { readonly outcome?: Readonly<Record<string, { readonly fact: string }>> }).outcome;

  assert.ok(outcomes !== undefined, "the model lists no outcomes");

  return Object.entries(outcomes).map(([name, { fact }]) => [name, fact]);
}

describe("the failed outcomes of the client and the outcomes of the model", () => {
  it("are the same failures", () => {
    const failures = modelOutcomes().filter(([name, fact]) => {
      const isFailure = IS_FAILURE[fact];

      assert.ok(isFailure !== undefined, `the outcome ${name} has the fact ${fact}, which this test does not judge`);

      return isFailure;
    });

    assert.deepEqual(failures.map(([name]) => kindOf(name)).sort(), [...FAILED_OUTCOME_KINDS].sort());
  });
});
