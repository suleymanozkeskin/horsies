// The two forms of a run deadline on a definition, and what a definition refuses at run time. The type checker refuses
// the same values, and those of a start: `spec/tests/typescript/negative_cases/negative_cases.ts`, NEG 122 to 125.

import assert from "node:assert/strict";
import { describe, it } from "node:test";

import { defineDurableFunction, defineGraph, Duration, h, PerennialDefect, RunDeadline } from "../../perennial/src/index.ts";

const COMMON = { name: "refused", version: 1, input: h.int(), output: h.int(), execution: "SHARED_ASYNC" } as const;
const REFUSED = /RunDeadline\.after\(length\) or RunDeadline\.NO_DEADLINE/u;

describe("the deadline of a definition", () => {
  it("is a length after the due time, or none by its name", () => {
    for (const deadline of [RunDeadline.after(Duration.hours(1)), RunDeadline.NO_DEADLINE]) {
      assert.equal(defineDurableFunction({ ...COMMON, deadline }).name, "refused");
      assert.equal(defineGraph({ ...COMMON, deadline }).name, "refused");
    }
  });

  for (const [text, given] of [["null", null], ["undefined", undefined], ["a bare length", Duration.hours(1)]] as const) {
    it(`refuses ${text}`, () => {
      // SAFETY: a program in JavaScript has no type that stops this value.
      const deadline = given as unknown as RunDeadline;

      for (const define of [() => defineDurableFunction({ ...COMMON, deadline }), () => defineGraph({ ...COMMON, deadline })]) {
        assert.throws(
          define,
          (error: unknown) => error instanceof PerennialDefect && REFUSED.test(error.message),
        );
      }
    });
  }
});
