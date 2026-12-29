// The bound of `app.withGiveUpAfter`: a bound that the core cannot hold is a defect.

import assert from "node:assert/strict";
import { describe, it } from "node:test";

import { PerennialDefect } from "../../perennial/src/defect.ts";
import { giveUpMicros } from "../../perennial/src/engine/give_up.ts";
import { Duration } from "../../perennial/src/engine/units.ts";

describe("the bound of app.withGiveUpAfter", () => {
  it("is taken in whole microseconds", () => {
    assert.equal(giveUpMicros(Duration.seconds(0)), 0n);
    assert.equal(giveUpMicros(Duration.seconds(2)), 2_000_000n);
  });

  it("is a defect below zero and below a microsecond", () => {
    // A `Duration` holds safe integers only, so it cannot be above what the core holds.
    for (const bound of [Duration.microseconds(-1), Duration.microseconds(0.5)]) {
      assert.throws(() => giveUpMicros(bound), PerennialDefect);
    }
  });
});
