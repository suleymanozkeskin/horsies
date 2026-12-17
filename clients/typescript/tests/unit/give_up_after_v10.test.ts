// `giveUpAfter` of the app reaches the client configuration that the core reads. Zero is one try.

import assert from "node:assert/strict";
import { describe, it } from "node:test";

import { Definitions } from "../../horsies/src/v9/definitions.ts";
import { serializeAppConfigForBridge } from "../../horsies/src/v9/app.ts";
import { Duration } from "../../horsies/src/v9/units.ts";

const DATABASE = { url: "postgresql://postgres@127.0.0.1:55433/postgres" };

function giveUpAfterOf(micros: number | null): unknown {
  const json: unknown = JSON.parse(serializeAppConfigForBridge({ database: DATABASE }, Definitions({}), micros));

  // SAFETY: the serializer writes a JSON object.
  return (json as { readonly give_up_after_micros: unknown }).give_up_after_micros;
}

describe("giveUpAfter in the client configuration", () => {
  it("a value of the app is sent in whole microseconds", () => {
    assert.equal(giveUpAfterOf(Duration.seconds(2).microseconds), 2_000_000);
  });

  it("zero is sent as zero (one try), not dropped", () => {
    assert.equal(giveUpAfterOf(0), 0);
  });

  it("no value is sent as null (the core default holds)", () => {
    assert.equal(giveUpAfterOf(null), null);
  });
});
