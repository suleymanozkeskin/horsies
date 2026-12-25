// `app.withGiveUpAfter`: the bound goes into the metadata of each app call, and a bound that the core cannot hold is a
// defect.

import assert from "node:assert/strict";
import { describe, it } from "node:test";

import { HorsiesDefect } from "../../horsies/src/defect.ts";
import type { NativeCoreClient } from "../../horsies/src/engine/bridge.ts";
import { boundedClient, withGiveUpMember } from "../../horsies/src/engine/give_up.ts";
import { Duration } from "../../horsies/src/engine/units.ts";

/** A client that records the metadata of each call. */
function recorder(): { readonly client: NativeCoreClient; readonly metas: string[] } {
  const metas: string[] = [];
  const members = {
    runWire(meta: Uint8Array): Promise<undefined> {
      metas.push(new TextDecoder().decode(meta));

      return Promise.resolve(undefined);
    },
  };

  // SAFETY: the tests call only `runWire`.
  return { client: members as unknown as NativeCoreClient, metas };
}

const META = new TextEncoder().encode('{"op":"x","args":{}}');

describe("app.withGiveUpAfter", () => {
  it("adds the bound to the metadata of a call", () => {
    assert.equal(new TextDecoder().decode(withGiveUpMember(META, 2_000_000)), '{"op":"x","args":{},"give_up_after":2000000}');
  });

  it("replaces the first bound with the second", async () => {
    const { client, metas } = recorder();
    await boundedClient(boundedClient(client, Duration.seconds(2)), Duration.seconds(0)).runWire(META, META);

    assert.deepEqual(metas, ['{"op":"x","args":{},"give_up_after":0}']);
  });

  it("refuses a bound that the core cannot hold with a defect", () => {
    const { client } = recorder();

    for (const bound of [Duration.microseconds(-1), Duration.microseconds(0.5), Duration.microseconds(2 ** 64)]) {
      assert.throws(() => boundedClient(client, bound), HorsiesDefect);
    }
  });
});
