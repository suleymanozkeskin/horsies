// The golden key text vectors: every TypeScript client encoder writes the same bytes and refuses a kind with no
// canonical key text.

import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import { describe, it } from "node:test";

import { RunLimit, type RunLimitInternal } from "../../horsies/src/engine/definitions.ts";
import { HorsiesDefect } from "../../horsies/src/engine/results.ts";
import { limitKeyJsonText } from "../../horsies/src/engine/run_limit_key.ts";

const FIXTURE = new URL("../../../../core/tests/fixtures/key_text/vectors.json", import.meta.url);

interface KeyVector {
  readonly name: string;
  readonly value: unknown;
  readonly key_text?: string;
  readonly refused?: boolean;
}

const vectors = (JSON.parse(readFileSync(FIXTURE, "utf8")) as { readonly vectors: readonly KeyVector[] }).vectors;
const accepted = vectors.filter((vector) => vector.refused !== true);
const refused = vectors.filter((vector) => vector.refused === true);

/** A limit keyed by the input field `key`. */
// SAFETY: `perKey` makes a `RunLimitInternal`; its public type hides the parts that the encoder reads.
const KEYED = RunLimit("keyed", { initialMaxOpen: 1, whenFull: "WAIT" }).perKey({ field: "key" }) as unknown as RunLimitInternal;

describe("golden key text vectors", () => {
  for (const vector of accepted) {
    it(`writes the key text of ${vector.name} byte for byte`, () => {
      assert.equal(limitKeyJsonText(KEYED, { key: vector.value }, "test"), vector.key_text);
    });
  }

  for (const vector of refused) {
    it(`refuses the key kind of ${vector.name}`, () => {
      assert.throws(() => limitKeyJsonText(KEYED, { key: vector.value }, "test"), HorsiesDefect);
    });
  }
});

describe("the key field of an input", () => {
  it("takes an h.int64() value of the signed 64-bit range", () => {
    assert.equal(limitKeyJsonText(KEYED, { key: 2n ** 63n - 1n }, "test"), "9223372036854775807");
    assert.equal(limitKeyJsonText(KEYED, { key: -(2n ** 63n) }, "test"), "-9223372036854775808");
  });

  it("refuses an integer outside that range", () => {
    assert.throws(() => limitKeyJsonText(KEYED, { key: 2n ** 63n }, "test"), HorsiesDefect);
  });

  it("refuses an input that does not have it, by its name", () => {
    for (const input of [{ other: "a" }, { key: undefined }, "a", null]) {
      assert.throws(() => limitKeyJsonText(KEYED, input, "test"), (error) => error instanceof HorsiesDefect && error.message.includes("input field key"));
    }
  });
});
