// The golden key text vectors: every TypeScript client encoder writes the same bytes and refuses a kind with no
// canonical key text.

import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import { describe, it } from "node:test";

import { RunLimit, type RunLimitInternal } from "../../perennial/src/engine/definitions.ts";
import { PerennialDefect } from "../../perennial/src/engine/results.ts";
import { limitKeyJsonText, runLimitOrRefusal } from "../../perennial/src/engine/run_limit_key.ts";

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
      assert.throws(() => limitKeyJsonText(KEYED, { key: vector.value }, "test"), PerennialDefect);
    });
  }
});

describe("the run limit of a send", () => {
  it("has the key text of the input", () => {
    const read = runLimitOrRefusal(KEYED, { key: "a" }, "test");

    assert.deepEqual(read, { ok: true, value: { kind: "input_field", limit: "keyed", field: "key", value: new TextEncoder().encode('"a"') } });
  });

  it("refuses an input whose key is a number with a fraction, with the field and the kind", () => {
    const read = runLimitOrRefusal(KEYED, { key: 1.5 }, "test");

    assert.ok(!read.ok);
    assert.equal(read.error.kind, "VALUE_DOES_NOT_FIT");
    assert.match(read.error.message, /input field key .* a non-integer number/);
  });

  it("is a defect, and no refusal, for a limit that names no key field", () => {
    const { _keyField: _removed, ...noField } = KEYED;

    assert.throws(() => runLimitOrRefusal(noField, { key: "a" }, "test"), PerennialDefect);
  });
});

describe("the key field of an input", () => {
  it("takes an h.int64() value of the signed 64-bit range", () => {
    assert.equal(limitKeyJsonText(KEYED, { key: 2n ** 63n - 1n }, "test"), "9223372036854775807");
    assert.equal(limitKeyJsonText(KEYED, { key: -(2n ** 63n) }, "test"), "-9223372036854775808");
  });

  it("refuses an integer outside that range", () => {
    assert.throws(() => limitKeyJsonText(KEYED, { key: 2n ** 63n }, "test"), PerennialDefect);
  });

  it("refuses an input that does not have it, by its name", () => {
    for (const input of [{ other: "a" }, { key: undefined }, "a", null]) {
      assert.throws(() => limitKeyJsonText(KEYED, input, "test"), (error) => error instanceof PerennialDefect && error.message.includes("input field key"));
    }
  });
});
