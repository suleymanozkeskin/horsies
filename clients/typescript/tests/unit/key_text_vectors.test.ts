// The golden key text vectors: every TypeScript client encoder writes the same bytes and refuses a kind with no
// canonical key text.

import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import { describe, it } from "node:test";

import type { RunLimitInternal } from "../../horsies/src/engine/definitions.ts";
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

function fakeLimit(value: unknown): RunLimitInternal {
  return { name: "keyed", _keyFn: () => value } as unknown as RunLimitInternal;
}

describe("golden key text vectors", () => {
  for (const vector of accepted) {
    it(`writes the key text of ${vector.name} byte for byte`, () => {
      assert.equal(limitKeyJsonText(fakeLimit(vector.value), undefined, "test"), vector.key_text);
    });
  }

  for (const vector of refused) {
    it(`refuses the key kind of ${vector.name}`, () => {
      assert.throws(() => limitKeyJsonText(fakeLimit(vector.value), undefined, "test"), HorsiesDefect);
    });
  }
});
