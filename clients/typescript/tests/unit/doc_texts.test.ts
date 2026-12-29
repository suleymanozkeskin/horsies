// The doc texts of the client are the doc texts of the spec declaration.

import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import path from "node:path";
import { describe, it } from "node:test";
import { fileURLToPath } from "node:url";

import ts from "@typescript/typescript6";
import { compareDocTexts, type Difference, docTexts } from "../support/doc_texts.ts";

const HERE = path.dirname(fileURLToPath(import.meta.url));
const TS_ROOT = path.resolve(HERE, "../..");
const SPEC_ENTRY = path.resolve(TS_ROOT, "../../spec/typescript/perennial.d.ts");
const CLIENT_ENTRY = path.join(TS_ROOT, "perennial/src/index.ts");
const VALUES = path.join(TS_ROOT, "perennial/src/api/values.ts");

// Engine tuning: the check compared 1,163 texts when this value was set. The margin lets a few public names go
// without a change here; a check that compares nothing, or only a part of the client, fails.
const MINIMUM_COMPARED_TEXTS = 1_130;

// Each test builds a type checker of both sides: measured 6 to 7 s at a load average of 32, over the default limit of
// 5 s of `bun test`. Engine tuning: a higher limit only waits longer for a hung run; it changes no result.
const TEST_LIMIT_MS = 120_000;

const OPTIONS: ts.CompilerOptions = {
  target: ts.ScriptTarget.ES2022,
  module: ts.ModuleKind.ESNext,
  moduleResolution: ts.ModuleResolutionKind.Bundler,
  strict: true,
  noEmit: true,
  allowImportingTsExtensions: true,
  exactOptionalPropertyTypes: true,
  skipLibCheck: true,
  types: [],
};

const spec = docTexts(ts, SPEC_ENTRY, OPTIONS);

/** The differences of the client with one edit in one file. */
function planted(file: string, find: string, replace: string): readonly Difference[] {
  const source = readFileSync(file, "utf8");
  assert.equal(source.split(find).length, 2, `the planted text stands one time: ${find}`);
  const client = docTexts(ts, CLIENT_ENTRY, OPTIONS, new Map([[file, source.replace(find, replace)]]));

  return compareDocTexts(spec, client).differences;
}

describe("doc texts of the client", () => {
  it("every public name carries the text of the spec", { timeout: TEST_LIMIT_MS }, () => {
    const { compared, differences } = compareDocTexts(spec, docTexts(ts, CLIENT_ENTRY, OPTIONS));
    const lines = differences.map((item) => `${item.name}: ${item.what} (${item.client?.place ?? item.spec?.place})`);
    assert.deepEqual(lines, []);
    assert.ok(compared >= MINIMUM_COMPARED_TEXTS, `only ${compared} texts were compared`);
  });

  it("every public name of perennial-engine/sets carries the text of the spec", { timeout: TEST_LIMIT_MS }, () => {
    const specSets = docTexts(ts, path.join(path.dirname(SPEC_ENTRY), "sets.d.ts"), OPTIONS);
    const { compared, differences } = compareDocTexts(specSets, docTexts(ts, path.join(path.dirname(CLIENT_ENTRY), "sets.ts"), OPTIONS));
    assert.deepEqual(differences.map((item) => `${item.name}: ${item.what}`), []);
    assert.ok(compared > 0, "no text was compared");
  });

  it("names a text that was removed", { timeout: TEST_LIMIT_MS }, () => {
    const found = planted(VALUES, "/** Holds when at least `minCompleted` members hold. */\n", "");
    assert.deepEqual(
      found.map((item) => [item.name, item.what]),
      [["QuorumOf", "no text"]],
    );
  });

  it("names a text with another word", { timeout: TEST_LIMIT_MS }, () => {
    const found = planted(VALUES, "Holds when at least `minCompleted`", "Holds when at most `minCompleted`");
    assert.deepEqual(
      found.map((item) => [item.name, item.what]),
      [["QuorumOf", "another text"]],
    );
  });
});
