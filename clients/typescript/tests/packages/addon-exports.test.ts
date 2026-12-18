// The test-only exports, the required exports and the baseline answer of a loaded addon.

import assert from "node:assert/strict";
import { describe, test } from "node:test";

import { baselineAnswerProblem, missingExportsIn, REQUIRED_EXPORTS, TEST_ONLY_EXPORTS, testOnlyExportsIn, testOnlyNamesInBytes } from "./addon-exports.ts";

const COMPLETE_EXPORTS: object = Object.fromEntries(REQUIRED_EXPORTS.map((name) => [name, () => null]));

describe("testOnlyExportsIn", () => {
  test("names each test-only export of an export object", () => {
    assert.deepEqual(testOnlyExportsIn({ ...COMPLETE_EXPORTS, probeCallback: () => null, probeReadTaskChildCore: () => null }), [
      "probeCallback",
      "probeReadTaskChildCore",
    ]);
  });

  test("a published export object has none", () => {
    assert.deepEqual(testOnlyExportsIn(COMPLETE_EXPORTS), []);
  });
});

describe("missingExportsIn", () => {
  test("a complete export object lacks none", () => {
    assert.deepEqual(missingExportsIn(COMPLETE_EXPORTS), []);
  });

  test("names an export that is absent and one that is not a function", () => {
    const exports = { ...COMPLETE_EXPORTS, createCoreClient: 1 } as Record<string, unknown>;

    delete exports["serveChild"];

    assert.deepEqual(missingExportsIn(exports), ["createCoreClient", "serveChild"]);
  });
});

describe("testOnlyNamesInBytes", () => {
  test("finds the name of a test-only export in the bytes of a file", () => {
    const bytes = new TextEncoder().encode(`\u0000\u0001${TEST_ONLY_EXPORTS[0] ?? ""}\u0000createCoreClient\u0000`);

    assert.deepEqual(testOnlyNamesInBytes(bytes), ["probeCallback"]);
  });

  test("bytes without the names give none", () => {
    assert.deepEqual(testOnlyNamesInBytes(new TextEncoder().encode("createCoreClient serveChild")), []);
  });
});

describe("baselineAnswerProblem", () => {
  test("a value that holds texts is no problem", () => {
    assert.equal(baselineAnswerProblem({ kind: "value", value: ["-- sql"] }), "none");
  });

  test("a thrown answer is a problem", () => {
    assert.match(baselineAnswerProblem({ kind: "thrown", thrown: { code: "RUNTIME_START_FAILED" } }), /threw/u);
  });

  test("an empty list is a problem", () => {
    assert.equal(baselineAnswerProblem({ kind: "value", value: [] }), "baselineSqlFileTexts() gave no baseline file");
  });

  test("an answer that is no envelope is a problem", () => {
    assert.equal(baselineAnswerProblem(undefined), "baselineSqlFileTexts() did not answer with an envelope");
  });
});
