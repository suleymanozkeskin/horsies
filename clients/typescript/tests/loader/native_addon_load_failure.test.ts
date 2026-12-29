// A failed addon load inside a caller of the call layer throws its own error, `RuntimeStartFailed`, and not
// `ClientDefect`: the caller takes the addon before the call. The first load of a process is kept, so the case runs in a
// process of its own.

import assert from "node:assert/strict";
import { describe, test } from "node:test";

import { runChildCase } from "../support/run_child_case.ts";

const CHILD_CASE_BOUND_MS = 30_000;

describe("a failed addon load in a caller of the call layer", () => {
  test("callAddon throws RuntimeStartFailed that names the source and the cause", () => {
    const ended = runChildCase("addon_load_failure_case.ts", "unused", CHILD_CASE_BOUND_MS);
    const thrown = JSON.parse(ended.stdout) as { readonly name: string; readonly code: string; readonly message: string };

    assert.equal(thrown.name, "RuntimeStartFailed");
    assert.equal(thrown.code, "RUNTIME_START_FAILED");
    assert.match(thrown.message, /the native addon did not load from the dev build \/builds\/perennial\.node: no such file/u);
  });
});
