// A failure that no code of a body awaits never ends a child, whatever value it is: the other runs of the child go on.
// On Bun and on Node.

import assert from "node:assert/strict";
import { execFileSync, spawnSync } from "node:child_process";
import path from "node:path";
import { describe, test } from "node:test";

const CASE = path.resolve(import.meta.dirname, "../support/detached_failure_case.ts");
const CASE_BOUND_MS = 30_000;

/** The runtimes of this host by name. */
function runtimes(): readonly (readonly [string, string])[] {
  return ["bun", "node"].map((name) => [name, execFileSync("which", [name], { encoding: "utf8" }).trim()] as const);
}

describe("a detached failure with a value that has no text", () => {
  for (const [runtime, runtimePath] of runtimes()) {
    for (const form of ["thrown", "rejected"] as const) {
      test(`leaves the child running and writes one line: ${form} [${runtime}]`, () => {
        const ended = spawnSync(runtimePath, [CASE, form], { encoding: "utf8", timeout: CASE_BOUND_MS });

        assert.equal(ended.status, 0, `signal=${String(ended.signal)} stderr=${ended.stderr}`);
        assert.equal(ended.stdout, "still running\n");
        assert.match(ended.stderr, /perennial child: (unhandled rejection|uncaught error) of a detached body part/u);
      });
    }
  }
});
