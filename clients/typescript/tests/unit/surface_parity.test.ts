import assert from "node:assert/strict";
import { spawnSync } from "node:child_process";
import path from "node:path";
import { describe, it } from "node:test";
import { fileURLToPath } from "node:url";

const HERE = path.dirname(fileURLToPath(import.meta.url));
const TS_ROOT = path.resolve(HERE, "../..");
const SPEC_ROOT = path.resolve(TS_ROOT, "../../spec");

/** The longest that the checker runs. It compiles the types of the client, which takes seconds on a busy host. */
const CHECKER_BOUND_MS = 60_000;

describe("v10 model parity of the real client", () => {
  it("the parity checker of spec finds no difference on the entry of the client", { timeout: CHECKER_BOUND_MS }, () => {
    const res = spawnSync(
      "python3",
      ["-I", path.join(SPEC_ROOT, "tools/check_parity.py"), "--language", "typescript", "--path", path.join(TS_ROOT, "perennial/src/index.ts")],
      { cwd: SPEC_ROOT, encoding: "utf8", timeout: CHECKER_BOUND_MS },
    );

    assert.equal(res.status, 0, `${res.stdout}\n${res.stderr}`);
    assert.match(res.stdout, / 0 differences/);
  });
});
