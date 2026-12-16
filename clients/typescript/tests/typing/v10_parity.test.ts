import assert from "node:assert/strict";
import { spawnSync } from "node:child_process";
import path from "node:path";
import { describe, it } from "node:test";
import { fileURLToPath } from "node:url";

const TS_ROOT = path.resolve(path.dirname(fileURLToPath(import.meta.url)), "../..");

describe("the real client against the v10 model", () => {
  it("has no difference in calls, outcome kinds, reason kinds, lost-reply retry and code sets (needs bun)", () => {
    const res = spawnSync("bun", [path.join(TS_ROOT, "tests/support/parity/check-model.ts")], { cwd: TS_ROOT, encoding: "utf8", timeout: 300_000 });

    assert.equal(res.status, 0, `${res.stdout}\n${res.stderr}`);
    assert.match(res.stdout, /0 differences/);
  });
});
