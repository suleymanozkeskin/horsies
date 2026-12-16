import assert from "node:assert/strict";
import { spawnSync } from "node:child_process";
import path from "node:path";
import { describe, it } from "node:test";
import { fileURLToPath } from "node:url";

const HERE = path.dirname(fileURLToPath(import.meta.url));
const TS_ROOT = path.resolve(HERE, "../..");
const V10_ROOT = path.resolve(TS_ROOT, "../../../../roadmap/durable-execution/redesign/api/v10");

describe("v10 model parity of the real client", () => {
  it("the parity checker of api/v10 finds no difference on the entry of the client", () => {
    const res = spawnSync(
      "python3",
      ["-I", path.join(V10_ROOT, "tools/check_parity.py"), "--language", "typescript", "--path", path.join(TS_ROOT, "horsies/src/index.ts")],
      { cwd: V10_ROOT, encoding: "utf8", timeout: 600_000 },
    );

    assert.equal(res.status, 0, `${res.stdout}\n${res.stderr}`);
    assert.match(res.stdout, / 0 differences/);
  });
});
