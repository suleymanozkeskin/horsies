import assert from "node:assert/strict";
import path from "node:path";
import { describe, it } from "node:test";
import { fileURLToPath } from "node:url";

import { checkModelParity } from "../support/check_model.ts";

const HERE = path.dirname(fileURLToPath(import.meta.url));
const TS_ROOT = path.resolve(HERE, "../..");
const V10_ROOT = path.resolve(TS_ROOT, "../../../../roadmap/durable-execution/redesign/api/v10");

describe("v10 model parity of the real client types", () => {
  it("every call of the model has the outcomes, reasons, lost-reply retry and code sets of the model", () => {
    const result = checkModelParity({
      v10Root: V10_ROOT,
      clientIndex: path.join(TS_ROOT, "horsies/src/index.ts"),
      nodeTypesRoot: path.join(TS_ROOT, "node_modules/@types"),
    });

    assert.ok(result.checkedCalls >= 140, `only ${result.checkedCalls} call forms checked`);
    assert.deepEqual(result.differences, []);
  });
});
