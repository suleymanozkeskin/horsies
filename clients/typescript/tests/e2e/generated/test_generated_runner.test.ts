// The bun test entry of the generated-case runner: it selects the cases from the PERENNIAL_GEN_* options, runs each
// case on the TypeScript test runtime, writes its observation, judges the batch once with the Python checker and fails
// on any finding that no open corpus entry knows.

import assert from "node:assert/strict";
import { test } from "bun:test";

import {
  batchTimeoutMs,
  optionsFromEnvironment,
  optionsLabel,
  runBatch,
  selectPlan,
  summaryLine,
} from "./runner.ts";

const options = optionsFromEnvironment(process.env, process.cwd(), import.meta.dirname);
const plan = selectPlan(options);

if (plan.items.length === 0) {
  test("generated cases: no case selected", () => {
    console.log("no generated case selected: use PERENNIAL_GEN_SEED, PERENNIAL_GEN_CASE or PERENNIAL_GEN_SET");
  });
} else {
  test(
    `generated cases: ${optionsLabel(options)} (${String(plan.items.length)} items)`,
    async () => {
      const report = await runBatch(options, plan);

      console.log(summaryLine(report));

      for (const result of report.results) {
        if (result.outcome === "known") {
          console.log(`known ${result.id}: ${result.message}`);
        }
      }

      const failures = report.results.filter(
        (result) => result.outcome === "failed" || result.outcome === "not_observed",
      );

      if (failures.length > 0) {
        assert.fail(failures.map((result) => `[${result.id}] ${result.message}`).join("\n\n"));
      }
    },
    batchTimeoutMs(plan.items.length),
  );
}
