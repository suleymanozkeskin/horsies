// The clean replay report of VER-01. Python reads `report.groups == ()`; in TypeScript the quarantine groups are a fact of
// `REPLAY_FOUND_PROBLEMS` only (the model, and the TypeScript and Rust specifications: `ReplayReport` holds `tested`,
// `notTested` and `couldNotTest`). A second `groups` in the report would hold the same fact twice. So a clean report
// holds exactly the three facts of the specification, and no quarantine group can be in it.

import assert from "node:assert/strict";
import { describe, test } from "bun:test";

import { TestRuntime } from "../../../perennial/src/index.ts";
import { withTempDatabase } from "../../support/pg.ts";

import { FIRST_BUILD, program } from "./programs/claim_flow.ts";

describe("the clean replay report", () => {
  test("holds tested, notTested and couldNotTest, and no group", async () => {
    await withTempDatabase("ts_bug_replay_report_groups", async (url) => {
      const definitions = program("shared_async", FIRST_BUILD).definitions;
      // The test runtime installs the schema, so the replay test runs (on a database with no schema it is NOT_TESTED).
      const created = await TestRuntime.create(definitions, { url });

      assert.equal(created.kind, "OK", JSON.stringify(created));

      if (created.kind !== "OK") {
        return;
      }

      const runtime = created.value;

      try {
        const replay = await runtime.app.ops.replayTest({ maxRuns: 100 });

        assert.equal(replay.kind, "REPLAY_CLEAN", JSON.stringify(replay));

        if (replay.kind !== "REPLAY_CLEAN") {
          return;
        }

        assert.deepEqual(Object.keys(replay.report).sort(), ["couldNotTest", "notTested", "tested"], JSON.stringify(replay.report));
        assert.deepEqual(replay.report, { tested: 0, notTested: 0, couldNotTest: [] }, JSON.stringify(replay.report));
      } finally {
        await runtime.close();
      }
    });
  }, 60_000);
});
