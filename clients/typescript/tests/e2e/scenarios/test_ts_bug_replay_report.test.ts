// Regression test of the TypeScript gap that VER-02 found: ReplayFoundProblems carries the report of the test (tested,
// notTested, couldNotTest) beside its groups, as the model and the Python result have it.

import assert from "node:assert/strict";
import { describe, test } from "bun:test";

import { Perennial, TestRuntime } from "../../../perennial/src/index.ts";
import { withTempDatabase } from "../../support/pg.ts";

import * as ledger from "./ledger.ts";

import { FIRST_BUILD, REORDERED_BUILD, program } from "./programs/claim_flow.ts";

describe("TypeScript finding: replayTest found-problems result", () => {
  test("ReplayFoundProblems carries the replay report", async () => {
    await withTempDatabase("ts_bug_replay_report", async (url) => {
      // The bodies of the claim flow write the ledger of the scenario database (`DATABASE_URL`): with no ledger they
      // fail, the run ends, and the replay has no open run to test.
      await ledger.install(url);
      const previousUrl = process.env[ledger.DATABASE_URL_VARIABLE];

      process.env[ledger.DATABASE_URL_VARIABLE] = url;

      const first = program("shared_async", FIRST_BUILD);
      const reordered = program("shared_async", REORDERED_BUILD);
      const created = await TestRuntime.create(first.definitions, { url });

      assert.equal(created.kind, "OK", JSON.stringify(created));

      if (created.kind !== "OK") {
        return;
      }

      const runtime = created.value;
      const other = Perennial.create(reordered.definitions, { database: { url } });

      assert.equal(other.kind, "OK", JSON.stringify(other));

      if (other.kind !== "OK") {
        await runtime.close();

        return;
      }

      try {
        const started = await runtime.app.start(first.claimFlow, { claimId: "R1" });

        assert.equal(started.kind, "STARTED", JSON.stringify(started));

        if (started.kind !== "STARTED") {
          return;
        }

        const idle = await runtime.runUntilIdle({ maxItems: 50 });

        assert.equal(idle.kind, "OK", JSON.stringify(idle));
        const replay = await other.value.ops.replayTest({ maxRuns: 100 });

        assert.equal(replay.kind, "REPLAY_FOUND_PROBLEMS", JSON.stringify(replay));

        if (replay.kind !== "REPLAY_FOUND_PROBLEMS") {
          return;
        }

        // The one open run was tested (the reorder breaks it); none was above maxRuns or could not be tested.
        assert.deepEqual(replay.report, { tested: 1, notTested: 0, couldNotTest: [] }, JSON.stringify(replay));
        assert.equal(replay.groups.length, 1, JSON.stringify(replay));
      } finally {
        await other.value.close();
        await runtime.close();

        if (previousUrl === undefined) {
          delete process.env[ledger.DATABASE_URL_VARIABLE];
        } else {
          process.env[ledger.DATABASE_URL_VARIABLE] = previousUrl;
        }
      }
    });
  }, 60_000);
});
