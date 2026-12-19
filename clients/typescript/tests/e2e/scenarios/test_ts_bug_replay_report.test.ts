// Smallest reproduction of the TypeScript finding in VER-02: ReplayFoundProblems has no report field (tested,
// notTested, couldNotTest). The Python result has `report` on found-problems outcomes.

import assert from "node:assert/strict";
import { describe, test } from "bun:test";

import { Horsies, TestRuntime } from "../../../horsies/src/index.ts";
import { withTempDatabase } from "../../support/pg.ts";

import { FIRST_BUILD, REORDERED_BUILD, program } from "./programs/claim_flow.ts";

describe("TypeScript finding: replayTest found-problems result", () => {
  test.failing("ReplayFoundProblems carries the replay report", async () => {
    await withTempDatabase("ts_bug_replay_report", async (url) => {
      const first = program("shared_async", FIRST_BUILD);
      const reordered = program("shared_async", REORDERED_BUILD);
      const created = await TestRuntime.create(first.definitions, { url });

      assert.equal(created.kind, "OK", JSON.stringify(created));

      if (created.kind !== "OK") {
        return;
      }

      const runtime = created.value;
      const other = Horsies.create(reordered.definitions, { database: { url } });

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

        const idle = await runtime.runUntilIdle({ maxSteps: 50 });

        assert.equal(idle.kind, "OK", JSON.stringify(idle));
        const replay = await other.value.ops.replayTest({ maxRuns: 100 });

        assert.equal(replay.kind, "REPLAY_FOUND_PROBLEMS", JSON.stringify(replay));

        if (replay.kind !== "REPLAY_FOUND_PROBLEMS") {
          return;
        }

        const report = (replay as unknown as { readonly report?: unknown }).report;

        assert.ok(report !== undefined, "ReplayFoundProblems has no report");
      } finally {
        await other.value.close();
        await runtime.close();
      }
    });
  }, 60_000);
});
