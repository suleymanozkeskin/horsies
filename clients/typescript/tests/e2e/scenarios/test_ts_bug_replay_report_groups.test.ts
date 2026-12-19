// Smallest reproduction of the TypeScript finding in VER-01: `ReplayReport` has `tested`, `notTested` and
// `couldNotTest` but no `groups` field, while the Python replay report carries `groups == ()` on a clean replay.

import assert from "node:assert/strict";
import { describe, test } from "bun:test";

import { Horsies } from "../../../horsies/src/index.ts";
import { withTempDatabase } from "../../support/pg.ts";

import { FIRST_BUILD, program } from "./programs/claim_flow.ts";

describe("TypeScript finding: clean replay report groups", () => {
  test.failing("ReplayReport carries the empty groups list", async () => {
    await withTempDatabase("ts_bug_replay_report_groups", async (url) => {
      const definitions = program("shared_async", FIRST_BUILD).definitions;
      const created = Horsies.create(definitions, { database: { url } });

      assert.equal(created.kind, "OK", JSON.stringify(created));

      if (created.kind !== "OK") {
        return;
      }

      const app = created.value;

      try {
        const replay = await app.ops.replayTest({ maxRuns: 100 });

        assert.equal(replay.kind, "REPLAY_CLEAN", JSON.stringify(replay));

        if (replay.kind !== "REPLAY_CLEAN") {
          return;
        }

        const report = replay.report as typeof replay.report & { readonly groups?: readonly unknown[] };

        assert.deepEqual(report.groups, [], JSON.stringify(replay.report));
      } finally {
        await app.close();
      }
    });
  }, 60_000);
});
