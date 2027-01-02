// The run ids of a replay report of a test runtime name the runs in later calls. Needs the addon
// (PERENNIAL_NATIVE_ADDON_PATH) and the test database.

import assert from "node:assert/strict";
import { describe, test } from "node:test";

import { defineDurableFunction, Definitions, Duration, DurableRunRef, h, implement, ok, Retention, RunDeadline, TestRuntime } from "../../perennial/src/index.ts";
import { requireDevAddon } from "../../perennial/src/native/dev-addon.ts";
import { withTempDatabase } from "../support/pg.ts";
import { assertKind, assertOk } from "../support/outcomes.ts";

requireDevAddon();

const FLOW = defineDurableFunction({
  name: "replayed_flow",
  version: 1,
  input: h.none(),
  output: h.int(),
  execution: "SHARED_ASYNC",
  deadline: RunDeadline.after(Duration.hours(2)),
  retention: Retention.days(1),
});

describe("the runs of a replay report", () => {
  test("are ids that a call takes", async () => {
    await withTempDatabase("replay_run_ids", async (databaseUrl) => {
      // The body of the next build records a value where the first build sleeps.
      let build: "FIRST" | "NEXT" = "FIRST";

      const definitions = Definitions({
        workflows: [
          implement(FLOW, async (ctx) => {
            switch (build) {
              case "FIRST":
                await ctx.sleep(Duration.hours(1));
                break;
              case "NEXT":
                assertOk(await ctx.record(h.int(), () => 1));
                break;
            }

            return ok(1);
          }),
        ],
      });

      const runtime = assertOk(await TestRuntime.create(definitions, { url: databaseUrl }));

      try {
        const started = assertKind(await runtime.app.start(FLOW, null), "STARTED");

        assertOk(await runtime.runUntilIdle({ maxItems: 50 }));
        build = "NEXT";

        const replay = assertKind(await runtime.app.ops.replayTest({ maxRuns: 10 }), "REPLAY_FOUND_PROBLEMS");
        const [run] = replay.groups[0].runs;

        assert.ok(run !== undefined, JSON.stringify(replay.groups));
        assert.equal(run.toText(), started.run.id.toText());
        assert.equal((await runtime.app.state(DurableRunRef.ofId(run))).kind, "FOUND");
      } finally {
        await runtime.close();
      }
    });
  });
});
