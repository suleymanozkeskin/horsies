// Smallest reproduction of the TypeScript product finding that LIM-02 hits: `app.limits.listRuns` decodes its run
// summaries with `workflowFormLookup(definitions)`, but `createHorsiesApp` calls `createLimits(client)` with no
// definitions (`horsies/src/v9/app.ts` line 2695). A run summary of a workflow run (a durable function or a graph that
// holds or waits for a limit place) therefore throws
// `HorsiesDefect: ops.listRuns: core fact missing: the core listed a run of workflow <name>, which this build does not
// register, so its form is unknown` instead of returning the Found page.

import assert from "node:assert/strict";
import { describe, test } from "bun:test";

import {
  Definitions,
  Duration,
  RunLimit,
  TestRuntime,
  defineDurableFunction,
  h,
  implement,
  ok,
  type Definitions as DefinitionsType,
  type DurableFunctionDefinition,
} from "../../../horsies/src/index.ts";

import { withTempDatabase } from "../../support/pg.ts";

const LIMIT_NAME = "ts_bug_workflow_limit";
const LIMIT = RunLimit(LIMIT_NAME, { initialMaxOpen: 1, whenFull: "WAIT" });

const LIMITED: DurableFunctionDefinition<{ readonly label: string }, null, never> = defineDurableFunction({
  name: "ts_bug_limited_flow",
  version: 1,
  input: h.object({ label: h.string() }),
  output: h.none(),
  execution: "SHARED_ASYNC",
  deadline: Duration.minutes(5),
  runLimit: LIMIT,
});

const DEFINITIONS: DefinitionsType = Definitions({
  workflows: [
    implement(LIMITED, async (ctx) => {
      await ctx.sleep(Duration.minutes(4));

      return ok(null);
    }),
  ],
});

describe("TypeScript product finding: limits.listRuns of a workflow run summary", () => {
  test.failing("smallest reproduction: limits.listRuns returns the holding workflow run", async () => {
    await withTempDatabase("limits_workflow_summary", async (url) => {
      const created = await TestRuntime.create(DEFINITIONS, { url });

      assert.equal(created.kind, "OK", JSON.stringify(created));

      if (created.kind !== "OK") {
        return;
      }

      const rt = created.value;

      try {
        const started = await rt.app.start(LIMITED, { label: "holder" });

        assert.equal(started.kind, "STARTED", JSON.stringify(started));

        if (started.kind !== "STARTED") {
          return;
        }

        const idle = await rt.runUntilIdle({ maxSteps: 100 });

        assert.equal(idle.kind, "OK", JSON.stringify(idle));
        const listed = await rt.app.limits.listRuns(LIMIT_NAME, { role: "HOLDS_PLACE", pageSize: 10 });

        assert.equal(listed.kind, "FOUND", JSON.stringify(listed));

        if (listed.kind === "FOUND") {
          assert.equal(listed.value.items.length, 1, JSON.stringify(listed.value.items));
          assert.ok(
            listed.value.items[0] !== undefined && listed.value.items[0].run.toText() === started.run.id.toText(),
            JSON.stringify(listed.value.items),
          );
        }
      } finally {
        await rt.close();
      }
    });
  }, 60_000);
});
