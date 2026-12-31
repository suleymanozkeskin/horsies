// Regression test of the TypeScript defect that LIM-02 found: `app.limits.listRuns` reads the run summary of a workflow
// run that holds a limit place (the app gives its limits the definitions that name each workflow's form), and never
// throws `PerennialDefect: core fact missing` for it.

import assert from "node:assert/strict";
import { describe, test } from "bun:test";

import {
  Definitions,
  Duration,
  RunDeadline,
  RunLimit,
  TestRuntime,
  defineDurableFunction,
  h,
  implement,
  ok,
  type Definitions as DefinitionsType,
  type DurableFunctionDefinition,
} from "../../../perennial/src/index.ts";

import { withTempDatabase } from "../../support/pg.ts";

const LIMIT_NAME = "ts_bug_workflow_limit";
const LIMIT = RunLimit(LIMIT_NAME, { initialMaxOpen: 1, whenFull: "WAIT" });

const LIMITED: DurableFunctionDefinition<{ readonly label: string }, null, never> = defineDurableFunction({
  name: "ts_bug_limited_flow",
  version: 1,
  input: h.object({ label: h.string() }),
  output: h.none(),
  execution: "SHARED_ASYNC",
  deadline: RunDeadline.after(Duration.minutes(5)),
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
  test("smallest reproduction: limits.listRuns returns the holding workflow run", async () => {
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

        const idle = await rt.runUntilIdle({ maxItems: 100 });

        assert.equal(idle.kind, "OK", JSON.stringify(idle));
        const listed = await rt.app.limits.listRuns(LIMIT_NAME, { role: "HOLDS_PLACE", pageSize: 10 });

        assert.equal(listed.kind, "FOUND", JSON.stringify(listed));

        if (listed.kind === "FOUND") {
          assert.equal(listed.value.items.length, 1, JSON.stringify(listed.value.items));
          assert.ok(
            listed.value.items[0] !== undefined && listed.value.items[0].runId.toText() === started.run.id.toText(),
            JSON.stringify(listed.value.items),
          );
        }
      } finally {
        await rt.close();
      }
    });
  }, 60_000);
});
