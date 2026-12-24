// Smallest reproduction of the finding that DUR-02 (the database-steps test) hit: a workflow run that tx.afterCommit.start starts
// inside a database step has origin SENT_BY_RUN of the parent workflow run and the database step (the held start of the
// step transaction once carried no step lineage, so the origin read SENT_BY_CALLER).

import assert from "node:assert/strict";
import { describe, test } from "bun:test";

import {
  Definitions,
  Duration,
  Retention,
  RunFilter,
  TestRuntime,
  defineDatabaseStepTask,
  defineDurableFunction,
  h,
  implement,
  ok,
} from "../../../horsies/src/index.ts";

import { withTempDatabase } from "../../support/pg.ts";
import * as invariants from "./invariants.ts";

const CHILD = defineDurableFunction({
  name: "ts_bug_tx_start_child",
  version: 1,
  input: h.none(),
  output: h.none(),
  execution: "SHARED_ASYNC",
  deadline: Duration.minutes(5),
  retention: Retention.days(1),
});

const START_CHILD = defineDatabaseStepTask({
  name: "ts_bug_tx_start_step",
  input: h.none(),
  output: h.none(),
  timeout: Duration.seconds(30),
});

const PARENT = defineDurableFunction({
  name: "ts_bug_tx_start_parent",
  version: 1,
  input: h.none(),
  output: h.none(),
  execution: "SHARED_ASYNC",
  deadline: Duration.minutes(5),
  retention: Retention.days(1),
  waitsOn: [START_CHILD],
});

const DEFINITIONS = Definitions({
  tasks: [
    implement(START_CHILD, async (tx) => {
      const started = await tx.afterCommit.start(CHILD, null);

      assert.equal(started.kind, "START_HELD", JSON.stringify(started));

      return ok(null);
    }),
  ],
  workflows: [
    implement(CHILD, async () => ok(null)),
    implement(PARENT, async (ctx) => {
      const step = await ctx.runDatabaseStep(START_CHILD, null);

      if (step.kind === "COMPLETED") {
        return ok(null);
      }

      if (step.kind === "NOT_COMPLETED") {
        return step;
      }

      throw new Error(`unexpected database step end ${JSON.stringify(step)}`);
    }),
  ],
});

describe("TypeScript finding: tx.afterCommit.start inside a database step", () => {
  test("smallest reproduction: the started run has origin SENT_BY_RUN of the parent run and step", async () => {
    await withTempDatabase("ts_bug_tx_start_origin", async (url) => {
      const created = await TestRuntime.create(DEFINITIONS, { url });

      assert.equal(created.kind, "OK", JSON.stringify(created));

      if (created.kind !== "OK") {
        return;
      }

      const rt = created.value;

      try {
        const started = await rt.app.start(PARENT, null);

        assert.equal(started.kind, "STARTED", JSON.stringify(started));

        if (started.kind !== "STARTED") {
          return;
        }

        for (let round = 0; round < 4; round += 1) {
          const idle = await rt.runUntilIdle({ maxItems: 200 });

          assert.equal(idle.kind, "OK", JSON.stringify(idle));
        }

        const runs = await rt.app.ops.listRuns(
          RunFilter.workflowRuns({ workflow: CHILD }),
          { pageSize: invariants.PAGE_SIZE },
        );

        assert.equal(runs.kind, "FOUND", JSON.stringify(runs));

        if (runs.kind !== "FOUND") {
          return;
        }

        assert.equal(runs.value.items.length, 1, JSON.stringify(runs.value.items));
        const item = runs.value.items[0];

        assert.ok(item !== undefined, "missing child run");
        const child = CHILD.ref(item.run as never);

        await invariants.checkOrigin(rt.app, child, {
          kind: "SENT_BY_RUN",
          run: started.run.id,
          step: 1,
        });
      } finally {
        await rt.close();
      }
    });
  }, 60_000);
});
