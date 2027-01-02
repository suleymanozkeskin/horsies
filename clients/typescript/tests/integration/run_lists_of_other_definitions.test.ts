// A run list shows the runs of the database, not only the runs of the workflows that the app defines: an operator tool,
// or a build that no longer has a workflow, lists its runs too. The core gives the form of each run.

import assert from "node:assert/strict";
import { test } from "node:test";

import {
  AllOf,
  defineDurableFunction,
  defineGraph,
  defineTask,
  Definitions,
  Duration,
  h,
  Perennial,
  implement,
  ok,
  Retention,
  RunDeadline,
  RunFilter,
  RunLimit,
  TestRuntime,
} from "../../perennial/src/index.ts";
import { withTempDatabase } from "../support/pg.ts";

const LIMIT = RunLimit("list_other_limit", { initialMaxOpen: 10, whenFull: "REFUSE" });

const TASK = defineTask({ name: "list_other_task", input: h.int(), output: h.int(), execution: "SHARED_ASYNC", timeout: Duration.seconds(10) });

const DURABLE = defineDurableFunction({
  name: "list_other_durable",
  version: 1,
  input: h.int(),
  output: h.int(),
  execution: "SHARED_ASYNC",
  deadline: RunDeadline.after(Duration.hours(1)),
  retention: Retention.days(1),
  runLimit: LIMIT,
});

const GRAPH = defineGraph({
  name: "list_other_graph",
  version: 1,
  input: h.int(),
  output: h.int(),
  execution: "SHARED_ASYNC",
  deadline: RunDeadline.after(Duration.hours(1)),
  retention: Retention.days(1),
  runLimit: LIMIT,
});

const taskBody = implement(TASK, async (_attempt, value) => ok(value));

const ALL = Definitions({
  tasks: [taskBody],
  workflows: [
    implement(DURABLE, async (ctx, value) => {
      await ctx.sleep(Duration.minutes(30));

      return ok(value);
    }),
    implement(GRAPH, {
      checkInputs: [1],
      build(g, value) {
        const node = g.task("node", TASK, value);

        return g.end({ output: node, completesWhen: AllOf([node]) });
      },
    }),
  ],
});

const NO_WORKFLOW = Definitions({ tasks: [taskBody] });

/** The bound of a test that creates a test runtime on a fresh database (the default of bun is 5 s). */
const TEST_TIMEOUT_MS = 120_000;

test("the run lists show a workflow run that the app does not define", { timeout: TEST_TIMEOUT_MS }, async () => {
  await withTempDatabase("list_other", async (databaseUrl) => {
    const created = await TestRuntime.create(ALL, { url: databaseUrl });

    assert.ok(created.kind === "OK", JSON.stringify(created));

    const rt = created.value;

    try {
      const durable = await rt.app.start(DURABLE, 1);
      const graph = await rt.app.start(GRAPH, 2);

      assert.ok(durable.kind === "STARTED" && graph.kind === "STARTED");
      assert.equal((await rt.runUntilIdle({ maxItems: 500 })).kind, "OK");

      const operator = Perennial.create(NO_WORKFLOW, { database: { url: databaseUrl } });

      assert.ok(operator.kind === "OK", JSON.stringify(operator));

      const app = operator.value;

      try {
        const forms = new Map<string, string>();

        for (const filter of [RunFilter.openWorkflowRuns(), RunFilter.endedWorkflowRuns({ children: "INCLUDED" })]) {
          const listed = await app.ops.listRuns(filter, { pageSize: 10 });

          assert.ok(listed.kind === "FOUND", listed.kind);

          for (const item of listed.value.items) {
            forms.set(item.runId.toText(), item.form);
          }
        }

        assert.deepEqual(
          new Map([...forms].sort()),
          new Map(
            [
              [durable.run.id.toText(), "DURABLE_FUNCTION"] as const,
              [graph.run.id.toText(), "GRAPH"] as const,
            ].sort(),
          ),
        );

        const holders = await app.limits.listRuns("list_other_limit", { pageSize: 10 });

        assert.ok(holders.kind === "FOUND", holders.kind);
        assert.equal(holders.value.items.find((item) => item.runId.toText() === durable.run.id.toText())?.form, "DURABLE_FUNCTION");
      } finally {
        await app.close();
      }
    } finally {
      await rt.close();
    }
  });
});
