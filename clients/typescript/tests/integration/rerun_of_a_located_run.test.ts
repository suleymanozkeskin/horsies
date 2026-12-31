// The rerun of a run that the app found by its id: the new run has the name, the version and the form of its source.

import assert from "node:assert/strict";
import { describe, test } from "node:test";

import { Definitions, Queue, RunDeadline, TestRuntime, defineDurableFunction, h, implement, ok, ignore } from "../../perennial/src/index.ts";
import { assertKind, assertOk } from "../support/outcomes.ts";
import { withTempDatabase } from "../support/pg.ts";

const flow = defineDurableFunction({
  name: "located_rerun_flow",
  version: 4,
  input: h.none(),
  output: h.none(),
  execution: "SHARED_ASYNC",
  deadline: RunDeadline.NO_DEADLINE,
  queue: Queue("located_rerun_q", { priority: 50 }),
});

const DEFINITIONS = Definitions({ tasks: [], workflows: [implement(flow, async () => ok(null))] });

describe("the rerun of a run that app.workflowRun found", () => {
  test("has the name, the version and the form of its source", async () => {
    await withTempDatabase("located_rerun", async (url) => {
      const rt = assertOk(await TestRuntime.create(DEFINITIONS, { url }));

      try {
        const started = assertKind(await rt.app.start(flow, null), "STARTED").run;

        ignore(assertKind(await rt.app.cancel(started, { reason: "r", runningSteps: "STOP_RUNNING_STEPS" }), "APPLIED"));
        assertOk(await rt.runUntilIdle({ maxItems: 100 }));

        const located = assertKind(await rt.app.workflowRun(started.id), "FOUND").value;

        assert.ok(located.form === "DURABLE_FUNCTION");

        const { run } = assertKind(await rt.app.rerun(located, { reason: "again" }), "RERUN");

        assert.deepEqual([run.workflowName, run.workflowVersion, run.form], ["located_rerun_flow", 4, "DURABLE_FUNCTION"]);
      } finally {
        await rt.close();
      }
    });
  });
});
