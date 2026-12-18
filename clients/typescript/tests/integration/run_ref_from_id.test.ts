import assert from "node:assert/strict";
import { describe, test } from "node:test";

import {
  defineDurableFunction,
  defineSignal,
  defineTask,
  Definitions,
  DurableRunRef,
  Duration,
  GraphRunRef,
  h,
  implement,
  ok,
  Retention,
  TaskRunRef,
  TestRuntime,
  WorkflowRunId,
} from "../../horsies/src/index.ts";
import { getAddon, unwrapSync } from "../../horsies/src/v9/bridge.ts";
import { withTempDatabase } from "../support/pg.ts";

const SIGNAL = defineSignal({ name: "ref_resume", payload: h.object({ note: h.string() }), bufferLimit: 4 });
const TASK = defineTask({ name: "ref_task", input: h.int(), output: h.int(), execution: "SHARED_ASYNC", timeout: Duration.seconds(5) });

const WAITING = defineDurableFunction({
  name: "ref_waiting",
  version: 3,
  input: h.object({ label: h.string() }),
  output: h.object({ note: h.string() }),
  execution: "SHARED_ASYNC",
  deadline: Duration.minutes(5),
  retention: Retention.days(1),
  signals: [SIGNAL],
});

const DEFINITIONS = Definitions({
  tasks: [implement(TASK, async (_a, i) => ok(i))],
  workflows: [
    implement(WAITING, async (ctx, input) => {
      const arrived = await ctx.waitFirst([SIGNAL.arrival()], { until: Duration.minutes(5) });

      return ok({ note: arrived.kind === "FIRST" ? `${input.label}:${arrived.value.payload.note}` : "timed_out" });
    }),
  ],
});

function readFails(read: () => unknown): string {
  try {
    read();
  } catch (thrown) {
    return thrown instanceof Error ? thrown.name : "non-error";
  }

  return "no throw";
}

describe("a run ref made from an id alone carries no made-up name or version", () => {
  test("its name and version are not readable, and are not copied by a spread", async () => {
    await withTempDatabase("ref_from_id", async (databaseUrl) => {
      const created = await TestRuntime.create(DEFINITIONS, { url: databaseUrl });

      assert.ok(created.kind === "OK", JSON.stringify(created));

      try {
        const started = await created.value.app.start(WAITING, { label: "a" });

        assert.equal(started.kind, "STARTED");

        const durable = DurableRunRef.ofId(started.run.id);
        const graph = GraphRunRef.ofId(started.run.id);
        const taskRef = TaskRunRef.ofId(TASK.ref(started.run.id as never).id);

        assert.equal(readFails(() => durable.workflowName), "HorsiesDefect");
        assert.equal(readFails(() => durable.workflowVersion), "HorsiesDefect");
        assert.equal(readFails(() => graph.workflowName), "HorsiesDefect");
        assert.equal(readFails(() => taskRef.taskName), "HorsiesDefect");
        assert.equal("workflowName" in JSON.parse(JSON.stringify(durable)), false);
      } finally {
        await created.value.close();
      }
    });
  });

  test("a signal by a ref from the id reaches the run, and the ref of app.workflowRun names the run", async () => {
    await withTempDatabase("ref_signal", async (databaseUrl) => {
      const created = await TestRuntime.create(DEFINITIONS, { url: databaseUrl });

      assert.ok(created.kind === "OK", JSON.stringify(created));

      const rt = created.value;

      try {
        const started = await rt.app.start(WAITING, { label: "a" });

        assert.equal(started.kind, "STARTED");
        assert.equal((await rt.runUntilIdle({ maxSteps: 200 })).kind, "OK");

        const signaled = await rt.app.signal(DurableRunRef.ofId(started.run.id), SIGNAL, { note: "via_id" });

        assert.equal(signaled.kind, "SIGNALED", JSON.stringify(signaled));
        assert.equal((await rt.runUntilIdle({ maxSteps: 200 })).kind, "OK");

        const ended = await rt.app.wait(started.run, { maxWait: Duration.seconds(5) });

        assert.equal(ended.kind, "COMPLETED", JSON.stringify(ended));
        assert.deepEqual((ended as unknown as { value: unknown }).value, { note: "a:via_id" });

        const found = await rt.app.workflowRun(started.run.id);

        assert.equal(found.kind, "FOUND", JSON.stringify(found));

        const ref = (found as unknown as { value: { workflowName: string; workflowVersion: number; form: string } }).value;

        assert.deepEqual([ref.workflowName, ref.workflowVersion, ref.form], ["ref_waiting", 3, "DURABLE_FUNCTION"]);
      } finally {
        await rt.close();
      }
    });
  });

  test("a signal by a ref from the id of a run that does not exist is NOT_SIGNALED with a closed reason", async () => {
    await withTempDatabase("ref_signal_missing", async (databaseUrl) => {
      const created = await TestRuntime.create(DEFINITIONS, { url: databaseUrl });

      assert.ok(created.kind === "OK", JSON.stringify(created));

      const rt = created.value;

      try {
        // A run id of no run: the text form of a fixed uuid that no start made.
        const text = unwrapSync("formatWorkflowRunId", () => getAddon().formatWorkflowRunId("01900000-0000-7000-8000-000000000000")).value;
        const parsed = WorkflowRunId.parse(text ?? "");

        assert.equal(parsed.kind, "OK");

        const signaled = await rt.app.signal(DurableRunRef.ofId((parsed as unknown as { value: never }).value), SIGNAL, { note: "n" });

        assert.notEqual(signaled.kind, "SIGNALED");
        assert.equal(signaled.kind, "NOT_SIGNALED", JSON.stringify(signaled));
        assert.equal((signaled as unknown as { reason: { code?: string; kind: string } }).reason.kind, "RUN_NOT_FOUND");
      } finally {
        await rt.close();
      }
    });
  });
});
