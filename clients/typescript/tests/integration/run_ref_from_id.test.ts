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
  ignore,
  implement,
  NOT_KNOWN,
  ok,
  Once,
  Retention,
  TaskRunRef,
  TestRuntime,
  WorkflowRunId,
} from "../../perennial/src/index.ts";
import { getAddon, unwrapSync } from "../../perennial/src/engine/bridge.ts";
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
      const arrived = await ctx.wait(SIGNAL.arrival(), { until: Duration.minutes(5) });

      return ok({ note: arrived.kind === "SIGNAL_RECEIVED" ? `${input.label}:${arrived.payload.note}` : "timed_out" });
    }),
  ],
});

/** The bound of a test that creates a test runtime on a fresh database and waits for its runs and their ends (the default of bun is 5 s). */
const TEST_TIMEOUT_MS = 120_000;

describe("a run ref made from an id alone carries no made-up name or version", () => {
  test("its name and version are not readable, and are not copied by a spread", { timeout: TEST_TIMEOUT_MS }, async () => {
    await withTempDatabase("ref_from_id", async (databaseUrl) => {
      const created = await TestRuntime.create(DEFINITIONS, { url: databaseUrl });

      assert.ok(created.kind === "OK", JSON.stringify(created));

      try {
        const started = await created.value.app.start(WAITING, { label: "a" });

        assert.equal(started.kind, "STARTED");

        const durable = DurableRunRef.ofId(started.run.id);
        const graph = GraphRunRef.ofId(started.run.id);
        const taskRef = TaskRunRef.ofId(TASK.ref(started.run.id as never).id);

        assert.equal(durable.workflowName, NOT_KNOWN);
        assert.equal(durable.workflowVersion, NOT_KNOWN);
        assert.equal(graph.workflowName, NOT_KNOWN);
        assert.equal(graph.workflowVersion, NOT_KNOWN);
        assert.equal(taskRef.taskName, NOT_KNOWN);
        assert.deepEqual(durable.workflowName, { kind: "NOT_KNOWN" });
      } finally {
        await created.value.close();
      }
    });
  });

  test("a signal by a ref from the id reaches the run, and the ref of app.workflowRun names the run", { timeout: TEST_TIMEOUT_MS }, async () => {
    await withTempDatabase("ref_signal", async (databaseUrl) => {
      const created = await TestRuntime.create(DEFINITIONS, { url: databaseUrl });

      assert.ok(created.kind === "OK", JSON.stringify(created));

      const rt = created.value;

      try {
        const started = await rt.app.start(WAITING, { label: "a" });

        assert.equal(started.kind, "STARTED");
        assert.equal((await rt.runUntilIdle({ maxItems: 200 })).kind, "OK");

        const signaled = await rt.app.signal(DurableRunRef.ofId(started.run.id), SIGNAL, { note: "via_id" });

        assert.equal(signaled.kind, "SIGNALED", JSON.stringify(signaled));
        assert.equal((await rt.runUntilIdle({ maxItems: 200 })).kind, "OK");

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

  test("a signal by a ref from the id of a run that does not exist is NOT_SIGNALED with a closed reason", { timeout: TEST_TIMEOUT_MS }, async () => {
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

  test("rerun of an id-only ref locates the run outside and inside a caller transaction (unkeyed and keyed)", { timeout: TEST_TIMEOUT_MS }, async () => {
    await withTempDatabase("ref_rerun_of_id", async (databaseUrl) => {
      const created = await TestRuntime.create(DEFINITIONS, { url: databaseUrl });

      assert.ok(created.kind === "OK", JSON.stringify(created));

      const rt = created.value;
      const { Client } = await import("pg");
      const pg = new Client({ connectionString: databaseUrl });

      await pg.connect();

      try {
        const startedWf = await rt.app.start(WAITING, { label: "wf" });
        const startedTask = await rt.app.send(TASK, 41);

        assert.ok(startedWf.kind === "STARTED" && startedTask.kind === "SENT");

        const wfById = DurableRunRef.ofId(startedWf.run.id);
        const taskById = TaskRunRef.ofId(startedTask.run.id);

        ignore(await rt.app.cancel(wfById, { runningSteps: "STOP_RUNNING_STEPS", reason: "end-for-rerun" }));
        ignore(await rt.app.cancel(taskById, { scope: "STOP_IF_RUNNING", reason: "end-for-rerun" }));
        ignore(await rt.runUntilIdle({ maxItems: 1000 }));

        // Outside caller transaction: both locate by id.
        const wfRerun = await rt.app.rerun(wfById, { reason: "outside-wf" });
        const taskRerun = await rt.app.rerun(taskById, { reason: "outside-task" });

        assert.equal(wfRerun.kind, "RERUN", JSON.stringify(wfRerun));
        assert.equal(taskRerun.kind, "RERUN", JSON.stringify(taskRerun));

        // Inside caller transaction on Perennial db (unkeyed inline + keyed held).
        await pg.query("BEGIN");

        const txWf = await rt.app.inTransaction(pg, (tx) => tx.now.rerun(wfById, { reason: "tx-wf" }));
        const txTask = await rt.app.inTransaction(pg, (tx) => tx.now.rerun(taskById, { reason: "tx-task" }));

        const txWfKeyed = await rt.app.inTransaction(pg, (tx) =>
          tx.afterCommit.rerunKeyed(wfById, { key: Once.forever("nk-wf-rerun-key"), reason: "tx-wf-keyed" }),
        );

        const txTaskKeyed = await rt.app.inTransaction(pg, (tx) =>
          tx.afterCommit.rerunKeyed(taskById, { key: Once.forever("nk-task-rerun-key"), reason: "tx-task-keyed" }),
        );

        await pg.query("COMMIT");

        assert.equal(txWf.kind, "COMMITTED", JSON.stringify(txWf));
        assert.equal(txTask.kind, "COMMITTED", JSON.stringify(txTask));
        assert.equal(txWfKeyed.kind, "COMMITTED", JSON.stringify(txWfKeyed));
        assert.equal(txTaskKeyed.kind, "COMMITTED", JSON.stringify(txTaskKeyed));
        assert.equal((txWf as unknown as { value: { kind: string } }).value.kind, "RERUN_ON_COMMIT");
        assert.equal((txTask as unknown as { value: { kind: string } }).value.kind, "RERUN_ON_COMMIT");
        assert.equal((txWfKeyed as unknown as { value: { kind: string } }).value.kind, "RERUN_HELD");
        assert.equal((txTaskKeyed as unknown as { value: { kind: string } }).value.kind, "RERUN_HELD");
      } finally {
        await pg.end();
        await rt.close();
      }
    });
  });
});
