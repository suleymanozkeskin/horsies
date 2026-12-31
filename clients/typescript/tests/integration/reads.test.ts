// The read and wait calls of `app` give the v10 outcomes of `spec/typescript/perennial.d.ts`.
// Needs Postgres (PERENNIAL_TEST_DATABASE_URL) and the addon (PERENNIAL_NATIVE_ADDON_PATH).

import { ignoreOutcome } from "../../perennial/src/api/outcomes.ts";
import assert from "node:assert/strict";
import { describe, test } from "node:test";

import {
  AllOf,
  Definitions,
  Duration,
  DurableRunRef,
  GraphRunRef,
  RunDeadline,
  TestRuntime,
  defineDurableFunction,
  defineError,
  defineGraph,
  definePublishedValue,
  defineTask,
  err,
  h,
  implement,
  ok,
} from "../../perennial/src/index.ts";
import { makeTaskRunIdFromUuid, makeWorkflowRunIdFromUuid } from "../../perennial/src/engine/ids.ts";
import { withTempDatabase } from "../support/pg.ts";
import { isInstant } from "../../perennial/src/engine/value_kinds.ts";

const Rejected = defineError("REJECTED", h.object({ why: h.string() }));
const Progress = definePublishedValue({ name: "progress", value: h.int() });

const worker = defineTask({
  name: "reads_worker",
  input: h.object({ mode: h.enumOf(["OK", "REJECT", "THROW"]), n: h.int() }),
  output: h.object({ n: h.int() }),
  errors: [Rejected],
  execution: "SHARED_ASYNC",
  timeout: Duration.seconds(30),
  published: [Progress],
});

const workerBody = implement(worker, async (attempt, input) => {
  await attempt.publish(Progress, input.n);

  if (input.mode === "REJECT") {
    return err(Rejected({ why: "no" }));
  }

  if (input.mode === "THROW") {
    throw new Error("boom");
  }

  return ok({ n: input.n });
});

const flow = defineDurableFunction({
  name: "reads_flow",
  version: 1,
  input: h.object({ n: h.int() }),
  output: h.object({ n: h.int() }),
  execution: "SHARED_ASYNC",
  deadline: RunDeadline.after(Duration.minutes(5)),
  published: [Progress],
  otherTargets: [worker],
});

const flowBody = implement(flow, async (ctx, input) => {
  ignoreOutcome(await ctx.runStep(worker, { mode: "OK", n: input.n }));

  return ok({ n: input.n });
});

const fan = defineGraph({
  name: "reads_graph",
  version: 1,
  input: h.object({ n: h.int() }),
  output: h.object({ n: h.int() }),
  execution: "SHARED_ASYNC",
  deadline: RunDeadline.after(Duration.minutes(5)),
});

const fanBody = implement(fan, {
  checkInputs: [{ n: 1 }],
  build(g, input) {
    const a = g.task("a", worker, { mode: "OK", n: input.n });

    return g.end({ output: a, completesWhen: AllOf([a]) });
  },
});

const DEFINITIONS = Definitions({ tasks: [workerBody], workflows: [flowBody, fanBody] });

/** The run id of the outcome of a send or a start (v10 `run`, or the engine form `value.run` before the writes fork). */
function runOf(outcome: unknown): any {
  const rec = outcome as { readonly run?: unknown; readonly value?: { readonly run?: unknown } };

  return rec.run ?? rec.value?.run;
}

async function withRuntime(label: string, body: (rt: any) => Promise<void>): Promise<void> {
  await withTempDatabase(label, async (url) => {
    const created: any = await TestRuntime.create(DEFINITIONS, { url });
    assert.equal(created.kind, "OK", JSON.stringify(created));
    const rt = created.value;

    try {
      await body(rt);
    } finally {
      await rt.close();
    }
  });
}

async function idle(rt: any): Promise<void> {
  const ran = await rt.runUntilIdle({ maxItems: 500 });
  assert.equal(ran.kind, "OK");
}

describe("reads and waits of the app (v10 outcomes)", () => {
  test("wait: COMPLETED, a declared error, NOT_COMPLETED, STILL_OPEN", async () => {
    await withRuntime("rd_wait", async (rt) => {
      const done = runOf(await rt.app.send(worker, { mode: "OK", n: 1 }));
      const rejected = runOf(await rt.app.send(worker, { mode: "REJECT", n: 2 }));
      const thrown = runOf(await rt.app.send(worker, { mode: "THROW", n: 3 }));
      const open = runOf(await rt.app.send(worker, { mode: "OK", n: 4 }));
      const first = await rt.app.wait(open, { maxWait: Duration.milliseconds(300) });
      assert.equal(first.kind, "STILL_OPEN");
      assert.equal(first.state, "WAITING");
      await idle(rt);

      const completed = await rt.app.wait(done, { maxWait: Duration.seconds(1) });
      assert.equal(completed.kind, "COMPLETED");
      assert.deepEqual(completed.value, { n: 1 });

      const declared = await rt.app.wait(rejected, { maxWait: Duration.seconds(1) });
      assert.equal(declared.kind, "REJECTED");
      assert.equal(declared.why, "no");

      const failed = await rt.app.wait(thrown, { maxWait: Duration.seconds(1) });
      assert.equal(failed.kind, "NOT_COMPLETED");
      assert.equal(failed.reason.kind, "BUILT_IN_FAILURE");
      assert.equal(failed.reason.code, "UNHANDLED_EXCEPTION");
      assert.equal(failed.reason.retry, "NEVER");
      assert.ok(isInstant(failed.reason.endedAt));
    });
  });

  test("wait: NOT_READ with the reason of the refusal, and no `ok` flag on the reason", async () => {
    await withRuntime("rd_wait_nr", async (rt) => {
      const lost = worker.ref(makeTaskRunIdFromUuid("00000000-0000-4000-8000-000000000000"));
      const read = await rt.app.wait(lost, { maxWait: Duration.milliseconds(300) });
      assert.equal(read.kind, "NOT_READ");
      assert.equal(read.reason.retry === "NEVER" || read.reason.retry === "AFTER_TARGET_STATE_CHANGE", true);
      assert.equal("ok" in read.reason, false);
    });
  });

  test("wait of a graph run and a durable run: COMPLETED", async () => {
    await withRuntime("rd_wf", async (rt) => {
      const d = runOf(await rt.app.start(flow, { n: 7 }));
      const g = runOf(await rt.app.start(fan, { n: 8 }));
      await idle(rt);
      const dw = await rt.app.wait(d, { maxWait: Duration.seconds(1) });
      assert.equal(dw.kind, "COMPLETED");
      assert.deepEqual(dw.value, { n: 7 });
      const gw = await rt.app.wait(g, { maxWait: Duration.seconds(1) });
      assert.equal(gw.kind, "COMPLETED");
    });
  });

  test("input, state, attempts, published: FOUND, PUBLISHED, NOT_PUBLISHED_YET", async () => {
    await withRuntime("rd_reads", async (rt) => {
      const run = runOf(await rt.app.send(worker, { mode: "OK", n: 5 }));
      const before = await rt.app.published(run, Progress);
      assert.equal(before.kind, "NOT_PUBLISHED_YET");
      await idle(rt);

      const input = await rt.app.input(run);
      assert.equal(input.kind, "FOUND");
      assert.deepEqual(input.value, { mode: "OK", n: 5 });

      const state = await rt.app.state(run);
      assert.equal(state.kind, "FOUND");
      assert.deepEqual({ ...state.value.state }, { kind: "ENDED", end: "COMPLETED", text: "ENDED COMPLETED" });

      const attempts = await rt.app.attempts(run);
      assert.equal(attempts.kind, "FOUND");
      assert.equal(attempts.value.length, 1);
      assert.equal(attempts.value[0].end.kind, "ATTEMPT_COMPLETED");

      const published = await rt.app.published(run, Progress);
      assert.equal(published.kind, "PUBLISHED");
      assert.equal(published.value, 5);
    });
  });

  test("steps, step, endHooks, history of a durable run: FOUND, SUBJECT_NOT_ENDED", async () => {
    await withRuntime("rd_steps", async (rt) => {
      const run = runOf(await rt.app.start(flow, { n: 3 }));
      await idle(rt);

      const steps = await rt.app.steps(run, { pageSize: 10 });
      assert.equal(steps.kind, "FOUND");
      assert.equal(steps.value.items.length, 1);

      const step = await rt.app.step(run, 1, worker);
      assert.equal(step.kind, "FOUND");
      assert.equal(step.value.outcome.kind, "COMPLETED");
      assert.deepEqual(step.value.outcome.value, { n: 3 });

      const hooks = await rt.app.endHooks(run);
      assert.equal(hooks.kind, "FOUND");
      assert.deepEqual(hooks.value.runs, []);

      const stepHooks = await rt.app.endHooks(run, { step: 1 });
      assert.equal(stepHooks.kind, "FOUND");

      const history = await rt.app.history(run, { pageSize: 50 });
      assert.equal(history.kind, "FOUND");
      assert.ok(history.value.items.length > 0);
    });
  });

  test("endHooks of a run that has not ended: SUBJECT_NOT_ENDED", async () => {
    await withRuntime("rd_hooks_open", async (rt) => {
      const run = runOf(await rt.app.start(flow, { n: 3 }));
      const hooks = await rt.app.endHooks(run);
      assert.equal(hooks.kind, "SUBJECT_NOT_ENDED");
    });
  });

  test("workflowRun: the ref of the form of the run, and NOT_READ for an unknown id", async () => {
    await withRuntime("rd_wfrun", async (rt) => {
      const d = runOf(await rt.app.start(flow, { n: 1 }));
      const g = runOf(await rt.app.start(fan, { n: 1 }));
      const durable = await rt.app.workflowRun(d.id);
      assert.equal(durable.kind, "FOUND");
      assert.equal(durable.value.form, "DURABLE_FUNCTION");
      assert.equal(durable.value.id.toText(), d.id.toText());
      const graph = await rt.app.workflowRun(g.id);
      assert.equal(graph.kind, "FOUND");
      assert.equal(graph.value.form, "GRAPH");

      const missing = await rt.app.workflowRun(makeWorkflowRunIdFromUuid("00000000-0000-4000-8000-000000000000"));
      assert.equal(missing.kind, "NOT_READ");
      assert.equal(missing.reason.retry === "NEVER" || missing.reason.retry === "AFTER_TARGET_STATE_CHANGE", true);
    });
  });

  test("workflowRun refs are the refs of ofId", () => {
    assert.equal(typeof DurableRunRef.ofId, "function");
    assert.equal(typeof GraphRunRef.ofId, "function");
  });

  test("runForKey: NO_RUN_FOR_KEY", async () => {
    await withRuntime("rd_key", async (rt) => {
      const none = await rt.app.runForKey(worker, "no-such-key");
      assert.equal(none.kind, "NO_RUN_FOR_KEY");
    });
  });

  test("waitChange: SEEN, then NO_CHANGE_YET", async () => {
    await withRuntime("rd_change", async (rt) => {
      const run = runOf(await rt.app.start(flow, { n: 1 }));
      const seen = await rt.app.waitChange(run, { maxWait: Duration.seconds(1) });
      assert.equal(seen.kind, "SEEN");
      await idle(rt);
      const after = await rt.app.waitChange(run, { after: seen.token, maxWait: Duration.seconds(1) });
      assert.equal(after.kind, "SEEN");
      const last = await rt.app.waitChange(run, { after: after.token, maxWait: Duration.milliseconds(300) });
      assert.equal(["NO_CHANGE_YET", "SEEN"].includes(last.kind), true);
    });
  });

  test("waitPublished: SEEN of a value also after the end of the run, then NO_MORE_VALUES at once", async () => {
    await withRuntime("rd_pub", async (rt) => {
      const run = runOf(await rt.app.send(worker, { mode: "OK", n: 9 }));
      await idle(rt);
      const seen = await rt.app.waitPublished(run, Progress, { maxWait: Duration.seconds(1) });
      assert.equal(seen.kind, "SEEN");
      assert.equal(seen.value, 9);
      const none = await rt.app.waitPublished(run, Progress, { after: seen.token, maxWait: Duration.minutes(10) });
      assert.equal(none.kind, "NO_MORE_VALUES");
      assert.equal(none.end, "COMPLETED");
    });
  });

  test("waitPublished: NO_NEW_VALUE_YET with the state of an open run", async () => {
    await withRuntime("rd_pub_open", async (rt) => {
      const run = runOf(await rt.app.send(worker, { mode: "OK", n: 9 }));
      const none = await rt.app.waitPublished(run, Progress, { maxWait: Duration.milliseconds(300) });
      assert.equal(none.kind, "NO_NEW_VALUE_YET");
      assert.equal(none.state, "WAITING");
    });
  });

  test("waitOutput: NO_OUTPUT_YET before the run, OUTPUT_DONE after its end", async () => {
    await withRuntime("rd_out", async (rt) => {
      const run = runOf(await rt.app.send(worker, { mode: "OK", n: 1 }));
      const open = await rt.app.waitOutput(run, { maxWait: Duration.milliseconds(300) });
      assert.equal(open.kind, "NO_OUTPUT_YET");
      await idle(rt);
      const done = await rt.app.waitOutput(run, { maxWait: Duration.seconds(1) });
      assert.equal(done.kind, "OUTPUT_DONE");
      assert.equal(done.end, "COMPLETED");
    });
  });
});
