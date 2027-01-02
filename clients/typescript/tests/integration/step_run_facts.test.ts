// The run of a step read: an open step answers one of three run cases, an ended step one of two.
// Needs Postgres (PERENNIAL_TEST_DATABASE_URL) and the addon (PERENNIAL_NATIVE_ADDON_PATH).

import assert from "node:assert/strict";
import { describe, test } from "node:test";

import {
  AllOf,
  FirstAttempt,
  Definitions,
  Duration,
  Instant,
  Queue,
  Retention,
  Retry,
  RunDeadline,
  RunFilter,
  RunLimit,
  TestRuntime,
  defineDurableFunction,
  defineGraph,
  defineTask,
  h,
  ignore,
  implement,
  ok,
} from "perennial-engine";
import type { StepFacts, StepKind } from "perennial-engine";

import { assertDone, assertKind, assertOk, stateCodeText } from "../support/outcomes.ts";
import { withTempDatabase } from "../support/pg.ts";

const WORK_QUEUE = Queue("sr_work", { priority: 50 });
const WF_QUEUE = Queue("sr_wf", { priority: 20 });

const doubleTask = defineTask({
  name: "sr_double",
  input: h.object({ n: h.int() }),
  output: h.object({ n: h.int() }),
  execution: "SHARED_ASYNC",
  cancelGrace: Duration.seconds(5),
  queue: WORK_QUEUE,
  timeout: Duration.seconds(30),
  retry: Retry.none(),
  retention: Retention.days(7),
});

const doubleBody = implement(doubleTask, async (_attempt, input) => ok({ n: input.n * 2 }));

const slowChild = defineDurableFunction({
  name: "sr_child",
  version: 1,
  input: h.object({ n: h.int() }),
  output: h.object({ n: h.int() }),
  execution: "SHARED_ASYNC",
  queue: WF_QUEUE,
  deadline: RunDeadline.after(Duration.hours(1)),
  retention: Retention.days(7),
});

const slowChildBody = implement(slowChild, async (ctx, input) => {
  await ctx.sleep(Duration.minutes(30));

  return ok({ n: input.n });
});

const parentFlow = defineDurableFunction({
  name: "sr_parent",
  version: 1,
  input: h.object({ mode: h.enumOf(["SLEEP_THEN_TASK", "RUN_CHILD", "CANCEL_CHILD"]) }),
  output: h.object({ n: h.int() }),
  execution: "SHARED_ASYNC",
  queue: WF_QUEUE,
  deadline: RunDeadline.after(Duration.hours(1)),
  retention: Retention.days(7),
  otherTargets: [doubleTask, slowChild],
});

const parentBody = implement(parentFlow, async (ctx, input) => {
  switch (input.mode) {
    case "SLEEP_THEN_TASK": {
      await ctx.sleep(Duration.minutes(5));
      const done = await ctx.runStep(doubleTask, { n: 4 });

      return ok({ n: done.kind === "COMPLETED" ? done.value.n : -1 });
    }

    case "RUN_CHILD": {
      const done = await ctx.runChild(slowChild, { n: 1 });

      return ok({ n: done.kind === "COMPLETED" ? done.value.n : -1 });
    }

    case "CANCEL_CHILD":
      await ctx.startChild(slowChild, { n: 2 }, { whenParentEnds: "CANCEL" });

      return ok({ n: 0 });
  }
});

const stepGraph = defineGraph({
  name: "sr_graph",
  version: 1,
  input: h.object({ n: h.int() }),
  output: h.object({ n: h.int() }),
  execution: "SHARED_ASYNC",
  queue: WF_QUEUE,
  deadline: RunDeadline.after(Duration.hours(1)),
  retention: Retention.days(7),
});

const stepGraphBody = implement(stepGraph, {
  checkInputs: [{ n: 1 }],
  build(g, input) {
    const first = g.task("first", doubleTask, { n: input.n });
    const second = g.task("second", doubleTask, { n: input.n }, { waitsFor: AllOf([first]) });

    return g.end({ output: second, completesWhen: AllOf([second]) });
  },
});

const TASK_CAP = RunLimit("sr_cap_task", { initialMaxOpen: 1, whenFull: "REFUSE" });
const CHILD_CAP = RunLimit("sr_cap_child", { initialMaxOpen: 1, whenFull: "REFUSE" });

const limitedTask = defineTask({
  name: "sr_limited",
  input: h.object({ n: h.int() }),
  output: h.object({ n: h.int() }),
  execution: "SHARED_ASYNC",
  cancelGrace: Duration.seconds(5),
  queue: WORK_QUEUE,
  timeout: Duration.seconds(30),
  retry: Retry.none(),
  retention: Retention.days(7),
  runLimit: TASK_CAP,
});

const limitedTaskBody = implement(limitedTask, async (_attempt, input) => ok({ n: input.n }));

const limitedChild = defineGraph({
  name: "sr_limited_child",
  version: 1,
  input: h.object({ n: h.int() }),
  output: h.object({ n: h.int() }),
  execution: "SHARED_ASYNC",
  queue: WF_QUEUE,
  deadline: RunDeadline.after(Duration.hours(1)),
  retention: Retention.days(7),
  runLimit: CHILD_CAP,
});

const limitedChildBody = implement(limitedChild, {
  checkInputs: [{ n: 1 }],
  build(g, input) {
    const nap = g.sleep("nap", Duration.minutes(30));
    const work = g.task("work", doubleTask, { n: input.n }, { waitsFor: AllOf([nap]) });

    return g.end({ output: work, completesWhen: AllOf([work]) });
  },
});

const refusedParent = defineDurableFunction({
  name: "sr_refused_parent",
  version: 1,
  input: h.object({ mode: h.enumOf(["TASK", "CHILD", "CHILD_NO_WAIT", "CHILD_WAIT", "CHILD_STOP"]) }),
  output: h.object({ n: h.int() }),
  execution: "SHARED_ASYNC",
  queue: WF_QUEUE,
  deadline: RunDeadline.after(Duration.hours(1)),
  retention: Retention.days(7),
  otherTargets: [limitedTask, limitedChild],
});

const refusedParentBody = implement(refusedParent, async (ctx, input) => {
  switch (input.mode) {
    case "TASK":
      ignore(await ctx.runStep(limitedTask, { n: 1 }));
      break;
    case "CHILD":
      ignore(await ctx.runChild(limitedChild, { n: 1 }));
      break;
    case "CHILD_NO_WAIT":
      await ctx.startChild(limitedChild, { n: 1 }, { whenParentEnds: "CANCEL" });
      break;
    case "CHILD_WAIT": {
      const child = await ctx.startChild(limitedChild, { n: 1 }, { whenParentEnds: "CANCEL" });

      const [refused] = await ctx.waitAll([child]);

      ignore(refused);
      break;
    }

    case "CHILD_STOP": {
      const child = await ctx.startChild(limitedChild, { n: 1 }, { whenParentEnds: "CANCEL" });

      await ctx.stopSteps([child]);
      break;
    }
  }

  return ok({ n: 0 });
});

const lateGraph = defineGraph({
  name: "sr_late_graph",
  version: 1,
  input: h.object({ lateAt: h.instant() }),
  output: h.object({ n: h.int() }),
  execution: "SHARED_ASYNC",
  queue: WF_QUEUE,
  deadline: RunDeadline.after(Duration.hours(1)),
  retention: Retention.days(7),
});

const lateGraphBody = implement(lateGraph, {
  checkInputs: [{ lateAt: Instant.fromDate(new Date("2100-01-01T00:00:00Z")) }],
  build(g, input) {
    const nap = g.sleep("nap", Duration.minutes(1));

    const late = g.task(
      "late",
      doubleTask,
      { n: 1 },
      { waitsFor: AllOf([nap]), startBy: FirstAttempt(input.lateAt.toDate()) },
    );

    return g.end({ output: late, completesWhen: AllOf([late]) });
  },
});

const REFUSAL_DEFINITIONS = Definitions({
  tasks: [doubleBody, limitedTaskBody],
  workflows: [refusedParentBody, limitedChildBody, lateGraphBody],
});

/** `end`: FAILED for a step that a run limit refused; DEADLINE_PASSED for a node whose start-by deadline passed before
 * its dispatch (the core reads that end since `4ed81afea`; the Python GRF-02 `BUG_NODE_DEADLINE` expects it). */
function assertEndedWithoutRun(step: StepFacts | undefined, kind: StepKind, end: "FAILED" | "DEADLINE_PASSED"): void {
  assert.ok(step !== undefined);
  assert.equal(step.kind, kind);
  assert.ok(step.state === "ENDED");
  assert.deepEqual(step.run, { kind: "NO_RUN" });
  assert.equal(step.end, end);
  // The state word of both ends is FAILED (`stateWordOfEnd`).
  assert.equal(step.text, `ENDED FAILED ${end}`);
}

function stepOfKind(steps: readonly StepFacts[], kind: StepKind): StepFacts {
  const found = steps.filter((step) => step.kind === kind);

  assert.equal(found.length, 1, `one step of kind ${kind}`);

  return found[0] as StepFacts;
}

describe("the run of a step read, on real runs", () => {
  test("an open sleep step, an ended sleep step and an ended task step", async () => {
    await withTempDatabase("step_run_sleep_task", async (dbUrl) => {
      const defs = Definitions({ tasks: [doubleBody], workflows: [parentBody, slowChildBody, stepGraphBody] });
      const rt = assertOk(await TestRuntime.create(defs, { url: dbUrl }));

      try {
        const started = assertOk(await rt.app.start(parentFlow, { mode: "SLEEP_THEN_TASK" }));

        assertOk(await rt.runUntilIdle({ maxItems: 500 }));
        const open = stepOfKind(assertOk(await rt.app.steps(started.run, { pageSize: 50 })).items, "SLEEP");

        assert.equal(open.state, "STARTED");
        assert.ok(open.state === "STARTED");
        assert.deepEqual(open.run, { kind: "NO_RUN" });

        assertOk(await rt.clock.advance(Duration.minutes(6)));
        assertOk(await rt.runUntilIdle({ maxItems: 500 }));
        const steps = assertOk(await rt.app.steps(started.run, { pageSize: 50 })).items;
        const endedSleep = stepOfKind(steps, "SLEEP");
        const endedTask = stepOfKind(steps, "TASK");

        assert.ok(endedSleep.state === "ENDED");
        assert.deepEqual(endedSleep.run, { kind: "NO_RUN" });
        assert.equal(endedSleep.text, "ENDED SUCCEEDED COMPLETED");
        assert.ok(endedTask.state === "ENDED");
        assert.equal(endedTask.run.kind, "RUN");
        assert.equal(endedTask.run.kind === "RUN" ? endedTask.run.runId.kind : undefined, "TASK_RUN_ID");
        assert.equal(endedTask.text, "ENDED SUCCEEDED COMPLETED");
      } finally {
        await rt.close();
      }
    });
  });

  test("a paused run starts no new task step after its sleep and resumes at that call", async () => {
    await withTempDatabase("step_paused_call", async (dbUrl) => {
      const defs = Definitions({ tasks: [doubleBody], workflows: [parentBody, slowChildBody] });
      const rt = assertOk(await TestRuntime.create(defs, { url: dbUrl }));

      try {
        const started = assertOk(await rt.app.start(parentFlow, { mode: "SLEEP_THEN_TASK" }));

        assertDone(await rt.runUntilIdle({ maxItems: 500 }));
        const before = assertOk(await rt.app.steps(started.run, { pageSize: 50 })).items;
        assert.deepEqual(before.map((step) => step.kind), ["SLEEP"]);
        assert.equal((await rt.app.pause(started.run, { reason: "hold the task step" })).kind, "APPLIED");
        assertOk(await rt.clock.advance(Duration.minutes(6)));
        assertDone(await rt.runUntilIdle({ maxItems: 500 }));
        const whilePaused = assertOk(await rt.app.steps(started.run, { pageSize: 50 })).items;
        assert.deepEqual(whilePaused.map((step) => step.kind), ["SLEEP"]);
        assert.equal(stateCodeText(assertOk(await rt.app.state(started.run)).state), "PAUSED");
        const listed = assertOk(await rt.app.ops.listRuns(RunFilter.openWorkflowRuns({ workflow: parentFlow }), { pageSize: 20 }));
        const pausedSummary = listed.items.find((item) => item.kind === "WORKFLOW" && item.name === "sr_parent");
        assert.ok(pausedSummary !== undefined && pausedSummary.kind === "WORKFLOW");
        assert.equal(pausedSummary.runId.toText(), started.run.id.toText());
        assert.equal(pausedSummary.state.kind, "PAUSED");
        assert.ok(pausedSummary.state.kind === "PAUSED");
        assert.equal(pausedSummary.state.pauseReason, "OPERATOR");
        assert.equal((await rt.app.resume(started.run, { reason: "go on" })).kind, "APPLIED");
        assertDone(await rt.runUntilIdle({ maxItems: 500 }));
        const afterResume = assertOk(await rt.app.steps(started.run, { pageSize: 50 })).items;
        assert.equal(afterResume.length, 2);
        const taskStep = stepOfKind(afterResume, "TASK");
        assert.equal(taskStep.state, "ENDED");
        const output = assertKind(await rt.app.wait(started.run, { maxWait: Duration.seconds(5) }), "COMPLETED").value;
        assert.deepEqual(output, { n: 8 });
      } finally {
        await rt.close();
      }
    });
  });

  test("an open child step has its run, and a child step that its parent cancelled reads CANCELLED", async () => {
    await withTempDatabase("step_run_child", async (dbUrl) => {
      const defs = Definitions({ tasks: [doubleBody], workflows: [parentBody, slowChildBody, stepGraphBody] });
      const rt = assertOk(await TestRuntime.create(defs, { url: dbUrl }));

      try {
        const waiting = assertOk(await rt.app.start(parentFlow, { mode: "RUN_CHILD" }));

        assertOk(await rt.runUntilIdle({ maxItems: 500 }));
        const open = stepOfKind(assertOk(await rt.app.steps(waiting.run, { pageSize: 50 })).items, "CHILD");

        assert.ok(open.state !== "ENDED" && open.state !== "SKIPPED" && open.state !== "KEPT_RUNNING");
        assert.equal(open.run.kind, "RUN");
        assert.equal(open.run.kind === "RUN" ? open.run.runId.kind : undefined, "WORKFLOW_RUN_ID");

        const cancelling = assertOk(await rt.app.start(parentFlow, { mode: "CANCEL_CHILD" }));

        assertOk(await rt.runUntilIdle({ maxItems: 500 }));
        const cancelled = stepOfKind(assertOk(await rt.app.steps(cancelling.run, { pageSize: 50 })).items, "CHILD");

        assert.ok(cancelled.state === "ENDED");
        assert.equal(cancelled.end, "CANCELLED");
        assert.equal(cancelled.text, "ENDED CANCELLED CANCELLED");
        assert.equal(cancelled.run.kind, "RUN");
      } finally {
        await rt.close();
      }
    });
  });

  test("a graph task node is open with no run before its run exists, then ended with its run", async () => {
    await withTempDatabase("step_run_graph", async (dbUrl) => {
      const defs = Definitions({ tasks: [doubleBody], workflows: [parentBody, slowChildBody, stepGraphBody] });
      const rt = assertOk(await TestRuntime.create(defs, { url: dbUrl }));

      try {
        const started = assertOk(await rt.app.start(stepGraph, { n: 1 }));
        let before: readonly StepFacts[] | undefined;

        for (let attempt = 0; attempt < 20 && before === undefined; attempt += 1) {
          const read = await rt.app.steps(started.run, { pageSize: 50 });

          if (read.kind === "FOUND") {
            before = read.value.items;
          } else {
            assertOk(await rt.runNext());
          }
        }

        assert.ok(before !== undefined, "the graph run never built its shape");
        const second = before.find((step) => step.node === "second");

        assert.ok(second !== undefined && second.state !== "ENDED" && second.state !== "SKIPPED" && second.state !== "KEPT_RUNNING");
        assert.deepEqual(second.run, { kind: "NOT_MADE_YET" });

        assertOk(await rt.runUntilIdle({ maxItems: 500 }));

        for (const step of assertOk(await rt.app.steps(started.run, { pageSize: 50 })).items) {
          assert.ok(step.state === "ENDED");
          assert.equal(step.run.kind, "RUN");
        }
      } finally {
        await rt.close();
      }
    });
  });

  test("a task step that a full run limit refused is ended without a run", async () => {
    await withTempDatabase("step_run_task_refused", async (dbUrl) => {
      const rt = assertOk(await TestRuntime.create(REFUSAL_DEFINITIONS, { url: dbUrl }));

      try {
        assertDone(await rt.app.queues.pause("sr_work", { reason: "keep the limit full" }));
        assertDone(await rt.app.send(limitedTask, { n: 0 }));
        const started = assertOk(await rt.app.start(refusedParent, { mode: "TASK" }));

        assertOk(await rt.runUntilIdle({ maxItems: 500 }));
        const refused = stepOfKind(assertOk(await rt.app.steps(started.run, { pageSize: 50 })).items, "TASK");

        assertEndedWithoutRun(refused, "TASK", "FAILED");
        const one = assertOk(await rt.app.step(started.run, refused.number, limitedTask));

        assertEndedWithoutRun(one.facts, "TASK", "FAILED");
      } finally {
        await rt.close();
      }
    });
  });

  for (const mode of ["CHILD_NO_WAIT", "CHILD_WAIT", "CHILD_STOP"] as const) {
    test(`${mode}: a refused child that the parent never waits for is a failed outcome that nobody looked at`, async () => {
      await withTempDatabase("step_run_child_no_wait", async (dbUrl) => {
        const rt = assertOk(await TestRuntime.create(REFUSAL_DEFINITIONS, { url: dbUrl }));

        try {
          assertDone(await rt.app.start(limitedChild, { n: 0 }));
          const started = assertOk(await rt.app.start(refusedParent, { mode }));

          assertOk(await rt.runUntilIdle({ maxItems: 500 }));
          const end = await rt.app.wait(started.run, { maxWait: Duration.seconds(5) });

          if (mode === "CHILD_NO_WAIT") {
            assert.ok(end.kind === "NOT_COMPLETED" && end.reason.kind === "BUILT_IN_FAILURE");
            assert.equal(end.reason.code, "UNHANDLED_FAILED_OUTCOME");
          } else {
            assert.equal(end.kind, "COMPLETED");
          }
        } finally {
          await rt.close();
        }
      });
    });
  }

  test("a child step that a full run limit refused (the child is a graph) is ended without a run", async () => {
    await withTempDatabase("step_run_child_refused", async (dbUrl) => {
      const rt = assertOk(await TestRuntime.create(REFUSAL_DEFINITIONS, { url: dbUrl }));

      try {
        assertDone(await rt.app.start(limitedChild, { n: 0 }));
        const started = assertOk(await rt.app.start(refusedParent, { mode: "CHILD" }));

        assertOk(await rt.runUntilIdle({ maxItems: 500 }));
        const refused = stepOfKind(assertOk(await rt.app.steps(started.run, { pageSize: 50 })).items, "CHILD");

        assertEndedWithoutRun(refused, "CHILD", "FAILED");
        const one = assertOk(await rt.app.step(started.run, refused.number, limitedChild));

        assertEndedWithoutRun(one.facts, "CHILD", "FAILED");
      } finally {
        await rt.close();
      }
    });
  });

  test("a graph node whose deadline passed before its dispatch is ended without a run", async () => {
    await withTempDatabase("step_run_late_node", async (dbUrl) => {
      const rt = assertOk(await TestRuntime.create(REFUSAL_DEFINITIONS, { url: dbUrl }));

      try {
        const now = assertOk(await rt.clock.now());
        const started = assertOk(await rt.app.start(lateGraph, { lateAt: Instant.fromDate(new Date(now.toDate().getTime() + 30_000)) }));

        assertOk(await rt.runUntilIdle({ maxItems: 500 }));
        assertOk(await rt.clock.advance(Duration.minutes(2)));
        assertOk(await rt.runUntilIdle({ maxItems: 500 }));
        const steps = assertOk(await rt.app.steps(started.run, { pageSize: 50 })).items;

        assertEndedWithoutRun(steps.find((step) => step.node === "late"), "TASK", "DEADLINE_PASSED");
        const one = assertOk(await rt.app.step(started.run, "late", doubleTask));

        assertEndedWithoutRun(one.facts, "TASK", "DEADLINE_PASSED");
      } finally {
        await rt.close();
      }
    });
  });
});
