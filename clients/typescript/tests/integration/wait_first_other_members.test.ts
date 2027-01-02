// What a first wait does with the members that have not finished: they go on, or they are stopped before the answer
// (`ctx.wait`, `ctx.waitFirst`). And the answer of `ctx.waitFirstList`: the index of the member and its answer.

import assert from "node:assert/strict";
import { describe, test } from "node:test";

import { defineDurableFunction, defineTask, Definitions, Duration, h, implement, ok, Retry, RunDeadline, TestRuntime, WorkflowRunId } from "perennial-engine";

import { assertOk } from "../support/outcomes.ts";
import { withTempDatabase } from "../support/pg.ts";

const BOUND = Duration.minutes(10);

const quick = defineTask({
  name: "others_quick",
  input: h.int(),
  output: h.int(),
  execution: "SHARED_ASYNC",
  timeout: Duration.seconds(30),
});

/** Its first attempt throws and its second is a day away, so its step stays open beside a wait. */
const retrying = defineTask({
  name: "others_retrying",
  input: h.int(),
  output: h.int(),
  execution: "SHARED_ASYNC",
  timeout: Duration.seconds(30),
  retry: Retry.fixed({ maxAttempts: 2, delay: Duration.days(1), on: ["UNHANDLED_EXCEPTION"] }),
});

const sleeper = defineDurableFunction({
  name: "others_sleeper",
  version: 1,
  input: h.int(),
  output: h.int(),
  execution: "SHARED_ASYNC",
  deadline: RunDeadline.after(Duration.days(2)),
});

const RACE_INPUT = h.object({ childOnly: h.bool(), unfinished: h.enumOf(["LET_RUN", "STOP"]) });

const race = defineDurableFunction({
  name: "others_race",
  version: 1,
  input: RACE_INPUT,
  output: h.object({ answer: h.string(), child: h.string(), childEnd: h.string() }),
  execution: "SHARED_ASYNC",
  deadline: RunDeadline.after(Duration.days(2)),
});

const stepAtTime = defineDurableFunction({
  name: "others_step_at_time",
  version: 1,
  input: h.none(),
  output: h.object({ answer: h.string(), stepEnd: h.string() }),
  execution: "SHARED_ASYNC",
  deadline: RunDeadline.after(Duration.days(3)),
});

const listRace = defineDurableFunction({
  name: "others_list_race",
  version: 1,
  input: h.none(),
  output: h.object({ index: h.int(), answer: h.string() }),
  execution: "SHARED_ASYNC",
  deadline: RunDeadline.after(Duration.days(3)),
});

const DEFINITIONS = Definitions({
  tasks: [
    implement(quick, async (_attempt, value) => ok(value)),
    implement(retrying, async () => {
      throw new Error("others_retrying: the attempt fails on purpose");
    }),
  ],
  workflows: [
    implement(sleeper, async (ctx, value) => {
      await ctx.sleep(Duration.days(1));

      return ok(value);
    }),
    // A child that sleeps for a day loses against a step, or against the time bound.
    implement(race, async (ctx, { childOnly, unfinished }) => {
      const child = await ctx.startChild(sleeper, 1, { whenParentEnds: "CANCEL" });
      let answer: string;

      if (childOnly) {
        answer = (await ctx.wait(child, { until: BOUND, unfinished })).kind;
      } else {
        const step = await ctx.startStep(quick, 7);
        const first = await ctx.waitFirst({ child, step }, { until: BOUND, unfinished });

        answer = first.kind === "TIME_REACHED" ? first.kind : first.member;
      }

      const after = await ctx.wait(child, { until: Duration.seconds(1) });

      const childEnd = after.kind === "TIME_REACHED"
        ? "open"
        : after.kind === "NOT_COMPLETED" ? after.reason.code : after.kind;

      return ok({ answer, child: child.run.id.toText(), childEnd });
    }),
    implement(stepAtTime, async (ctx) => {
      const step = await ctx.startStep(retrying, 1);
      const answer = await ctx.wait(step, { until: BOUND, unfinished: "STOP" });
      const [end] = await ctx.waitAll([step]);

      return ok({ answer: answer.kind, stepEnd: end.kind === "NOT_COMPLETED" ? end.reason.code : end.kind });
    }),
    implement(listRace, async (ctx) => {
      const members = [await ctx.startStep(retrying, 1), await ctx.startStep(quick, 7)];
      const first = await ctx.waitFirstList(members, { until: BOUND, unfinished: "STOP" });

      if (first.kind === "TIME_REACHED") {
        return ok({ index: -1, answer: first.kind });
      }

      const { answer } = first;
      const text = answer.kind === "COMPLETED" ? `${answer.kind} ${String(answer.value)}` : answer.kind;

      return ok({ index: first.index, answer: text });
    }),
  ],
});

describe("the members of a first wait that have not finished", () => {
  for (const [childOnly, unfinished, answer, childEnd] of [
    [false, "STOP", "step", "CANCELLED_BY_PARENT"],
    [true, "STOP", "TIME_REACHED", "CANCELLED_BY_PARENT"],
    [false, "LET_RUN", "step", "open"],
    [true, "LET_RUN", "TIME_REACHED", "open"],
  ] as const) {
    test(`${childOnly ? "the time" : "a step"} comes first, ${unfinished}`, async () => {
      await withTempDatabase("others", async (dbUrl) => {
        const rt = assertOk(await TestRuntime.create(DEFINITIONS, { url: dbUrl }));

        try {
          const { run } = assertOk(await rt.app.start(race, { childOnly, unfinished }));

          assertOk(await rt.runUntilIdle({ maxItems: 500 }));

          // The time bound of the wait, and the one second after it.
          for (let step = 0; step < 2; step += 1) {
            assertOk(await rt.clock.advance(Duration.seconds(601)));
            assertOk(await rt.runUntilIdle({ maxItems: 500 }));
          }

          const ended = assertOk(await rt.app.wait(run, { maxWait: Duration.seconds(5) }));

          assert.deepEqual({ answer: ended.answer, childEnd: ended.childEnd }, { answer, childEnd });
          const child = assertOk(WorkflowRunId.parse(ended.child));
          const { state } = assertOk(await rt.app.state(sleeper.ref(child)));

          assert.equal(state.kind, "ENDED", JSON.stringify(state));
        } finally {
          await rt.close();
        }
      });
    });
  }

  test("ctx.wait with STOP stops its open step when the time is reached", async () => {
    await withTempDatabase("others_step", async (dbUrl) => {
      const rt = assertOk(await TestRuntime.create(DEFINITIONS, { url: dbUrl }));

      try {
        const { run } = assertOk(await rt.app.start(stepAtTime, null));

        assertOk(await rt.runUntilIdle({ maxItems: 500 }));
        assertOk(await rt.clock.advance(Duration.seconds(601)));
        assertOk(await rt.runUntilIdle({ maxItems: 500 }));

        const ended = assertOk(await rt.app.wait(run, { maxWait: Duration.seconds(5) }));

        assert.deepEqual(ended, { answer: "TIME_REACHED", stepEnd: "STOPPED_BY_WORKFLOW_CODE" });
      } finally {
        await rt.close();
      }
    });
  });
});

describe("the answer of waitFirstList", () => {
  test("carries the index of the member that came first and its answer", async () => {
    await withTempDatabase("others_list", async (dbUrl) => {
      const rt = assertOk(await TestRuntime.create(DEFINITIONS, { url: dbUrl }));

      try {
        const { run } = assertOk(await rt.app.start(listRace, null));

        assertOk(await rt.runUntilIdle({ maxItems: 500 }));

        const ended = assertOk(await rt.app.wait(run, { maxWait: Duration.seconds(5) }));

        assert.deepEqual(ended, { index: 1, answer: "COMPLETED 7" });
      } finally {
        await rt.close();
      }
    });
  });
});
