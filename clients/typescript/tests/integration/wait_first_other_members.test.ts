// What `ctx.waitFirst` does with the members that did not come first: they go on, or they are stopped before the answer.

import assert from "node:assert/strict";
import { describe, test } from "node:test";

import { defineDurableFunction, defineTask, Definitions, Duration, h, implement, ok, TestRuntime, WorkflowRunId } from "horsies";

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

const sleeper = defineDurableFunction({
  name: "others_sleeper",
  version: 1,
  input: h.int(),
  output: h.int(),
  execution: "SHARED_ASYNC",
  deadline: Duration.days(2),
});

const RACE_INPUT = h.object({ childOnly: h.bool(), others: h.enumOf(["LET_RUN", "STOP"]) });

const race = defineDurableFunction({
  name: "others_race",
  version: 1,
  input: RACE_INPUT,
  output: h.object({ answer: h.string(), child: h.string(), childEnd: h.string() }),
  execution: "SHARED_ASYNC",
  deadline: Duration.days(2),
});

const DEFINITIONS = Definitions({
  tasks: [implement(quick, async (_attempt, value) => ok(value))],
  workflows: [
    implement(sleeper, async (ctx, value) => {
      await ctx.sleep(Duration.days(1));

      return ok(value);
    }),
    // A child that sleeps for a day loses against a step, or against the time bound.
    implement(race, async (ctx, { childOnly, others }) => {
      const child = await ctx.startChild(sleeper, 1, { whenParentEnds: "CANCEL" });

      const answer = childOnly
        ? await ctx.waitFirst([child], { until: BOUND, others })
        : await ctx.waitFirst([child, await ctx.startStep(quick, 7)], { until: BOUND, others });

      const after = await ctx.waitFirst([child], { until: Duration.seconds(1) });

      const childEnd = after.kind === "TIME_REACHED"
        ? "open"
        : after.value.kind === "NOT_COMPLETED" ? after.value.reason.code : after.value.kind;

      return ok({ answer: answer.kind, child: child.run.id.toText(), childEnd });
    }),
  ],
});

describe("the members of waitFirst that did not come first", () => {
  for (const [childOnly, others, answer, childEnd] of [
    [false, "STOP", "SECOND", "CANCELLED_BY_PARENT"],
    [true, "STOP", "TIME_REACHED", "CANCELLED_BY_PARENT"],
    [false, "LET_RUN", "SECOND", "open"],
    [true, "LET_RUN", "TIME_REACHED", "open"],
  ] as const) {
    test(`${childOnly ? "the time" : "a step"} comes first, ${others}`, async () => {
      await withTempDatabase("others", async (dbUrl) => {
        const rt = assertOk(await TestRuntime.create(DEFINITIONS, { url: dbUrl }));

        try {
          const { run } = assertOk(await rt.app.start(race, { childOnly, others }));

          assertOk(await rt.runUntilIdle({ maxSteps: 500 }));

          // The time bound of the wait, and the one second after it.
          for (let step = 0; step < 2; step += 1) {
            assertOk(await rt.clock.advance(Duration.seconds(601)));
            assertOk(await rt.runUntilIdle({ maxSteps: 500 }));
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
});
