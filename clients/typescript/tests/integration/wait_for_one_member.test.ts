// `ctx.wait`: a durable body waits for one member and gets the answer of the member itself, or the time bound.

import assert from "node:assert/strict";
import { describe, test } from "bun:test";

import {
  ChangeOf,
  Definitions,
  Duration,
  Retention,
  RunDeadline,
  TestRuntime,
  defineDurableFunction,
  defineSignal,
  defineTask,
  h,
  implement,
  ok,
} from "../../perennial/src/index.ts";
import { assertDone, assertKind, assertOk } from "../support/outcomes.ts";
import { withTempDatabase } from "../support/pg.ts";

/** The bound of a test that creates a test runtime on a fresh database (the default of bun is 5 s). */
const TEST_TIMEOUT_MS = 180_000;

const HOUR = { until: Duration.hours(1) } as const;
const GO = defineSignal({ name: "wait_one_go", payload: h.object({ n: h.int() }), bufferLimit: 4 });

const same = defineTask({
  name: "wait_one_same",
  input: h.int(),
  output: h.int(),
  execution: "SHARED_ASYNC",
  timeout: Duration.seconds(30),
  retention: Retention.days(1),
});

const oneOfEach = defineDurableFunction({
  name: "wait_one",
  version: 1,
  execution: "SHARED_ASYNC",
  deadline: RunDeadline.NO_DEADLINE,
  retention: Retention.days(1),
  input: h.int(),
  output: h.array(h.string()),
  signals: [GO],
  otherTargets: [same],
});

/** The kind of an answer, with its value when it has one. */
function textOf(answer: { readonly kind: string; readonly value?: number }): string {
  return answer.value === undefined ? answer.kind : `${answer.kind}:${answer.value}`;
}

const DEFINITIONS = Definitions({
  tasks: [implement(same, async (_attempt, n) => ok(n))],
  workflows: [
    // Waits for a step, for the end of another run, for a signal, and for a signal that does not come.
    implement(oneOfEach, async (ctx, n) => {
      const answers = [textOf(await ctx.wait(await ctx.startStep(same, n), HOUR))];
      const sent = await ctx.send(same, n + 1);

      answers.push(sent.kind === "SENT" ? textOf(await ctx.wait(ChangeOf.end(sent.run), HOUR)) : sent.kind);

      for (const _time of [1, 2]) {
        const answer = await ctx.wait(GO.arrival(), HOUR);

        answers.push(answer.kind === "TIME_REACHED" ? answer.kind : `${answer.kind}:${answer.payload.n}`);
      }

      return ok(answers);
    }),
  ],
});

describe("ctx.wait", () => {
  test("gives the answer of the member itself, or the time", { timeout: TEST_TIMEOUT_MS }, async () => {
    await withTempDatabase("waitone", async (url) => {
      const runtime = assertOk(await TestRuntime.create(DEFINITIONS, { url }));

      try {
        const { run } = assertKind(await runtime.app.start(oneOfEach, 4), "STARTED");

        assertDone(await runtime.app.signal(run, GO, { n: 7 }));
        assertDone(await runtime.runUntilIdle({ maxItems: 1_000 }));
        assertOk(await runtime.clock.advance(Duration.hours(2)));
        assertDone(await runtime.runUntilIdle({ maxItems: 1_000 }));

        const ended = assertKind(await runtime.app.wait(run, { maxWait: Duration.seconds(5) }), "COMPLETED");

        assert.deepEqual(ended.value, ["COMPLETED:4", "COMPLETED:5", "SIGNAL_RECEIVED:7", "TIME_REACHED"]);
      } finally {
        await runtime.close();
      }
    });
  });
});
