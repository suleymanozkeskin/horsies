// An input that is too large to store is an answer of the call that gives it, and the run goes on: a step and a child end
// with STEP_INPUT_REFUSED, and `newSegment` answers VALUE_TOO_LARGE. Needs the addon (PERENNIAL_NATIVE_ADDON_PATH) and the
// test database (PERENNIAL_TEST_DATABASE_URL).

import assert from "node:assert/strict";
import { describe, test } from "node:test";

import { STORED_VALUE_MAXIMUM } from "../../perennial/src/_catalog/defaults.ts";
import {
  Definitions,
  Duration,
  Retention,
  RunDeadline,
  TestRuntime,
  defineDatabaseStepTask,
  defineDurableFunction,
  defineTask,
  h,
  implement,
  ok,
  StoredValueLimit,
} from "../../perennial/src/index.ts";
import { assertDone, assertOk } from "../support/outcomes.ts";
import { withTempDatabase } from "../support/pg.ts";

const TEST_TIMEOUT_MS = 120_000;
const RETENTION = Retention.days(1);
const LIMIT_BYTES = 65_536;
const MEBIBYTE = 1024 * 1024;
const SIZES = ["ABOVE_THE_LIMIT", "ABOVE_THE_MAXIMUM"] as const;

/** An input above the limit that `DEFINITIONS` declares, and one above the largest stored value. The second holds many
 * references to one text; the quotes and the commas of its JSON put it above the maximum. */
const TOO_LARGE: Readonly<Record<(typeof SIZES)[number], string[]>> = {
  ABOVE_THE_LIMIT: ["x".repeat(70_000)],
  ABOVE_THE_MAXIMUM: Array.from({ length: STORED_VALUE_MAXIMUM / MEBIBYTE }, ((text) => () => text)("x".repeat(MEBIBYTE))),
};

const CALLS = [
  "RUN_STEP",
  "START_STEP",
  "START_STEPS",
  "RUN_INLINE_STEP",
  "RUN_DATABASE_STEP",
  "RUN_CHILD",
  "START_CHILD",
  "NEW_SEGMENT",
] as const;

const takesTexts = defineTask({
  name: "input_refused_task",
  input: h.array(h.string()),
  output: h.int(),
  execution: "SHARED_ASYNC",
  timeout: Duration.seconds(30),
  retention: RETENTION,
});

const databaseStepTakesTexts = defineDatabaseStepTask({
  name: "input_refused_database_step",
  input: h.array(h.string()),
  output: h.int(),
  timeout: Duration.seconds(30),
});

const childTakesTexts = defineDurableFunction({
  name: "input_refused_child",
  version: 1,
  input: h.array(h.string()),
  output: h.int(),
  execution: "SHARED_ASYNC",
  deadline: RunDeadline.after(Duration.hours(1)),
  retention: RETENTION,
});

const givesLargeInputs = defineDurableFunction({
  name: "input_refused_flow",
  version: 1,
  input: h.object({ call: h.enumOf(CALLS), size: h.enumOf(SIZES), texts: h.array(h.string()) }),
  output: h.string(),
  execution: "SHARED_ASYNC",
  deadline: RunDeadline.after(Duration.hours(1)),
  retention: RETENTION,
  otherTargets: [takesTexts, databaseStepTakesTexts, childTakesTexts],
});

/** The id of the refused child at each wake-up of the case `START_CHILD`. */
const childIds: string[] = [];

interface AnyEnd {
  readonly kind: string;
  readonly reason?: { readonly kind: string; readonly code?: string };
}

/** The read of `kind` is the look at the outcome: a body that does not look at a failed outcome ends as unhandled. */
const endText = ({ kind, reason }: AnyEnd): string => reason?.code ?? reason?.kind ?? kind;

const DEFINITIONS = Definitions({
  tasks: [
    implement(takesTexts, async (_attempt, texts) => ok(texts.length)),
    implement(databaseStepTakesTexts, async (_tx, texts) => ok(texts.length)),
  ],
  workflows: [
    implement(childTakesTexts, async (_ctx, texts) => ok(texts.length)),
    implement(givesLargeInputs, async (ctx, input) => {
      const large = TOO_LARGE[input.size];

      switch (input.call) {
        case "RUN_STEP": {
          const end = endText(await ctx.runStep(takesTexts, large));

          await ctx.sleep(Duration.minutes(1));

          return ok(end);
        }

        case "START_STEP": {
          const step = await ctx.startStep(takesTexts, large);

          await ctx.sleep(Duration.minutes(1));

          const [end] = await ctx.waitAll([step]);

          return ok(endText(end));
        }

        case "START_STEPS": {
          const steps = await ctx.startSteps(takesTexts, [{ input: ["small"] }, { input: large }]);

          await ctx.sleep(Duration.minutes(1));

          const [small, end] = await ctx.waitAllList(steps);

          assert.ok(small !== undefined && end !== undefined);
          assert.equal(endText(small), "COMPLETED");

          return ok(endText(end));
        }

        case "RUN_INLINE_STEP": {
          const end = endText(await ctx.runInlineStep(takesTexts, large));

          await ctx.sleep(Duration.minutes(1));

          return ok(end);
        }

        case "RUN_DATABASE_STEP": {
          const end = endText(await ctx.runDatabaseStep(databaseStepTakesTexts, large));

          await ctx.sleep(Duration.minutes(1));

          return ok(end);
        }

        case "RUN_CHILD": {
          const end = endText(await ctx.runChild(childTakesTexts, large));

          await ctx.sleep(Duration.minutes(1));

          return ok(end);
        }

        case "START_CHILD": {
          const child = await ctx.startChild(childTakesTexts, large, { whenParentEnds: "CANCEL" });

          childIds.push(String(child.run.id));
          await ctx.sleep(Duration.minutes(1));

          const [end] = await ctx.waitAll([child]);

          return ok(endText(end));
        }

        case "NEW_SEGMENT": {
          const segment = ctx.newSegment(givesLargeInputs, { call: input.call, size: input.size, texts: large });

          return segment.kind === "OK" ? segment.value : ok(endText({ kind: segment.kind, reason: segment.error }));
        }
      }
    }),
  ],
  cluster: { storedValueLimit: StoredValueLimit.atMostBytes(LIMIT_BYTES) },
});

describe("an input that is too large to store", () => {
  for (const [call, size] of CALLS.flatMap((name) => SIZES.map((of) => [name, of] as const))) {
    test(`${call}, ${size}: the call answers and the run goes on`, { timeout: TEST_TIMEOUT_MS }, async () => {
      await withTempDatabase("input_refused", async (url) => {
        const rt = assertOk(await TestRuntime.create(DEFINITIONS, { url }));

        try {
          childIds.length = 0;

          const started = assertOk(await rt.app.start(givesLargeInputs, { call, size, texts: [] }));

          assertDone(await rt.runUntilIdle({ maxItems: 100 }));
          assertDone(await rt.clock.advance(Duration.minutes(2)));
          assertDone(await rt.runUntilIdle({ maxItems: 100 }));

          const ended = assertOk(await rt.app.wait(started.run, { maxWait: Duration.seconds(5) }));

          assert.equal(ended, call === "NEW_SEGMENT" ? "VALUE_TOO_LARGE" : "STEP_INPUT_REFUSED");

          if (call === "START_CHILD") {
            assert.ok(childIds.length >= 2, JSON.stringify(childIds));
            assert.equal(new Set(childIds).size, 1, JSON.stringify(childIds));
          }
        } finally {
          await rt.close();
        }
      });
    });
  }
});
