// An input over the stored value limit is an answer of the call that gives it, and the run goes on: a step and a child end
// with STEP_INPUT_REFUSED, and `newSegment` answers VALUE_TOO_LARGE. Needs the addon (HORSIES_NATIVE_ADDON_PATH) and the
// test database (HORSIES_TEST_DATABASE_URL).

import assert from "node:assert/strict";
import { describe, test } from "node:test";

import { Definitions, Duration, Retention, TestRuntime, defineDurableFunction, defineTask, h, implement, ok } from "../../horsies/src/index.ts";
import { assertDone, assertOk } from "../support/outcomes.ts";
import { withTempDatabase } from "../support/pg.ts";

const TEST_TIMEOUT_MS = 120_000;
const RETENTION = Retention.days(1);
const LIMIT_BYTES = 65_536;
const LARGE_TEXT = "x".repeat(70_000);

const CALLS = ["RUN_STEP", "RUN_CHILD", "START_CHILD", "NEW_SEGMENT"] as const;

const takesText = defineTask({
  name: "input_refused_task",
  input: h.string(),
  output: h.int(),
  execution: "SHARED_ASYNC",
  timeout: Duration.seconds(30),
  retention: RETENTION,
});

const childTakesText = defineDurableFunction({
  name: "input_refused_child",
  version: 1,
  input: h.string(),
  output: h.int(),
  execution: "SHARED_ASYNC",
  deadline: Duration.hours(1),
  retention: RETENTION,
});

const givesLargeInputs = defineDurableFunction({
  name: "input_refused_flow",
  version: 1,
  input: h.object({ call: h.enumOf(CALLS), text: h.string() }),
  output: h.string(),
  execution: "SHARED_ASYNC",
  deadline: Duration.hours(1),
  retention: RETENTION,
  otherTargets: [takesText, childTakesText],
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
  tasks: [implement(takesText, async (_attempt, text) => ok(text.length))],
  workflows: [
    implement(childTakesText, async (_ctx, text) => ok(text.length)),
    implement(givesLargeInputs, async (ctx, input) => {
      switch (input.call) {
        case "RUN_STEP": {
          const end = endText(await ctx.runStep(takesText, LARGE_TEXT));

          await ctx.sleep(Duration.minutes(1));

          return ok(end);
        }

        case "RUN_CHILD": {
          const end = endText(await ctx.runChild(childTakesText, LARGE_TEXT));

          await ctx.sleep(Duration.minutes(1));

          return ok(end);
        }

        case "START_CHILD": {
          const child = await ctx.startChild(childTakesText, LARGE_TEXT, { whenParentEnds: "CANCEL" });

          childIds.push(String(child.run.id));
          await ctx.sleep(Duration.minutes(1));

          const [end] = await ctx.waitAll([child]);

          return ok(endText(end));
        }

        case "NEW_SEGMENT": {
          const segment = ctx.newSegment(givesLargeInputs, { call: input.call, text: LARGE_TEXT });

          return segment.kind === "OK" ? segment.value : ok(endText({ kind: segment.kind, reason: segment.error }));
        }
      }
    }),
  ],
  cluster: { storedValueLimitBytes: LIMIT_BYTES },
});

describe("an input over the stored value limit", () => {
  for (const call of CALLS) {
    test(`${call}: the call answers and the run goes on`, { timeout: TEST_TIMEOUT_MS }, async () => {
      await withTempDatabase("input_refused", async (url) => {
        const rt = assertOk(await TestRuntime.create(DEFINITIONS, { url }));

        try {
          childIds.length = 0;

          const started = assertOk(await rt.app.start(givesLargeInputs, { call, text: "" }));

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
