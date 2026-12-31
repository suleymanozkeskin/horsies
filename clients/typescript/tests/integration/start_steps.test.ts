// `ctx.startSteps`: one call starts a queued step for each item, in item order. An item that is refused is a step that
// failed, and a list that the engine or the client refuses starts no step.

import assert from "node:assert/strict";
import { describe, test } from "bun:test";

import {
  FirstAttempt,
  Definitions,
  Duration,
  Retention,
  TestRuntime,
  defineDurableFunction,
  defineError,
  defineTask,
  err,
  h,
  implement,
  ok,
  RunDeadline,
} from "../../perennial/src/index.ts";
import type { DurableRunRef } from "../../perennial/src/index.ts";
import { assertDone, assertKind, assertOk, requireQuarantine } from "../support/outcomes.ts";
import { withTempDatabase } from "../support/pg.ts";

/** The bound of a test that creates a test runtime on a fresh database (the default of bun is 5 s). */
const TEST_TIMEOUT_MS = 180_000;

const LONG_AGO = new Date("2020-01-01T00:00:00Z");

/** One item more than one call to the engine takes, so the client makes two. */
const ABOVE_ONE_CALL = 1_001;

const FLOW = { version: 1, execution: "SHARED_ASYNC", deadline: RunDeadline.after(Duration.hours(1)), retention: Retention.days(1) } as const;
const ODD = defineError("START_STEPS_ODD", h.object({ n: h.int() }));

const halve = defineTask({
  name: "start_steps_halve",
  input: h.object({ n: h.int() }),
  output: h.int(),
  errors: [ODD],
  execution: "SHARED_ASYNC",
  timeout: Duration.seconds(30),
  retention: Retention.days(1),
});

const fanOut = defineDurableFunction({ ...FLOW, name: "start_steps_fan_out", input: h.int(), output: h.array(h.string()), otherTargets: [halve] });

const startAndCount = defineDurableFunction({
  ...FLOW,
  name: "start_steps_count",
  input: h.int(),
  output: h.int(),
  maxStepsPerSegment: 2_000,
  otherTargets: [halve],
});

const withABadItem = defineDurableFunction({ ...FLOW, name: "start_steps_bad_item", input: h.none(), output: h.int(), otherTargets: [halve] });

function numbersBelow(count: number): { readonly input: { readonly n: number } }[] {
  return Array.from({ length: count }, (_unused, n) => ({ input: { n } }));
}

const DEFINITIONS = Definitions({
  tasks: [
    implement(halve, async (_attempt, { n }) => {
      if (n % 2 === 1) {
        return err(ODD({ n }));
      }

      return ok(n / 2);
    }),
  ],
  workflows: [
    // Halves the numbers below `count`; the last one gets a deadline that passed long ago.
    implement(fanOut, async (ctx, count) => {
      const late = { input: { n: count }, startBy: FirstAttempt(LONG_AGO) };
      const pending = await ctx.startSteps(halve, [...numbersBelow(count - 1), late]);
      const texts: string[] = [];

      for (const outcome of await ctx.waitAllList(pending)) {
        switch (outcome.kind) {
          case "COMPLETED":
            texts.push(String(outcome.value));
            break;
          case "START_STEPS_ODD":
            texts.push(`odd:${outcome.n}`);
            break;
          case "NOT_COMPLETED":
            texts.push(outcome.reason.kind);
            break;
        }
      }

      return ok(texts);
    }),
    implement(startAndCount, async (ctx, count) => ok((await ctx.startSteps(halve, numbersBelow(count))).length)),
    // The second item is a number for the type checker and no integer for the schema.
    implement(withABadItem, async (ctx) => ok((await ctx.startSteps(halve, [{ input: { n: 1 } }, { input: { n: 1.5 } }])).length)),
  ],
});

async function onRuntime(run: (runtime: TestRuntime) => Promise<void>): Promise<void> {
  await withTempDatabase("startsteps", async (url) => {
    const runtime = assertOk(await TestRuntime.create(DEFINITIONS, { url }));

    try {
      await run(runtime);
    } finally {
      await runtime.close();
    }
  });
}

/** Runs everything that is due after the start of `run`. */
async function idle(runtime: TestRuntime): Promise<void> {
  assertDone(await runtime.runUntilIdle({ maxItems: 5_000 }));
}

async function quarantineDetail(runtime: TestRuntime, run: DurableRunRef<unknown, unknown, unknown>): Promise<string> {
  return requireQuarantine(assertKind(await runtime.app.state(run), "FOUND").value).detail;
}

describe("ctx.startSteps", () => {
  test("gives the answers in item order, and a refused item stops no other", { timeout: TEST_TIMEOUT_MS }, async () => {
    await onRuntime(async (runtime) => {
      const { run } = assertKind(await runtime.app.start(fanOut, 6), "STARTED");

      await idle(runtime);

      const ended = assertKind(await runtime.app.wait(run, { maxWait: Duration.seconds(5) }), "COMPLETED");

      assert.deepEqual(ended.value, ["0", "odd:1", "1", "odd:3", "2", "DEADLINE_PASSED"]);
    });
  });

  test("starts each step of a list above the items of one call", { timeout: TEST_TIMEOUT_MS }, async () => {
    await onRuntime(async (runtime) => {
      const { run } = assertKind(await runtime.app.start(startAndCount, ABOVE_ONE_CALL), "STARTED");

      await idle(runtime);

      const ended = assertKind(await runtime.app.wait(run, { maxWait: Duration.seconds(5) }), "COMPLETED");

      assert.equal(ended.value, ABOVE_ONE_CALL);
    });
  });

  test("an empty list is an invalid call", { timeout: TEST_TIMEOUT_MS }, async () => {
    await onRuntime(async (runtime) => {
      const { run } = assertKind(await runtime.app.start(startAndCount, 0), "STARTED");

      await idle(runtime);
      assert.match(await quarantineDetail(runtime, run), /start_steps takes 1\.\.=10000 items, got 0/u);
    });
  });

  test("an item that does not encode is a defect that names it", { timeout: TEST_TIMEOUT_MS }, async () => {
    await onRuntime(async (runtime) => {
      const { run } = assertKind(await runtime.app.start(withABadItem, null), "STARTED");

      await idle(runtime);
      assert.match(await quarantineDetail(runtime, run), /the input of item 1 cannot be encoded/u);
    });
  });
});
