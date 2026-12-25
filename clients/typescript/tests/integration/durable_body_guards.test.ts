// How a wake-up of a durable function ends when its body breaks a rule of the context, on the test runtime: a
// synchronous call while another call runs, a refused call that the body hides, a recorded value that is too large or
// that no longer fits its schema, and a thrown error with facts that are no text. A step whose deadline passed before its
// start is no such rule: it ends with the deadline. Needs the addon (HORSIES_NATIVE_ADDON_PATH) and the test database
// (HORSIES_TEST_DATABASE_URL).

import assert from "node:assert/strict";
import { describe, test } from "node:test";

import {
  AllOf,
  Deadline,
  Definitions,
  Duration,
  Retention,
  TestRuntime,
  defineDurableFunction,
  defineGraph,
  defineSignal,
  defineTask,
  h,
  ignore,
  implement,
  ok,
} from "../../horsies/src/index.ts";
import type { Quarantine, WorkflowContext } from "../../horsies/src/index.ts";
import { assertDone, assertOk, requireQuarantine } from "../support/outcomes.ts";
import { withTempDatabase } from "../support/pg.ts";

/** The bound of a test that creates a test runtime on a fresh database (the default of bun is 5 s). */
const TEST_TIMEOUT_MS = 120_000;

/** The bound of a test whose run would wait for ever when the end of the body does not reach the core: well above the
 * time of one test on a loaded host. */
const NO_END_TIMEOUT_MS = 40_000;
const RETENTION = Retention.days(1);

const slowTask = defineTask({
  name: "guards_slow_inline",
  input: h.none(),
  output: h.none(),
  execution: "SHARED_ASYNC",
  timeout: Duration.seconds(30),
  retention: RETENTION,
});

const CASES = h.enumOf([
  "STEPS_LEFT_WHILE_A_CALL_RUNS",
  "NEW_SEGMENT_WHILE_A_CALL_RUNS",
  "HANDLES_THE_REFUSAL_OF_A_SECOND_CALL",
  "HANDLES_THE_REFUSAL_OF_A_SLEEP_OF_ZERO",
  "HANDLES_THE_REFUSAL_OF_A_STEP_DEADLINE_OF_ZERO",
  "HANDLES_THE_REFUSAL_OF_A_SECOND_REPLY",
  "RUNS_A_STEP_AFTER_ITS_DEADLINE",
  "RECORD_OVER_THE_LIMIT",
  "RECORD_OF_A_CHANGED_TYPE",
  "THROWS_A_MESSAGE_THAT_IS_AN_OBJECT",
  "THROWS_WITH_NO_MESSAGE",
  "THROWS_WITH_NO_NAME",
  "THROWS_A_MESSAGE_THAT_THROWS",
]);

const ASK = defineSignal({ name: "guards_ask", payload: h.string(), reply: h.string(), bufferLimit: 1 });

const guarded = defineDurableFunction({
  name: "guards_flow",
  version: 1,
  input: h.object({ how: CASES }),
  output: h.string(),
  execution: "SHARED_ASYNC",
  deadline: Duration.hours(1),
  retention: RETENTION,
  otherTargets: [slowTask],
  signals: [ASK],
});

const guardedGraph = defineGraph({
  name: "guards_graph",
  version: 1,
  input: h.object({ throws: h.bool() }),
  output: h.none(),
  execution: "SHARED_ASYNC",
  deadline: Duration.hours(1),
  retention: RETENTION,
});

/** Resolves the wait of `whileACallRuns` when the body of the inline step runs. */
let inlineStepRuns: () => void = () => undefined;

const pause = (ms: number): Promise<void> => new Promise((resolve) => setTimeout(resolve, ms));

/** Runs `call` while an inline step of the context runs that nobody awaits yet. */
async function whileACallRuns<T>(ctx: WorkflowContext, call: () => T): Promise<T> {
  const runs = new Promise<void>((resolve) => {
    inlineStepRuns = resolve;
  });

  // The step may still run when the body ends; its outcome is no part of the test.
  void ctx.runInlineStep(slowTask, null).then(ignore, () => undefined);
  await runs;

  return call();
}

/** Makes two calls at once and handles the refusal: the body goes on as if nothing happened. The core refuses the call that
 * reaches it second, which can be either of the two. */
async function handledSecondCall(ctx: WorkflowContext): Promise<string> {
  const calls = await Promise.allSettled([ctx.now(), ctx.newId()]);

  return calls.some(({ status }) => status === "rejected") ? "REFUSED" : "ANSWERED";
}

/** Replies twice to one signal and handles the refusal of the second reply. */
async function handledSecondReply(ctx: WorkflowContext): Promise<string> {
  const asked = await ctx.waitFirst([ASK.arrival()], { until: Duration.days(1) });

  if (asked.kind === "TIME_REACHED") {
    return asked.kind;
  }

  await ctx.reply(asked.value, "first");

  return ctx.reply(asked.value, "second").then(
    () => "ANSWERED",
    () => "REFUSED",
  );
}

/** The end of the late step in each wake-up of the case `RUNS_A_STEP_AFTER_ITS_DEADLINE`. */
const lateEnds: string[] = [];

/** Runs a step whose deadline is a time in the past, and sleeps, so that a second wake-up replays the step. */
async function endOfALateStep(ctx: WorkflowContext): Promise<string> {
  const ended = await ctx.runStep(slowTask, null, { deadline: Deadline.firstAttempt({ startBy: new Date("2020-01-01T00:00:00Z") }) });

  const text =
    ended.kind === "NOT_COMPLETED" && ended.reason.kind === "DEADLINE_PASSED"
      ? `${ended.reason.code} ${ended.reason.endedAt.toDate().toISOString()}`
      : ended.kind;

  lateEnds.push(text);
  await ctx.sleep(Duration.minutes(1));

  return text;
}

/** The recorded value is a text at the first wake-up; the next wake-up reads it with another schema. */
let recordedAsText = true;

/** One byte more than a recorded value may have (1 MiB with its header). */
const OVER_THE_RECORD_LIMIT = "x".repeat(1_048_576);

/** An error with another name or message: JavaScript lets an app give an error facts that are no text. */
function errorWith(fact: "name" | "message", property: PropertyDescriptor): Error {
  return Object.defineProperty(new RangeError("the text stays"), fact, property);
}

const thrownErrors = {
  THROWS_A_MESSAGE_THAT_IS_AN_OBJECT: () => errorWith("message", { value: { code: 7 } }),
  THROWS_WITH_NO_MESSAGE: () => errorWith("message", { value: undefined }),
  THROWS_WITH_NO_NAME: () => errorWith("name", { value: undefined }),
  THROWS_A_MESSAGE_THAT_THROWS: () =>
    errorWith("message", {
      get(): never {
        throw Object.create(null);
      },
    }),
} as const;

const DEFINITIONS = Definitions({
  tasks: [
    implement(slowTask, async () => {
      inlineStepRuns();
      await pause(100);

      return ok(null);
    }),
  ],
  workflows: [
    implement(guarded, async (ctx, input) => {
      switch (input.how) {
        case "STEPS_LEFT_WHILE_A_CALL_RUNS":
          return ok(String(await whileACallRuns(ctx, () => ctx.segmentStepsLeft())));
        case "NEW_SEGMENT_WHILE_A_CALL_RUNS": {
          const segment = await whileACallRuns(ctx, () => ctx.newSegment(guarded, { how: input.how }));

          return segment.kind === "OK" ? segment.value : ok(segment.error.kind);
        }

        case "HANDLES_THE_REFUSAL_OF_A_SECOND_CALL":
          return ok(await handledSecondCall(ctx));
        case "HANDLES_THE_REFUSAL_OF_A_SLEEP_OF_ZERO":
          return ok(
            await ctx.sleep(Duration.seconds(0)).then(
              () => "ANSWERED",
              () => "REFUSED",
            ),
          );
        case "HANDLES_THE_REFUSAL_OF_A_STEP_DEADLINE_OF_ZERO":
          return ok(
            await ctx.startStep(slowTask, null, { deadline: Deadline.firstAttempt({ startBy: Duration.seconds(0) }) }).then(
              () => "ANSWERED",
              () => "REFUSED",
            ),
          );
        case "HANDLES_THE_REFUSAL_OF_A_SECOND_REPLY":
          return ok(await handledSecondReply(ctx));
        case "RUNS_A_STEP_AFTER_ITS_DEADLINE":
          return ok(await endOfALateStep(ctx));
        case "RECORD_OVER_THE_LIMIT": {
          const recorded = await ctx.record(h.string(), () => OVER_THE_RECORD_LIMIT);

          return ok(recorded.kind === "OK" ? "RECORDED" : `${recorded.error.code} ${recorded.error.field}`);
        }

        case "RECORD_OF_A_CHANGED_TYPE": {
          const recorded = recordedAsText ? await ctx.record(h.string(), () => "seven") : await ctx.record(h.int(), () => 7);

          recordedAsText = false;
          await ctx.sleep(Duration.minutes(1));

          return ok(recorded.kind);
        }

        case "THROWS_A_MESSAGE_THAT_IS_AN_OBJECT":
        case "THROWS_WITH_NO_MESSAGE":
        case "THROWS_WITH_NO_NAME":
        case "THROWS_A_MESSAGE_THAT_THROWS":
          throw thrownErrors[input.how]();
      }
    }),
    implement(guardedGraph, {
      checkInputs: [{ throws: false }],
      build(g, input) {
        if (input.throws) {
          throw thrownErrors.THROWS_A_MESSAGE_THAT_IS_AN_OBJECT();
        }

        const step = g.task("only", slowTask, null);

        return g.end({ output: step, completesWhen: AllOf([step]) });
      },
    }),
  ],
});

async function onRuntime<T>(label: string, run: (rt: TestRuntime) => Promise<T>): Promise<T> {
  return withTempDatabase(label, async (url) => {
    const rt = assertOk(await TestRuntime.create(DEFINITIONS, { url }));

    try {
      return await run(rt);
    } finally {
      await rt.close();
    }
  });
}

/** Starts the case `how`, runs it until nothing is due, moves the clock past its sleep, and gives its quarantine. */
async function quarantineOfCase(rt: TestRuntime, how: h.infer<typeof CASES>): Promise<Quarantine> {
  const started = assertOk(await rt.app.start(guarded, { how }));

  assertDone(await rt.runUntilIdle({ maxItems: 100 }));
  assertDone(await rt.clock.advance(Duration.minutes(2)));
  assertDone(await rt.runUntilIdle({ maxItems: 100 }));

  return requireQuarantine(assertOk(await rt.app.state(started.run)));
}

describe("a durable body that breaks a rule of its context", () => {
  for (const how of ["STEPS_LEFT_WHILE_A_CALL_RUNS", "NEW_SEGMENT_WHILE_A_CALL_RUNS", "HANDLES_THE_REFUSAL_OF_A_SECOND_CALL"] as const) {
    test(`${how}: the run is quarantined and the detail names the call that still runs`, { timeout: TEST_TIMEOUT_MS }, async () => {
      await onRuntime("guards_latch", async (rt) => {
        const quarantine = await quarantineOfCase(rt, how);

        assert.equal(quarantine.reason, "WORKFLOW_CODE_RAISED");
        assert.match(quarantine.detail, /a durable context call was made while another context call runs/u);
      });
    });
  }

  test("a body that handles the refusal of a sleep of zero: the run is quarantined and the detail names the call and the code", { timeout: TEST_TIMEOUT_MS }, async () => {
    await onRuntime("guards_refused", async (rt) => {
      const quarantine = await quarantineOfCase(rt, "HANDLES_THE_REFUSAL_OF_A_SLEEP_OF_ZERO");

      assert.equal(quarantine.reason, "WORKFLOW_CODE_RAISED");
      assert.match(quarantine.detail, /ctx\.sleep is refused: .*\(DURATION_OUT_OF_RANGE\)/u);
    });
  });

  test("a body that handles the refusal of a step deadline of zero length: the run is quarantined with the call and the code", { timeout: TEST_TIMEOUT_MS }, async () => {
    await onRuntime("guards_zero", async (rt) => {
      const quarantine = await quarantineOfCase(rt, "HANDLES_THE_REFUSAL_OF_A_STEP_DEADLINE_OF_ZERO");

      assert.equal(quarantine.reason, "WORKFLOW_CODE_RAISED");
      assert.match(quarantine.detail, /ctx\.start_step is refused: .*\(DEADLINE_NOT_AFTER_DUE_TIME\)/u);
    });
  });

  test("a body that handles the refusal of a second reply: the run is quarantined with the call and the code", { timeout: TEST_TIMEOUT_MS }, async () => {
    await onRuntime("guards_reply", async (rt) => {
      const started = assertOk(await rt.app.start(guarded, { how: "HANDLES_THE_REFUSAL_OF_A_SECOND_REPLY" }));

      assertDone(await rt.runUntilIdle({ maxItems: 100 }));
      assert.equal(assertOk(await rt.app.signal(started.run, ASK, "ready?")).kind, "SIGNALED");
      assertDone(await rt.runUntilIdle({ maxItems: 100 }));

      const quarantine = requireQuarantine(assertOk(await rt.app.state(started.run)));

      assert.equal(quarantine.reason, "WORKFLOW_CODE_RAISED");
      assert.match(quarantine.detail, /ctx\.reply is refused: .*\(SIGNAL_ALREADY_REPLIED\)/u);
    });
  });

  test("a step whose deadline passed before its start ends DEADLINE_PASSED, and the replay reads the same end", { timeout: TEST_TIMEOUT_MS }, async () => {
    await onRuntime("guards_late", async (rt) => {
      lateEnds.length = 0;

      const started = assertOk(await rt.app.start(guarded, { how: "RUNS_A_STEP_AFTER_ITS_DEADLINE" }));

      assertDone(await rt.runUntilIdle({ maxItems: 100 }));
      assertDone(await rt.clock.advance(Duration.minutes(2)));
      assertDone(await rt.runUntilIdle({ maxItems: 100 }));

      const ended = assertOk(await rt.app.wait(started.run, { maxWait: Duration.seconds(5) }));

      assert.match(ended, /^DEADLINE_PASSED_BEFORE_ATTEMPT /u);
      assert.ok(lateEnds.length >= 2, JSON.stringify(lateEnds));
      assert.deepEqual([...new Set(lateEnds)], [ended]);
    });
  });

  test("a recorded value over its limit answers VALUE_TOO_LARGE for the argument compute, and the run goes on", { timeout: TEST_TIMEOUT_MS }, async () => {
    await onRuntime("guards_record", async (rt) => {
      const started = assertOk(await rt.app.start(guarded, { how: "RECORD_OVER_THE_LIMIT" }));

      assertDone(await rt.runUntilIdle({ maxItems: 100 }));
      assert.equal(assertOk(await rt.app.wait(started.run, { maxWait: Duration.seconds(5) })), "VALUE_TOO_LARGE compute");
    });
  });

  test("a recorded value that does not fit its schema any more quarantines the run as RECORD_UNREADABLE", { timeout: TEST_TIMEOUT_MS }, async () => {
    await onRuntime("guards_record_type", async (rt) => {
      recordedAsText = true;

      const quarantine = await quarantineOfCase(rt, "RECORD_OF_A_CHANGED_TYPE");

      assert.equal(quarantine.reason, "RECORD_UNREADABLE", quarantine.detail);
      assert.match(quarantine.detail, /declared type int/u);
    });
  });

  for (const [how, detail] of [
    ["THROWS_A_MESSAGE_THAT_IS_AN_OBJECT", /RangeError: \[object Object\]/u],
    ["THROWS_WITH_NO_MESSAGE", /RangeError: undefined/u],
    ["THROWS_WITH_NO_NAME", /undefined: the text stays/u],
    ["THROWS_A_MESSAGE_THAT_THROWS", /RangeError: a thrown value with no readable text/u],
  ] as const) {
    test(`${how}: the run is quarantined with the facts of the error as texts`, { timeout: NO_END_TIMEOUT_MS }, async () => {
      await onRuntime("guards_thrown", async (rt) => {
        const quarantine = await quarantineOfCase(rt, how);

        assert.equal(quarantine.reason, "WORKFLOW_CODE_RAISED");
        assert.match(quarantine.detail, detail);
      });
    });
  }

  test("a graph builder that throws a message that is an object: the run is quarantined with the facts of the error as texts", { timeout: TEST_TIMEOUT_MS }, async () => {
    await onRuntime("guards_graph", async (rt) => {
      const started = assertOk(await rt.app.start(guardedGraph, { throws: true }));

      assertDone(await rt.runUntilIdle({ maxItems: 100 }));
      assert.match(requireQuarantine(assertOk(await rt.app.state(started.run))).detail, /\[object Object\]/u);
    });
  });
});
