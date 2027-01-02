// The inline steps of a durable body in the check. An inline step runs in the seat of the wake-up, so the check refuses a
// task that such a seat cannot run: an isolated task, a task with a run limit, a task that publishes a value, and a
// timeout that the wake-up cannot give. The serializer hands the tasks of `ctx.runInlineStep` to the core. The answers
// of `check` and `Perennial.create` need the addon of this tree (PERENNIAL_NATIVE_ADDON_PATH). No database is opened.

import assert from "node:assert/strict";
import { describe, it } from "node:test";

import { parseWithAcorn } from "../../perennial/src/check/acorn_parser.ts";
import { serializeDefinitions } from "../../perennial/src/engine/serialize.ts";
import {
  check,
  defineDatabaseStepTask,
  defineDurableFunction,
  definePublishedValue,
  Definitions,
  defineTask,
  Duration,
  h,
  Perennial,
  ignore,
  implement,
  ok,
  RunLimit,
  RunDeadline,
} from "../../perennial/src/index.ts";

const COMMON = { input: h.int(), output: h.int(), timeout: Duration.seconds(5) } as const;
const ONE_OPEN = RunLimit("inline_one_open", { initialMaxOpen: 1, whenFull: "REFUSE" });
const PROGRESS = definePublishedValue({ name: "inline_progress", value: h.int() });

const inlinePlain = defineTask({ name: "inline_plain", ...COMMON, execution: "SHARED_ASYNC" });
const inlineIsolated = defineTask({ name: "inline_isolated", ...COMMON, execution: "ISOLATED" });
const inlineLimited = defineTask({ name: "inline_limited", ...COMMON, execution: "SHARED_ASYNC", runLimit: ONE_OPEN });
const inlinePublisher = defineTask({ name: "inline_publisher", ...COMMON, execution: "SHARED_ASYNC", published: [PROGRESS] });
const inlineSlow = defineTask({ name: "inline_slow", ...COMMON, timeout: Duration.minutes(5), execution: "SHARED_ASYNC" });
const slowDatabaseStep = defineDatabaseStepTask({ name: "slow_database_step", ...COMMON, timeout: Duration.minutes(5) });

const FLOW = { version: 1, input: h.int(), output: h.int(), execution: "SHARED_ASYNC", deadline: RunDeadline.NO_DEADLINE } as const;
const plainFlow = defineDurableFunction({ name: "inline_plain_flow", ...FLOW });
const isolatedFlow = defineDurableFunction({ name: "inline_isolated_flow", ...FLOW });
const limitedFlow = defineDurableFunction({ name: "inline_limited_flow", ...FLOW });
const publisherFlow = defineDurableFunction({ name: "inline_publisher_flow", ...FLOW });
const slowFlow = defineDurableFunction({ name: "inline_slow_flow", ...FLOW });
const databaseStepFlow = defineDurableFunction({ name: "inline_database_step_flow", ...FLOW });

const PROGRAMS = {
  plain: Definitions({
    tasks: [implement(inlinePlain, async (_attempt, x) => ok(x))],
    workflows: [
      implement(plainFlow, async (ctx, x) => {
        ignore(await ctx.runInlineStep(inlinePlain, x));

        return ok(x);
      }),
    ],
  }),
  isolated: Definitions({
    tasks: [implement(inlineIsolated, async (_attempt, x) => ok(x))],
    workflows: [
      implement(isolatedFlow, async (ctx, x) => {
        ignore(await ctx.runInlineStep(inlineIsolated, x));

        return ok(x);
      }),
    ],
  }),
  limited: Definitions({
    tasks: [implement(inlineLimited, async (_attempt, x) => ok(x))],
    workflows: [
      implement(limitedFlow, async (ctx, x) => {
        ignore(await ctx.runInlineStep(inlineLimited, x));

        return ok(x);
      }),
    ],
  }),
  publisher: Definitions({
    tasks: [implement(inlinePublisher, async (_attempt, x) => ok(x))],
    workflows: [
      implement(publisherFlow, async (ctx, x) => {
        ignore(await ctx.runInlineStep(inlinePublisher, x));

        return ok(x);
      }),
    ],
  }),
  slow: Definitions({
    tasks: [implement(inlineSlow, async (_attempt, x) => ok(x))],
    workflows: [
      implement(slowFlow, async (ctx, x) => {
        ignore(await ctx.runInlineStep(inlineSlow, x));

        return ok(x);
      }),
    ],
  }),
  databaseStep: Definitions({
    tasks: [implement(slowDatabaseStep, async (_tx, x) => ok(x))],
    workflows: [
      implement(databaseStepFlow, async (ctx, x) => {
        ignore(await ctx.runDatabaseStep(slowDatabaseStep, x));

        return ok(x);
      }),
    ],
  }),
} as const;

/** The tasks that the bundle of `definitions` names as inline steps. */
function inlineStepsOf(definitions: Definitions): readonly string[] {
  // SAFETY: the bundle is the JSON object that the serializer writes.
  const bundle = JSON.parse(serializeDefinitions(definitions, { parseProgram: parseWithAcorn }).bundleJson) as {
    readonly body_scans: readonly { readonly inline_step_tasks: readonly string[] }[];
  };

  return bundle.body_scans.flatMap((scan) => scan.inline_step_tasks);
}

/** The code and the subject of each problem that `check` finds. */
function problemsOf(definitions: Definitions): readonly (readonly [string, string])[] {
  const result = check(definitions);

  return result.kind === "ERR" ? result.error.problems.map((problem) => [problem.code, problem.subject.text] as const) : [];
}

/** The code and the subject of each problem of an app with a worker whose wake-ups last at most 60 seconds. */
function problemsOfAnApp(definitions: Definitions): readonly (readonly [string, string])[] {
  const created = Perennial.create(definitions, {
    database: { url: "postgresql://user@127.0.0.1:55433/perennial_never_opened" },
    worker: {
      name: "w",
      sharedAsync: { count: 1, seatsPerProcess: 2, maxDrainTime: Duration.seconds(5), databaseStepConnections: 1 },
      workflows: { wakeUpCrashLimit: 3, wakeUpTimeLimit: Duration.seconds(60) },
    },
  });

  return created.kind === "ERR" ? created.error.problems.map((problem) => [problem.code, problem.subject.text] as const) : [];
}

describe("the inline steps that the serializer hands to the core", () => {
  it("are the tasks of runInlineStep", () => {
    assert.deepEqual(inlineStepsOf(PROGRAMS.limited), ["inline_limited"]);
    assert.deepEqual(inlineStepsOf(PROGRAMS.isolated), ["inline_isolated"]);
  });

  it("do not hold a database step: it runs in the transaction of the wake-up, whose time bounds it", () => {
    assert.deepEqual(inlineStepsOf(PROGRAMS.databaseStep), []);
  });
});

describe("check of a durable body that runs a task as an inline step", () => {
  it("passes for a shared async task", () => {
    assert.deepEqual(problemsOf(PROGRAMS.plain), []);
  });

  it("refuses an isolated task: its body would run beside the runs of a shared child", () => {
    assert.deepEqual(problemsOf(PROGRAMS.isolated), [
      ["INLINE_STEP_ISOLATION_REFUSED", "workflow inline_isolated_flow version 1 inline step inline_isolated"],
    ]);
  });

  it("refuses a task with a run limit: an inline step takes no place of the limit", () => {
    assert.deepEqual(problemsOf(PROGRAMS.limited), [
      ["INLINE_STEP_OF_LIMITED_TASK", "workflow inline_limited_flow version 1 inline step inline_limited"],
    ]);
  });

  it("refuses a task that publishes a value", () => {
    assert.deepEqual(problemsOf(PROGRAMS.publisher), [
      ["INLINE_STEP_TASK_PUBLISHES_VALUE", "workflow inline_publisher_flow version 1 inline step inline_publisher"],
    ]);
  });
});

describe("create of an app whose wake-ups last at most a minute", () => {
  it("refuses an inline step of a task with a longer timeout", () => {
    assert.deepEqual(problemsOfAnApp(PROGRAMS.slow), [
      ["INLINE_STEP_TIMEOUT_NOT_BELOW_WAKE_UP_TIME_LIMIT", "workflow inline_slow_flow version 1 inline step inline_slow"],
    ]);
  });

  it("accepts a database step with a longer timeout", () => {
    assert.deepEqual(problemsOfAnApp(PROGRAMS.databaseStep), []);
  });
});
