// An argument that the wire cannot carry is the outcome of the call, never a throw: a text with a lone surrogate
// (`TEXT_NOT_UTF8`), a count that is no whole number (`COUNT_OUT_OF_RANGE`), and a time that is no valid `Date`
// (`DUE_TIME_OVER_MAXIMUM`). The reason names the argument. An input whose run limit key is no text and no whole number
// is refused in the same way, by `app` and in a caller transaction.

import assert from "node:assert/strict";
import { describe, test } from "node:test";

import { Client } from "pg";

import {
  AllOf,
  Deadline,
  Definitions,
  Duration,
  Once,
  Queue,
  Retention,
  RunFilter,
  RunLimit,
  SchedulePattern,
  TestRuntime,
  defineDurableFunction,
  defineGraph,
  defineSignal,
  defineTask,
  h,
  implement,
  ok,
  ignore,
} from "../../horsies/src/index.ts";
import { assertKind, assertOk } from "../support/outcomes.ts";
import { withTempDatabase } from "../support/pg.ts";

const QUEUE = Queue("refused_args_q", { priority: 50 });
const LIMIT = RunLimit("refused_args_limit", { initialMaxOpen: 5, whenFull: "WAIT" });

const work = defineTask({
  name: "refused_args_work",
  input: h.object({ label: h.string() }),
  output: h.none(),
  execution: "SHARED_ASYNC",
  timeout: Duration.seconds(30),
  queue: QUEUE,
  runLimit: LIMIT,
});

/** The key function gives the amount as it is: an amount with a fraction is no key. */
const PER_AMOUNT = RunLimit("refused_args_per_amount", { initialMaxOpen: 5, whenFull: "WAIT" }).perKey(
  (input: { readonly amount: number }) => input.amount,
  { field: "amount" },
);

const metered = defineTask({
  name: "refused_args_metered",
  input: h.object({ amount: h.float() }),
  output: h.none(),
  execution: "SHARED_ASYNC",
  timeout: Duration.seconds(30),
  queue: QUEUE,
  runLimit: PER_AMOUNT,
});

const meteredFlow = defineDurableFunction({
  name: "refused_args_metered_flow",
  version: 1,
  input: h.object({ amount: h.float() }),
  output: h.none(),
  execution: "SHARED_ASYNC",
  deadline: Duration.hours(1),
  queue: QUEUE,
  runLimit: PER_AMOUNT,
});

const nudge = defineSignal({ name: "refused_args_nudge", payload: h.object({ note: h.string() }), bufferLimit: 8 });

const flow = defineDurableFunction({
  name: "refused_args_flow",
  version: 1,
  input: h.object({ tag: h.string() }),
  output: h.none(),
  execution: "SHARED_ASYNC",
  deadline: null,
  queue: QUEUE,
  signals: [nudge],
});

const sender = defineDurableFunction({
  name: "refused_args_sender",
  version: 1,
  input: h.none(),
  output: h.array(h.array(h.string())),
  execution: "SHARED_ASYNC",
  deadline: null,
  queue: QUEUE,
});

const pipeline = defineGraph({
  name: "refused_args_pipeline",
  version: 1,
  input: h.none(),
  output: h.none(),
  execution: "SHARED_ASYNC",
  deadline: null,
  queue: QUEUE,
});

/** A lone surrogate: UTF-8 has no bytes for it. */
const LONE = "x\ud800y";
const NO_TIME = new Date(Number.NaN);
const NOT_COUNTS = [Number.NaN, 1.5, 2 ** 53, Number.POSITIVE_INFINITY];

/** The kind of a refused call, and the code and the field of its reason. */
function refusalTexts(outcome: {
  readonly kind: string;
  readonly reason?: { readonly code: string; readonly field?: string | undefined };
}): readonly string[] {
  return [outcome.kind, outcome.reason?.code ?? "no reason", outcome.reason?.field ?? "no field"];
}

const DEFINITIONS = Definitions({
  tasks: [implement(work, async () => ok(null)), implement(metered, async () => ok(null))],
  workflows: [
    implement(flow, async (ctx) => {
      ignore(await ctx.waitFirst([nudge.arrival()], { until: Duration.days(1) }));

      return ok(null);
    }),
    implement(meteredFlow, async () => ok(null)),
    implement(sender, async (ctx) =>
      ok([
        refusalTexts(await ctx.send(work, { label: "a" }, { priority: 1.5 })),
        refusalTexts(await ctx.send(work, { label: "a" }, { retention: Retention.days(1.5) })),
        refusalTexts(await ctx.send(work, { label: "a" }, { delay: NO_TIME })),
        refusalTexts(await ctx.send(work, { label: "a" }, { deadline: Deadline.firstAttempt({ startBy: NO_TIME }) })),
        refusalTexts(await ctx.send(metered, { amount: 1.5 })),
        refusalTexts(await ctx.start(flow, { tag: "a" }, { priority: Number.NaN })),
        refusalTexts(await ctx.start(meteredFlow, { amount: 1.5 })),
        refusalTexts(await ctx.signalOrStart(flow, { tag: "a" }, nudge, { note: "n" }, { key: Once.forever("k"), delay: NO_TIME })),
      ])),
    implement(pipeline, {
      checkInputs: [null],
      build(graph) {
        const only = graph.task("only", work, { label: "a" });

        return graph.end({ output: only, completesWhen: AllOf([only]) });
      },
    }),
  ],
});

interface Refused {
  readonly kind: string;
  readonly reason?: { readonly kind: string; readonly code?: string; readonly field?: string | undefined };
}

type Expected = readonly [kind: string, code: string, field: string];

/** Runs each call and compares its outcome with the refusal that is due. A throw is a line of its own. */
async function assertRefused(calls: Readonly<Record<string, readonly [() => Promise<unknown>, ...Expected]>>): Promise<void> {
  const found: Record<string, unknown> = {};
  const due: Record<string, unknown> = {};

  for (const [name, [call, ...expected]] of Object.entries(calls)) {
    due[name] = expected;

    try {
      // SAFETY: each member is read as optional; the comparison below refuses an outcome of another shape.
      const outcome = (await call()) as Refused;

      found[name] = [outcome.kind, outcome.reason?.code, outcome.reason?.field];
    } catch (error) {
      found[name] = `throws ${String(error)}`;
    }
  }

  assert.deepEqual(found, due);
}

async function withRuntime(body: (rt: TestRuntime, url: string) => Promise<void>): Promise<void> {
  await withTempDatabase("refused_args", async (url) => {
    const rt = assertOk(await TestRuntime.create(DEFINITIONS, { url }));

    try {
      await body(rt, url);
    } finally {
      await rt.close();
    }
  });
}

describe("an argument that the wire cannot carry", () => {
  test("refuses a command: its reason and the version of a move", async () => {
    await withRuntime(async ({ app }) => {
      const run = assertKind(await app.start(flow, { tag: "a" }), "STARTED").run;
      const task = assertKind(await app.send(work, { label: "a" }), "SENT").run;
      const reason = LONE;
      const text: Expected = ["NOT_APPLIED", "TEXT_NOT_UTF8", "reason"];

      await assertRefused({
        "cancel a task run": [() => app.cancel(task, { reason, scope: "STOP_IF_RUNNING" }), ...text],
        "cancel a workflow run": [() => app.cancel(run, { reason, runningSteps: "STOP_RUNNING_STEPS" }), ...text],
        pause: [() => app.pause(run, { reason }), ...text],
        resume: [() => app.resume(run, { reason }), ...text],
        fail: [() => app.fail(run, { reason, runningSteps: "STOP_RUNNING_STEPS" }), ...text],
        requestEnd: [() => app.requestEnd(run, { reason, window: Duration.days(1) }), ...text],
        "moveToVersion, reason": [() => app.moveToVersion(run, { reason, version: 1 }), ...text],
        ...Object.fromEntries(
          NOT_COUNTS.map((version) => [
            `moveToVersion ${version}`,
            [() => app.moveToVersion(run, { reason: "r", version }), "NOT_APPLIED", "COUNT_OUT_OF_RANGE", "version"] as const,
          ]),
        ),
      });
    });
  });

  test("refuses a read: the page size and the id of a node", async () => {
    await withRuntime(async ({ app }) => {
      const run = assertKind(await app.start(flow, { tag: "a" }), "STARTED").run;
      const graph = assertKind(await app.start(pipeline, null), "STARTED").run;

      for (const pageSize of NOT_COUNTS) {
        const count: Expected = ["NOT_READ", "COUNT_OUT_OF_RANGE", "pageSize"];

        await assertRefused({
          steps: [() => app.steps(run, { pageSize }), ...count],
          history: [() => app.history(run, { pageSize }), ...count],
          "ops.listRuns": [() => app.ops.listRuns(RunFilter.openTaskRuns(), { pageSize }), ...count],
          "limits.listRuns": [() => app.limits.listRuns(LIMIT.name, { pageSize }), ...count],
          "schedules.fires": [() => app.schedules.fires("any", { pageSize }), ...count],
        });
      }

      await assertRefused({
        step: [() => app.step(graph, LONE, work), "NOT_READ", "TEXT_NOT_UTF8", "step"],
        endHooks: [() => app.endHooks(graph, { node: LONE }), "NOT_READ", "TEXT_NOT_UTF8", "step"],
      });
    });
  });

  test("refuses an operator call: its names, its reason and its counts", async () => {
    await withRuntime(async ({ app }) => {
      const worker = assertKind(await app.ops.health(), "FOUND").value.workers[0]?.id;

      assert.ok(worker !== undefined);

      const reason = "r";
      const pageSize = 10;
      const filter: Expected = ["NOT_READ", "TEXT_NOT_UTF8", "filter"];

      await assertRefused({
        drainWorker: [() => app.ops.drainWorker(worker, { reason: LONE }), "NOT_APPLIED", "TEXT_NOT_UTF8", "reason"],
        installOutbox: [() => app.ops.installOutbox(LONE), "OUTBOX_NOT_INSTALLED", "TEXT_NOT_UTF8", "database"],
        "listRuns, a task": [() => app.ops.listRuns(RunFilter.openTaskRuns({ task: LONE }), { pageSize }), ...filter],
        "listRuns, live": [() => app.ops.listRuns(RunFilter.openTaskRuns({ task: LONE, states: ["CLAIMED", "RUNNING", "CANCELLING"] }), { pageSize }), ...filter],
        // @ts-expect-error -- SAFETY: the type takes no empty list; a program with no type check gets the refusal.
        "listRuns, no state": [() => app.ops.listRuns(RunFilter.openTaskRuns({ states: [] }), { pageSize }), "NOT_READ", "COUNT_OUT_OF_RANGE", "filter"],
        "listRuns, a workflow": [() => app.ops.listRuns(RunFilter.openWorkflowRuns({ workflow: LONE }), { pageSize }), ...filter],
        "listRuns, quarantined": [() => app.ops.listRuns(RunFilter.quarantinedWorkflowRuns({ workflow: LONE }), { pageSize }), ...filter],
      });

      for (const count of NOT_COUNTS) {
        const out = "COUNT_OUT_OF_RANGE";

        await assertRefused({
          setMaxOpen: [() => app.limits.setMaxOpen(LIMIT.name, { maxOpen: count, reason }), "NOT_APPLIED", out, "maxOpen"],
          registeredWorkflow: [() => app.ops.registeredWorkflow(flow.name, { version: count }), "NOT_READ", out, "version"],
          replayTest: [() => app.ops.replayTest({ maxRuns: count }), "NOT_TESTED", out, "maxRuns"],
        });
      }
    });
  });

  test("refuses a schedule: its time zone and its counts", async () => {
    await withRuntime(async ({ app }) => {
      const declaration = {
        name: "refused_args_schedule",
        target: work,
        input: { label: "a" },
        pattern: SchedulePattern.interval(Duration.minutes(1)),
        timezone: "UTC",
        catchUp: 1,
        reason: "r",
      };

      const cases = (write: "create" | "change", kind: string): Parameters<typeof assertRefused>[0] => ({
        [`${write}, catchUp`]: [() => app.schedules[write]({ ...declaration, catchUp: 1.5 }), kind, "COUNT_OUT_OF_RANGE", "catchUp"],
        [`${write}, priority`]: [() => app.schedules[write]({ ...declaration, priority: Number.NaN }), kind, "COUNT_OUT_OF_RANGE", "priority"],
        [`${write}, retention`]: [
          () => app.schedules[write]({ ...declaration, retention: Retention.days(1.5) }),
          kind,
          "COUNT_OUT_OF_RANGE",
          "retention",
        ],
        [`${write}, timezone`]: [() => app.schedules[write]({ ...declaration, timezone: LONE }), kind, "TEXT_NOT_UTF8", "timezone"],
      });

      await assertRefused(cases("create", "SCHEDULE_NOT_CREATED"));
      await assertRefused(cases("change", "NOT_APPLIED"));
    });
  });

  test("refuses a send, a start and a signal-or-start: the priority, the retention, the delay and the deadline", async () => {
    await withRuntime(async ({ app }, url) => {
      const key = Once.forever("k");

      const signalOrStart = (options: { readonly priority?: number; readonly retention?: Retention; readonly delay?: Date }) =>
        app.signalOrStart(flow, { tag: "a" }, nudge, { note: "n" }, { key, dedupKey: "d", ...options });

      await assertRefused({
        "send, priority": [() => app.send(work, { label: "a" }, { priority: 2 ** 53 }), "NOT_SENT", "COUNT_OUT_OF_RANGE", "priority"],
        "send, deadline of the first attempt": [
          () => app.send(work, { label: "a" }, { deadline: Deadline.firstAttempt({ startBy: NO_TIME }) }),
          "NOT_SENT",
          "DUE_TIME_OVER_MAXIMUM",
          "deadline",
        ],
        "send, deadline of every attempt, in the year 9999": [
          () => app.send(work, { label: "a" }, { deadline: Deadline.everyAttempt({ startBy: new Date("9999-12-31T00:00:00Z") }) }),
          "NOT_SENT",
          "DUE_TIME_OVER_MAXIMUM",
          "deadline",
        ],
        "start, delay": [() => app.start(flow, { tag: "a" }, { delay: NO_TIME }), "NOT_STARTED", "DUE_TIME_OVER_MAXIMUM", "delay"],
        "signalOrStart, priority": [() => signalOrStart({ priority: 1.5 }), "NOT_SIGNALED_OR_STARTED", "COUNT_OUT_OF_RANGE", "priority"],
        "signalOrStart, retention": [
          () => signalOrStart({ retention: Retention.days(1.5) }),
          "NOT_SIGNALED_OR_STARTED",
          "COUNT_OUT_OF_RANGE",
          "retention",
        ],
        "signalOrStart, delay": [() => signalOrStart({ delay: NO_TIME }), "NOT_SIGNALED_OR_STARTED", "DUE_TIME_OVER_MAXIMUM", "delay"],
      });

      const pg = new Client({ connectionString: url });

      await pg.connect();

      try {
        const ended = await app.inTransaction(pg, async (tx) =>
          assertRefused({
            "tx.now.send, deadline": [
              () => tx.now.send(work, { label: "a" }, { deadline: Deadline.firstAttempt({ startBy: NO_TIME }) }),
              "NOT_SENT",
              "DUE_TIME_OVER_MAXIMUM",
              "deadline",
            ],
            "tx.afterCommit.signalOrStart, priority": [
              () => tx.afterCommit.signalOrStart(flow, { tag: "a" }, nudge, { note: "n" }, { key, priority: 1.5 }),
              "NOT_SIGNALED_OR_STARTED",
              "COUNT_OUT_OF_RANGE",
              "priority",
            ],
          }));

        assert.equal(ended.kind, "ROLLED_BACK");
      } finally {
        await pg.end();
      }
    });
  });

  test("refuses an input whose run limit key has a fraction, by the app and in a caller transaction", async () => {
    await withRuntime(async ({ app }, url) => {
      const refused = (call: () => Promise<unknown>, kind: string): readonly [() => Promise<unknown>, ...Expected] => [
        call,
        kind,
        "INPUT_REFUSED",
        "input",
      ];

      await assertRefused({
        send: refused(() => app.send(metered, { amount: 1.5 }), "NOT_SENT"),
        start: refused(() => app.start(meteredFlow, { amount: 1.5 }), "NOT_STARTED"),
      });

      const pg = new Client({ connectionString: url });

      await pg.connect();

      try {
        const ended = await app.inTransaction(pg, async (tx) =>
          assertRefused({
            "tx.now.send": refused(() => tx.now.send(metered, { amount: 1.5 }), "NOT_SENT"),
            "tx.afterCommit.start": refused(() => tx.afterCommit.start(meteredFlow, { amount: 1.5 }), "NOT_STARTED"),
          }));

        assert.equal(ended.kind, "ROLLED_BACK");
      } finally {
        await pg.end();
      }
    });
  });

  test("refuses a send, a start and a signal-or-start of a durable body, and the run goes on", async () => {
    await withRuntime(async (rt) => {
      const { run } = assertKind(await rt.app.start(sender, null), "STARTED");

      assertOk(await rt.runUntilIdle({ maxItems: 200 }));

      assert.deepEqual(assertKind(await rt.app.wait(run, { maxWait: Duration.seconds(5) }), "COMPLETED").value, [
        ["NOT_SENT", "COUNT_OUT_OF_RANGE", "priority"],
        ["NOT_SENT", "COUNT_OUT_OF_RANGE", "retention"],
        ["NOT_SENT", "DUE_TIME_OVER_MAXIMUM", "delay"],
        ["NOT_SENT", "DUE_TIME_OVER_MAXIMUM", "deadline"],
        ["NOT_SENT", "INPUT_REFUSED", "input"],
        ["NOT_STARTED", "COUNT_OUT_OF_RANGE", "priority"],
        ["NOT_STARTED", "INPUT_REFUSED", "input"],
        ["NOT_SIGNALED_OR_STARTED", "DUE_TIME_OVER_MAXIMUM", "delay"],
      ]);
    });
  });

  test("does not take a default for a cancel that names no scope or no running steps", async () => {
    await withRuntime(async ({ app }) => {
      const task = assertKind(await app.send(work, { label: "a" }), "SENT").run;
      const run = assertKind(await app.start(flow, { tag: "a" }), "STARTED").run;
      // The options of a program with no type check: `JSON.parse` gives them with no type.
      const noOption = JSON.parse('{"reason": "r"}');

      await assert.rejects(async () => app.cancel(task, noOption), { name: "HorsiesDefect", message: /must name its scope/ });
      await assert.rejects(async () => app.cancel(run, noOption), { name: "HorsiesDefect", message: /must name its runningSteps/ });
      assert.equal(assertKind(await app.state(task), "FOUND").value.state.kind, "OPEN");
      assert.equal(assertKind(await app.state(run), "FOUND").value.state.kind, "OPEN");
    });
  });

  test("refuses a time that is no valid Date, or that is past the times of the wire, in a list and in a fire", async () => {
    await withRuntime(async ({ app }) => {
      const pageSize = 10;
      const last = new Date(8_640_000_000_000_000);

      for (const time of [NO_TIME, last]) {
        const over = "DUE_TIME_OVER_MAXIMUM";

        await assertRefused({
          "schedules.fire": [() => app.schedules.fire("any", { fireTime: time, reason: "r" }), "NOT_FIRED", over, "fireTime"],
          "schedules.fires, from": [() => app.schedules.fires("any", { pageSize, from: time }), "NOT_READ", over, "from"],
          "schedules.fires, to": [() => app.schedules.fires("any", { pageSize, to: time }), "NOT_READ", over, "to"],
          "ops.listRuns": [() => app.ops.listRuns(RunFilter.openTaskRuns({ before: time }), { pageSize }), "NOT_READ", over, "filter"],
        });
      }
    });
  });

  test("refuses a text with a NUL character: a key, a name, a reason and a queue name", async () => {
    await withRuntime(async ({ app }) => {
      const run = assertKind(await app.start(flow, { tag: "a" }), "STARTED").run;
      const nul = "a\0b";

      await assertRefused({
        "send, key": [() => app.sendKeyed(work, { label: "a" }, { key: Once.forever(nul) }), "NOT_SENT", "TEXT_HAS_NUL", "key"],
        "send, queue": [() => app.send(work, { label: "a" }, { queue: Queue(nul, { priority: 1 }) }), "NOT_SENT", "TEXT_HAS_NUL", "queue"],
        pause: [() => app.pause(run, { reason: nul }), "NOT_APPLIED", "TEXT_HAS_NUL", "reason"],
        "queues.state": [() => app.queues.state(nul), "NOT_READ", "TEXT_HAS_NUL", "name"],
      });
    });
  });

  test("refuses the fire times of a pattern: the window and the limit", () => {
    const pattern = SchedulePattern.interval(Duration.minutes(1));
    const window = { timezone: "UTC", start: new Date(0), end: new Date(600_000), limit: 10 };

    const refusalOf = (options: Partial<typeof window>): readonly unknown[] => {
      const times = pattern.fireTimes({ ...window, ...options });

      return times.kind === "OK" ? ["OK", times.value.length] : [times.error.code, times.error.field];
    };

    assert.deepEqual(refusalOf({}), ["OK", 10]);
    assert.deepEqual(refusalOf({ start: NO_TIME }), ["DURATION_OUT_OF_RANGE", "start"]);
    assert.deepEqual(refusalOf({ end: NO_TIME }), ["DURATION_OUT_OF_RANGE", "end"]);
    assert.deepEqual(refusalOf({ limit: 2 ** 32 + 1 }), ["COUNT_OUT_OF_RANGE", "limit"]);
    assert.deepEqual(refusalOf({ limit: 0 }), ["COUNT_OUT_OF_RANGE", "limit"]);
    assert.deepEqual(refusalOf({ timezone: "No/Zone" }), ["TIME_ZONE_MISSING", "timezone"]);
    assert.deepEqual(refusalOf({ start: new Date(600_000), end: new Date(0) }), ["WINDOW_ENDS_BEFORE_START", "end"]);
  });
});
