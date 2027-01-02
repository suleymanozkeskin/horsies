import assert from "node:assert/strict";
import { describe, it } from "node:test";

import {
  AllOf,
  Cap,
  check,
  EveryAttempt,
  FirstAttempt,
  defineDatabaseStepTask,
  defineDurableFunction,
  defineError,
  defineGraph,
  definePublishedValue,
  defineSignal,
  defineTask,
  RunDeadline,
  SUPPORTED_EXECUTION_KINDS,
  Definitions,
  Duration,
  EndHook,
  EndRequest,
  h,
  Perennial,
  implement,
  ok,
  Once,
  Patch,
  PROCESS_LOSS_CODES,
  Queue,
  Retention,
  Retry,
  PlaceReuseDelay,
  RunLimit,
  Schedule,
  ScheduleSet,
  SchedulePattern,
} from "../../perennial/src/index.ts";
import type { GraphBody, GraphDefinition } from "../../perennial/src/index.ts";
import { makeWorkflowRunIdFromUuid } from "../../perennial/src/engine/ids.ts";

/** The latest time that a `Date` holds (ECMAScript: 100,000,000 days after 1970), in the year 275760. The core ends in the
 * year 262142. */
const LATEST_DATE_MILLISECONDS = 8.64e15;

const defaultQueue = Queue("default", { priority: 1 });
const slowQueue = Queue("slow", { priority: 5, cap: Cap.atMost(4) });
const NotFound = defineError("NOT_FOUND");
const Transient = defineError("UPSTREAM_BUSY", h.object({ retryAfterSec: h.int() }));

function makeBaseTask(name = "base_task") {
  const def = defineTask({
    name,
    input: h.object({ id: h.string() }),
      output: h.object({ done: h.bool() }),
      errors: [NotFound, Transient] as const,
    execution: "SHARED_ASYNC", cancelGrace: Duration.seconds(5), queue: defaultQueue,
    timeout: Duration.seconds(30),
    retry: Retry.fixed({
      maxAttempts: 3,
      delay: Duration.seconds(2),
      jitterPct: 10,
      on: [Transient, ...PROCESS_LOSS_CODES],
    }),
    retention: Retention.days(14),
  });

  const impl = implement(def, async () => ok({ done: true }));

  return { def, impl };
}

describe("definition constructors and SchedulePattern.fireTimes", () => {
  it("constructs Cap, Queue, Retention, execution words, Retry, FirstAttempt, EveryAttempt, Once, RunLimit, Signal, PublishedValue, EndRequest, Patch, and EndHook", () => {
    assert.ok(Object.isFrozen(Cap.UNLIMITED));
    const capped = Cap.atMost(10);

    assert.ok(Object.isFrozen(capped));

    assert.equal(defaultQueue.name, "default");
    assert.equal(slowQueue.name, "slow");

    assert.ok(Object.isFrozen(Retention.days(30)));
    assert.ok(Object.isFrozen(Retention.forever()));

    const execTasks = [
      defineTask({
        name: "exec_async",
        input: h.none(),
        output: h.none(),
        execution: "SHARED_ASYNC",
        cancelGrace: Duration.seconds(5),
        queue: defaultQueue,
        timeout: Duration.seconds(30),
      }),
      defineTask({
        name: "exec_thread",
        input: h.none(),
        output: h.none(),
        execution: "SHARED_THREAD",
        queue: defaultQueue,
        timeout: Duration.seconds(30),
      }),
      defineTask({
        name: "exec_isolated",
        input: h.none(),
        output: h.none(),
        execution: "ISOLATED",
        cancelGrace: Duration.seconds(10),
        onStopRequest: "KILL_AFTER_GRACE",
        queue: slowQueue,
        timeout: Duration.seconds(30),
      }),
    ];

    assert.deepEqual(
      execTasks.map((task) => task.kind),
      ["TASK", "TASK", "TASK"],
    );
    assert.deepEqual([...SUPPORTED_EXECUTION_KINDS].sort(), ["ISOLATED", "SHARED_ASYNC", "SHARED_THREAD"]);

    assert.ok(Object.isFrozen(Retry.none()));
    assert.ok(
      Object.isFrozen(
        Retry.fixed({ maxAttempts: 3, delay: Duration.seconds(1), on: ["TASK_TIMEOUT"] }),
      ),
    );
    assert.ok(
      Object.isFrozen(
        Retry.exponential({
          maxAttempts: 4,
          base: Duration.seconds(1),
          maxDelay: Duration.seconds(30),
          jitterPct: 20,
          on: [Transient, "TASK_TIMEOUT"],
        }),
      ),
    );

    const fixedDate = new Date("2026-09-01T00:00:00.000Z");

    assert.ok(Object.isFrozen(FirstAttempt(Duration.minutes(5))));
    assert.ok(Object.isFrozen(FirstAttempt(fixedDate)));
    assert.ok(Object.isFrozen(EveryAttempt(Duration.minutes(10))));
    assert.ok(Object.isFrozen(EveryAttempt(fixedDate)));

    assert.ok(Object.isFrozen(Once("order-1", { keep: Duration.hours(24) })));
    assert.ok(Object.isFrozen(Once.forever("order-2")));

    const limit = RunLimit("api_limit", {
      initialMaxOpen: 5,
      whenFull: "WAIT",
      placeReuseDelay: PlaceReuseDelay.fromTake(Duration.seconds(1)),
    });

    assert.equal(limit.name, "api_limit");

    const keyed = limit.perKey({ field: "tenant" });

    const perCreator = limit.perCreatingRun();

    assert.equal(keyed.limit.name, "api_limit");
    assert.equal(perCreator.limit.name, "api_limit");

    const pub = definePublishedValue({ name: "status_pct", value: h.int() });

    assert.equal(pub.name, "status_pct");

    const sigNoReply = defineSignal({
      name: "cancel_note",
      payload: h.object({ reason: h.string() }),
      bufferLimit: 4,
    });

    const sigWithKey = defineSignal({
      name: "paid",
      payload: h.object({ amount: h.int() }),
      bufferLimit: 4,
      matchKey: "REQUIRED",
    });

    const sigWithReply = defineSignal({
      name: "approve",
      payload: h.object({ approver: h.string() }),
      reply: h.object({ accepted: h.bool() }),
      bufferLimit: 2,
    });

    assert.equal(sigNoReply.name, "cancel_note");
    assert.equal(sigWithReply.name, "approve");
    assert.ok(Object.isFrozen(sigNoReply.arrival()));
    assert.equal(sigNoReply.matchKey, "NOT_TAKEN");
    assert.equal(sigWithKey.matchKey, "REQUIRED");
    assert.ok(Object.isFrozen(sigWithKey.arrival({ matchKey: "mk-1" })));
    assert.ok(Object.isFrozen(EndRequest.arrival()));

    const patch = Patch("v2_branch");

    assert.equal(patch.name, "v2_branch");

    const { def: baseTask } = makeBaseTask("hook_base");

    const hookTarget = defineTask({
      name: "hook_target",
      input: h.stepEndHookInput(baseTask), output: h.none(),
      execution: "SHARED_ASYNC", cancelGrace: Duration.seconds(5), queue: defaultQueue,
      timeout: Duration.seconds(10),
      retry: Retry.none(),
      retention: Retention.days(7),
    });

    const hookWfTarget = defineDurableFunction({
      name: "hook_wf_target",
      version: 1,
      input: h.stepEndHookInput(baseTask), output: h.none(),
      execution: "SHARED_ASYNC", queue: defaultQueue,
      deadline: RunDeadline.after(Duration.minutes(5)),
      retention: Retention.days(7),
    });

    assert.ok(Object.isFrozen(EndHook.task(hookTarget, { startWithin: Duration.minutes(1) })));
    assert.ok(Object.isFrozen(EndHook.workflow(hookWfTarget)));
  });

  it("constructs defineTask, defineDatabaseStepTask, defineDurableFunction, defineGraph, implement, Schedule, and Definitions", () => {
    const { def: taskDef, impl: taskImpl } = makeBaseTask("work_task");

    const dbStepDef = defineDatabaseStepTask({
      name: "write_audit",
      input: h.object({ id: h.string() }), output: h.none(),
      timeout: Duration.seconds(5),
    });

    const dbStepImpl = implement(dbStepDef, async () => ok(null));

    const durableDef = defineDurableFunction({
      name: "order_flow",
      version: 1,
      input: h.object({ id: h.string() }), output: h.object({ done: h.bool() }),
      execution: "SHARED_ASYNC", queue: defaultQueue,
      deadline: RunDeadline.after(Duration.minutes(10)),
      retention: Retention.days(7),
      otherTargets: [taskDef],
    });

    const durableImpl = implement(durableDef, async () => ok({ done: true }));

    const graphDef = defineGraph({
      name: "order_graph",
      version: 1,
      input: h.object({ id: h.string() }), output: h.object({ done: h.bool() }),
      execution: "SHARED_ASYNC", queue: defaultQueue,
      deadline: RunDeadline.after(Duration.minutes(10)),
      retention: Retention.days(7),
      otherTargets: [taskDef],
    });

    const graphImpl = implement(graphDef, {
      checkInputs: [{ id: "check-1" }],
      build(g, input) {
        const step = g.task("run", taskDef, { id: input.id });

        return g.end({ output: step, completesWhen: AllOf([step]) });
      },
    });

    const taskSchedule = Schedule({
      name: "hourly_task",
      target: taskDef,
      input: { id: "sched-1" },
      pattern: SchedulePattern.hourly({ minute: 15, second: 0 }),
      timezone: "UTC",
      catchUp: 1,
      startWithin: Duration.minutes(5),
      priority: 2,
    });

    const wfSchedule = Schedule({
      name: "daily_wf",
      target: durableDef,
      input: { id: "sched-2" },
      pattern: SchedulePattern.daily({ hour: 8, minute: 30 }),
      timezone: "America/New_York",
      catchUp: 0,
      retention: Retention.days(30),
    });

    assert.equal(taskDef.kind, "TASK");
    assert.equal(dbStepDef.kind, "DATABASE_STEP_TASK");
    assert.equal(durableDef.kind, "DURABLE_FUNCTION");
    assert.equal(graphDef.kind, "GRAPH");
    assert.equal(taskImpl.name, "work_task");
    assert.equal(dbStepImpl.name, "write_audit");
    assert.equal(durableImpl.name, "order_flow");
    assert.equal(durableImpl.version, 1);
    assert.equal(graphImpl.name, "order_graph");
    assert.equal(taskSchedule.name, "hourly_task");
    assert.equal(wfSchedule.name, "daily_wf");

    const bundle = Definitions({
      tasks: [taskImpl, dbStepImpl],
      workflows: [durableImpl, graphImpl],
      schedules: ScheduleSet({ name: "test", schedules: [taskSchedule, wfSchedule] }),
    });

    assert.ok(Object.isFrozen(bundle));
  });

  it("computes valid SchedulePattern.fireTimes for interval, hourly, daily, weekly, monthly, and cron", () => {
    const start = new Date("2026-06-01T00:00:00.000Z");
    const end = new Date("2026-06-15T00:00:00.000Z");

    const intervalRes = SchedulePattern.interval(Duration.hours(6)).fireTimes({
      timezone: "UTC",
      start,
      end: new Date("2026-06-02T00:00:00.000Z"),
      limit: 10,
    });

    assert.equal(intervalRes.kind, "OK");
    assert.equal(intervalRes.value.length, 4);

    const hourlyRes = SchedulePattern.hourly({ minute: 30 }).fireTimes({
      timezone: "UTC",
      start,
      end: new Date("2026-06-01T03:00:00.000Z"),
      limit: 10,
    });

    assert.equal(hourlyRes.kind, "OK");
    assert.equal(hourlyRes.value.length, 3);
    assert.equal(hourlyRes.value[0]?.toDate().toISOString(), "2026-06-01T00:30:00.000Z");

    const dailyRes = SchedulePattern.daily({ hour: 9, minute: 0 }).fireTimes({
      timezone: "UTC",
      start,
      end: new Date("2026-06-04T00:00:00.000Z"),
      limit: 10,
    });

    assert.equal(dailyRes.kind, "OK");
    assert.equal(dailyRes.value.length, 3);

    const weeklyRes = SchedulePattern.weekly({
      days: ["MONDAY", "WEDNESDAY"],
      hour: 10,
      minute: 0,
    }).fireTimes({
      timezone: "UTC",
      start,
      end,
      limit: 10,
    });

    assert.equal(weeklyRes.kind, "OK");
    assert.equal(weeklyRes.value.length, 4);

    const monthlyRes = SchedulePattern.monthly({ day: 5, hour: 12, minute: 0 }).fireTimes({
      timezone: "UTC",
      start,
      end: new Date("2026-09-01T00:00:00.000Z"),
      limit: 10,
    });

    assert.equal(monthlyRes.kind, "OK");
    assert.equal(monthlyRes.value.length, 3);

    const cronRes = SchedulePattern.cron("0 */12 * * *").fireTimes({
      timezone: "UTC",
      start,
      end: new Date("2026-06-02T00:00:00.000Z"),
      limit: 10,
    });

    assert.equal(cronRes.kind, "OK");
    assert.equal(cronRes.value.length, 2);
  });

  it("refuses bad timezone, bad cron, end < start, and out-of-range limit in fireTimes", () => {
    const start = new Date("2026-06-01T00:00:00.000Z");
    const end = new Date("2026-06-02T00:00:00.000Z");

    const badTz = SchedulePattern.daily({ hour: 9, minute: 0 }).fireTimes({
      timezone: "Mars/Olympus_Mons",
      start,
      end,
      limit: 5,
    });

    assert.equal(badTz.kind, "ERR");
    assert.equal(badTz.error.kind, "INVALID_CALL");

    const badCron = SchedulePattern.cron("not a valid cron").fireTimes({
      timezone: "UTC",
      start,
      end,
      limit: 5,
    });

    assert.equal(badCron.kind, "ERR");
    assert.equal(badCron.error.kind, "INVALID_CALL");
    assert.equal(badCron.error.code, "TEXT_FORM_MALFORMED");

    const invertedRange = SchedulePattern.hourly({ minute: 0 }).fireTimes({
      timezone: "UTC",
      start: end,
      end: start,
      limit: 5,
    });

    assert.equal(invertedRange.kind, "ERR");
    assert.equal(invertedRange.error.kind, "INVALID_CALL");
    assert.equal(invertedRange.error.code, "WINDOW_ENDS_BEFORE_START");

    const zeroLimit = SchedulePattern.hourly({ minute: 0 }).fireTimes({
      timezone: "UTC",
      start,
      end,
      limit: 0,
    });

    assert.equal(zeroLimit.kind, "ERR");
    assert.equal(zeroLimit.error.kind, "INVALID_CALL");
    assert.equal(zeroLimit.error.code, "COUNT_OUT_OF_RANGE");
  });

  for (const argument of ["start", "end"] as const) {
    it(`names ${argument} as the refused argument of fireTimes when it is past the last year of the core`, () => {
      const refused = SchedulePattern.daily({ hour: 9, minute: 0 }).fireTimes({
        timezone: "UTC",
        start: new Date("2026-06-01T00:00:00.000Z"),
        end: new Date("2026-06-02T00:00:00.000Z"),
        limit: 5,
        [argument]: new Date(LATEST_DATE_MILLISECONDS),
      });

      assert.equal(refused.kind, "ERR");
      assert.equal(refused.error.code, "DURATION_OUT_OF_RANGE");
      assert.equal(refused.error.field, argument);
    });
  }

  for (const [what, pattern] of [
    ["a daily time at half past nine as a number", SchedulePattern.daily({ hour: 9.5, minute: 0 })],
    ["a minute with a part", SchedulePattern.weekly({ days: ["MONDAY"], hour: 9, minute: 30.25 })],
    ["an hour that is no number", SchedulePattern.monthly({ day: 1, hour: Number.NaN, minute: 0 })],
    ["an interval below zero", SchedulePattern.interval(Duration.seconds(-5))],
  ] as const) {
    it(`refuses ${what}: the pattern holds the number as given`, () => {
      const times = pattern.fireTimes({
        timezone: "UTC",
        start: new Date("2026-06-01T00:00:00.000Z"),
        end: new Date("2026-06-08T00:00:00.000Z"),
        limit: 5,
      });

      assert.ok(times.kind === "ERR", "the pattern was accepted");
      assert.equal(times.error.code, "TEXT_FORM_MALFORMED");
    });
  }

  it("says that an interval below zero has a sign", () => {
    const times = SchedulePattern.interval(Duration.seconds(-5)).fireTimes({
      timezone: "UTC",
      start: new Date("2026-06-01T00:00:00.000Z"),
      end: new Date("2026-06-02T00:00:00.000Z"),
      limit: 5,
    });

    assert.ok(times.kind === "ERR");
    assert.match(times.error.detail, /'-PT5S' has a sign/u);
  });
});

describe("check(definitions) static verification", () => {
  it("passes on a complete valid bundle of tasks, db step, durable function, graph, hooks, and schedules", () => {
    const progress = definePublishedValue({ name: "progress", value: h.int() });

    const sig = defineSignal({
      name: "approved",
      payload: h.object({ by: h.string() }),
      bufferLimit: 4,
    });

    const limit = RunLimit("tenant_cap", { initialMaxOpen: 5, whenFull: "WAIT" });

    const workerTask = defineTask({
      name: "process_order",
      input: h.object({ tenantId: h.string(), orderId: h.string() }),
        output: h.object({ ok: h.bool() }),
        errors: [Transient] as const,
      execution: "SHARED_ASYNC", cancelGrace: Duration.seconds(5), queue: defaultQueue,
      timeout: Duration.seconds(30),
      retry: Retry.exponential({
        maxAttempts: 3,
        base: Duration.seconds(1),
        maxDelay: Duration.seconds(10),
        jitterPct: 15,
        on: [Transient, ...PROCESS_LOSS_CODES],
      }),
      retention: Retention.days(7),
      published: [progress],
      runLimit: limit.perKey({ field: "tenantId" }),
    });

    const dbStep = defineDatabaseStepTask({
      name: "record_ledger",
      input: h.object({ orderId: h.string() }), output: h.none(),
      timeout: Duration.seconds(5),
    });

    const hookTask = defineTask({
      name: "on_wf_end",
      input: h.object({ orderId: h.string() }), output: h.none(),
      execution: "SHARED_ASYNC", cancelGrace: Duration.seconds(5), queue: defaultQueue,
      timeout: Duration.seconds(10),
      retry: Retry.none(),
      retention: Retention.days(7),
    });

    const durableWf = defineDurableFunction({
      name: "checkout_durable",
      version: 1,
      input: h.object({ tenantId: h.string(), orderId: h.string() }),
        output: h.object({ ok: h.bool() }),
      execution: "SHARED_ASYNC", queue: defaultQueue,
      deadline: RunDeadline.after(Duration.minutes(10)),
      retention: Retention.days(7),
      signals: [sig],
      published: [progress],
      patches: [Patch("use_v2")],
      otherTargets: [workerTask],
    });

    const graphWf = defineGraph({
      name: "checkout_graph",
      version: 1,
      input: h.object({ tenantId: h.string(), orderId: h.string() }),
        output: h.object({ ok: h.bool() }),
      execution: "SHARED_ASYNC", queue: defaultQueue,
      deadline: RunDeadline.after(Duration.minutes(10)),
      retention: Retention.days(7),
      otherTargets: [workerTask],
    });

    const defs = Definitions({
      tasks: [
        implement(workerTask, async () => ok({ ok: true })),
        implement(dbStep, async () => ok(null)),
        implement(hookTask, async () => ok(null)),
      ],
      workflows: [
        implement(durableWf, async () => ok({ ok: true })),
        implement(graphWf, {
          checkInputs: [{ tenantId: "t1", orderId: "o1" }],
          build(g, input) {
            const s1 = g.task("s1", workerTask, input);

            return g.end({ output: s1, completesWhen: AllOf([s1]) });
          },
        }),
      ],
      schedules: ScheduleSet({ name: "test", schedules: [
        Schedule({
          name: "nightly_checkout",
          target: graphWf,
          input: { tenantId: "t1", orderId: "nightly" },
          pattern: SchedulePattern.daily({ hour: 2, minute: 0 }),
          timezone: "UTC",
          catchUp: 1,
        }),
      ] }),
    });

    const res = check(defs);

    assert.equal(res.kind, "OK", res.kind === "OK" ? "" : JSON.stringify(res.error.problems));
    assert.ok(res.value.definitions > 0);
    assert.equal(res.value.buildersRun, 1);
  });

  it("reports TASK_NAME_REPEATED when two tasks share the same name", () => {
    const t1 = makeBaseTask("dup_task");
    const t2 = makeBaseTask("dup_task");
    const res = check(Definitions({ tasks: [t1.impl, t2.impl] }));

    assert.equal(res.kind, "ERR");
    assert.ok(res.error.problems.some((p) => p.code === "TASK_NAME_REPEATED"));
  });

  it("reports WORKFLOW_VERSION_LISTED_TWICE when the same workflow version is listed twice", () => {
    const wf1 = defineDurableFunction({
      name: "dup_wf",
      version: 1,
      input: h.none(), output: h.none(),
      execution: "SHARED_ASYNC", queue: defaultQueue,
      deadline: RunDeadline.after(Duration.minutes(5)),
      retention: Retention.days(7),
    });

    const wf2 = defineDurableFunction({
      name: "dup_wf",
      version: 1,
      input: h.none(), output: h.none(),
      execution: "SHARED_ASYNC", queue: defaultQueue,
      deadline: RunDeadline.after(Duration.minutes(5)),
      retention: Retention.days(7),
    });

    const res = check(
      Definitions({
        workflows: [
          implement(wf1, async () => ok(null)),
          implement(wf2, async () => ok(null)),
        ],
      }),
    );

    assert.equal(res.kind, "ERR");
    assert.ok(res.error.problems.some((p) => p.code === "WORKFLOW_VERSION_LISTED_TWICE"));
  });

  it("reports NAME_INVALID for an empty or over-long task identifier name", () => {
    const emptyName = makeBaseTask("");
    const resEmpty = check(Definitions({ tasks: [emptyName.impl] }));

    assert.equal(resEmpty.kind, "ERR");
    assert.ok(resEmpty.error.problems.some((p) => p.code === "NAME_INVALID"));

    const tooLongName = makeBaseTask("x".repeat(300));
    const resLong = check(Definitions({ tasks: [tooLongName.impl] }));

    assert.equal(resLong.kind, "ERR");
    assert.ok(resLong.error.problems.some((p) => p.code === "NAME_INVALID"));
  });

  it("reports TEXT_NOT_UTF8 for a definition name with a lone surrogate and does not ask the core", () => {
    const badTask = makeBaseTask("bad\ud800task");
    const taskRes = check(Definitions({ tasks: [badTask.impl] }));

    assert.equal(taskRes.kind, "ERR");
    assert.ok(taskRes.error.problems.some((p) => p.code === "TEXT_NOT_UTF8" && p.subject.text === "task name" && p.detail.includes("lone surrogate")));

    const badQueue = Queue("bad\ud800queue", { priority: 1 });

    const badQueueTask = defineTask({
      name: "queue_user",
      input: h.none(),
      output: h.none(),
      execution: "SHARED_ASYNC",
      cancelGrace: Duration.seconds(5),
      queue: badQueue,
      timeout: Duration.seconds(5),
      retry: Retry.none(),
      retention: Retention.days(1),
    });

    const queueRes = check(Definitions({ tasks: [implement(badQueueTask, async () => ok(null))] }));

    assert.equal(queueRes.kind, "ERR");
    assert.ok(queueRes.error.problems.some((p) => p.code === "TEXT_NOT_UTF8" && p.subject.text === "queue name"));

    const badWorkflow = defineDurableFunction({
      name: "bad\ud800workflow",
      version: 1,
      input: h.none(),
      output: h.none(),
      execution: "SHARED_ASYNC",
      queue: defaultQueue,
      deadline: RunDeadline.after(Duration.minutes(1)),
      retention: Retention.days(1),
    });

    const workflowRes = check(Definitions({ workflows: [implement(badWorkflow, async () => ok(null))] }));

    assert.equal(workflowRes.kind, "ERR");
    assert.ok(workflowRes.error.problems.some((p) => p.code === "TEXT_NOT_UTF8" && p.subject.text === "workflow name"));

    const scheduleTarget = makeBaseTask("schedule_target");

    const badSchedule = Schedule({
      name: "bad\ud800schedule",
      target: scheduleTarget.def,
      input: { id: "1" },
      pattern: SchedulePattern.daily({ hour: 1, minute: 0 }),
      timezone: "UTC",
      catchUp: 1,
    });

    const scheduleRes = check(Definitions({ tasks: [scheduleTarget.impl], schedules: ScheduleSet({ name: "test", schedules: [badSchedule] }) }));

    assert.equal(scheduleRes.kind, "ERR");
    assert.ok(scheduleRes.error.problems.some((p) => p.code === "TEXT_NOT_UTF8" && p.subject.text === "schedule name"));

    const created = Perennial.create(Definitions({ tasks: [badTask.impl] }), {
      database: { url: "postgresql://postgres@127.0.0.1:55433/postgres" },
    });

    assert.equal(created.kind, "ERR");
    assert.ok(created.error.problems.some((p) => p.code === "TEXT_NOT_UTF8" && p.subject.text === "task name"));
  });

  it("reports DURATION_NOT_ABOVE_ZERO for a non-positive workflow deadline or run-limit placeReuseDelay", () => {
    const zeroDeadlineWf = defineDurableFunction({
      name: "zero_deadline_wf",
      version: 1,
      input: h.none(), output: h.none(),
      execution: "SHARED_ASYNC", queue: defaultQueue,
      deadline: RunDeadline.after(Duration.milliseconds(0)),
      retention: Retention.days(7),
    });

    const resWf = check(
      Definitions({ workflows: [implement(zeroDeadlineWf, async () => ok(null))] }),
    );

    assert.equal(resWf.kind, "ERR");
    assert.ok(resWf.error.problems.some((p) => p.code === "DURATION_NOT_ABOVE_ZERO"));

    const zeroReuseLimit = RunLimit("zero_reuse_limit", {
      initialMaxOpen: 2,
      whenFull: "REFUSE",
      placeReuseDelay: PlaceReuseDelay.fromTake(Duration.milliseconds(0)),
    });

    const limitedTask = defineTask({
      name: "zero_reuse_task",
      input: h.none(), output: h.none(),
      execution: "SHARED_ASYNC", cancelGrace: Duration.seconds(5), queue: defaultQueue,
      timeout: Duration.seconds(10),
      retry: Retry.none(),
      retention: Retention.days(7),
      runLimit: zeroReuseLimit,
    });

    const resLimit = check(Definitions({ tasks: [implement(limitedTask, async () => ok(null))] }));

    assert.equal(resLimit.kind, "ERR");
    assert.ok(resLimit.error.problems.some((p) => p.code === "DURATION_NOT_ABOVE_ZERO"));
  });

  it("reports RETRY_POLICY_HAS_NO_CODES for a retry policy with empty on list", () => {
    const badRetry = defineTask({
      name: "empty_retry_codes",
      input: h.none(), output: h.none(),
      execution: "SHARED_ASYNC", cancelGrace: Duration.seconds(5), queue: defaultQueue,
      timeout: Duration.seconds(10),
      retry: Retry.fixed({ maxAttempts: 3, delay: Duration.seconds(1), on: [] }),
      retention: Retention.days(7),
    });

    const res = check(Definitions({ tasks: [implement(badRetry, async () => ok(null))] }));

    assert.equal(res.kind, "ERR");
    assert.ok(res.error.problems.some((p) => p.code === "RETRY_POLICY_HAS_NO_CODES"));
  });

  it("reports VALUE_OUT_OF_BOUND for invalid runLimit initialMaxOpen, signal bufferLimit, and schedule catchUp", () => {
    const zeroLimit = RunLimit("zero_max_open", { initialMaxOpen: 0, whenFull: "REFUSE" });

    const badLimitTask = defineTask({
      name: "bad_limit_task",
      input: h.none(), output: h.none(),
      execution: "SHARED_ASYNC", cancelGrace: Duration.seconds(5), queue: defaultQueue,
      timeout: Duration.seconds(10),
      retry: Retry.none(),
      retention: Retention.days(7),
      runLimit: zeroLimit,
    });

    const resLimit = check(Definitions({ tasks: [implement(badLimitTask, async () => ok(null))] }));

    assert.equal(resLimit.kind, "ERR");
    assert.ok(resLimit.error.problems.some((p) => p.code === "VALUE_OUT_OF_BOUND"));

    const { def, impl } = makeBaseTask("zero_catchup_target");

    const badCatchUp = Schedule({
      name: "zero_catchup_sched",
      target: def,
      input: { id: "1" },
      pattern: SchedulePattern.hourly({ minute: 0 }),
      timezone: "UTC",
      catchUp: 0,
    });

    const resCatchUp = check(Definitions({ tasks: [impl], schedules: ScheduleSet({ name: "test", schedules: [badCatchUp] }) }));

    assert.equal(resCatchUp.kind, "ERR");
    assert.ok(resCatchUp.error.problems.some((p) => p.code === "VALUE_OUT_OF_BOUND"));
  });

  it("reports RETRY_CODE_NOT_DECLARED_BY_TASK when retrying an undeclared error", () => {
    const UndeclaredErr = defineError("UNDECLARED_ERR");

    const taskDef = defineTask({
      name: "undeclared_retry_err",
      input: h.none(), output: h.none(), errors: [NotFound] as const,
      execution: "SHARED_ASYNC", cancelGrace: Duration.seconds(5), queue: defaultQueue,
      timeout: Duration.seconds(10),
      // SAFETY: intentionally passing an undeclared error to exercise static check.
      retry: Retry.fixed({
        maxAttempts: 2,
        delay: Duration.seconds(1),
        on: [UndeclaredErr] as unknown as readonly (typeof NotFound)[],
      }),
      retention: Retention.days(7),
    });

    const res = check(Definitions({ tasks: [implement(taskDef, async () => ok(null))] }));

    assert.equal(res.kind, "ERR");
    assert.ok(res.error.problems.some((p) => p.code === "RETRY_CODE_NOT_DECLARED_BY_TASK"));
  });

  it("rejects an invalid schedule cron expression, a fractional interval and an unknown schedule time zone", () => {
    const { def, impl } = makeBaseTask("sched_target");

    const badCron = Schedule({
      name: "bad_cron_sched",
      target: def,
      input: { id: "x" },
      pattern: SchedulePattern.cron("invalid cron expr"),
      timezone: "UTC",
      catchUp: 1,
    });

    const resCron = check(Definitions({ tasks: [impl], schedules: ScheduleSet({ name: "test", schedules: [badCron] }) }));

    assert.equal(resCron.kind, "ERR");
    assert.deepEqual(
      resCron.error.problems.map((p) => [p.code, p.subject.text]),
      [["CRON_EXPRESSION_MALFORMED", "schedule bad_cron_sched"]],
    );

    const badInterval = Schedule({
      name: "bad_interval_sched",
      target: def,
      input: { id: "x" },
      pattern: SchedulePattern.interval(Duration.milliseconds(500)),
      timezone: "UTC",
      catchUp: 1,
    });

    const resInterval = check(Definitions({ tasks: [impl], schedules: ScheduleSet({ name: "test", schedules: [badInterval] }) }));

    assert.equal(resInterval.kind, "ERR");
    assert.ok(resInterval.error.problems.some((p) => p.code === "DURATION_NOT_WHOLE_SECONDS" && p.subject.text === "schedule bad_interval_sched"));

    const emptyTz = Schedule({
      name: "empty_tz_sched",
      target: def,
      input: { id: "x" },
      pattern: SchedulePattern.daily({ hour: 1, minute: 0 }),
      timezone: "",
      catchUp: 1,
    });

    const resTz = check(Definitions({ tasks: [impl], schedules: ScheduleSet({ name: "test", schedules: [emptyTz] }) }));

    assert.equal(resTz.kind, "ERR");
    assert.deepEqual(
      resTz.error.problems.map((p) => [p.code, p.subject.text]),
      [["TIME_ZONE_UNKNOWN", "schedule empty_tz_sched"]],
    );

    const unknownTz = Schedule({
      name: "unknown_tz_sched",
      target: def,
      input: { id: "x" },
      pattern: SchedulePattern.daily({ hour: 1, minute: 0 }),
      timezone: "Mars/Olympus_Mons",
      catchUp: 1,
    });

    const resUnknownTz = check(Definitions({ tasks: [impl], schedules: ScheduleSet({ name: "test", schedules: [unknownTz] }) }));

    assert.equal(resUnknownTz.kind, "ERR");
    assert.ok(resUnknownTz.error.problems.some((p) => p.code === "TIME_ZONE_UNKNOWN" && p.subject.text === "schedule unknown_tz_sched"));
  });

  it("reports GRAPH_BUILDER_RAISED_ON_CHECK_INPUT when graph build throws on checkInputs", () => {
    const { def: taskDef, impl: taskImpl } = makeBaseTask("graph_step");

    const badGraph = defineGraph({
      name: "throwing_graph",
      version: 1,
      input: h.object({ id: h.string() }), output: h.object({ done: h.bool() }),
      execution: "SHARED_ASYNC", queue: defaultQueue,
      deadline: RunDeadline.after(Duration.minutes(5)),
      retention: Retention.days(7),
    });

    const res = check(
      Definitions({
        tasks: [taskImpl],
        workflows: [
          implement(badGraph, {
            checkInputs: [{ id: "boom" }],
            build() {
              throw new Error("builder exploded on checkInput");
            },
          }),
        ],
      }),
    );

    assert.equal(res.kind, "ERR");
    assert.ok(res.error.problems.some((p) => p.code === "GRAPH_BUILDER_RAISED_ON_CHECK_INPUT"));
    assert.deepEqual(
      res.error.problems.filter((p) => p.code === "GRAPH_BUILDER_RAISED_ON_CHECK_INPUT").map((p) => p.subject.text),
      ["workflow throwing_graph version 1 check input 0"],
    );
    void taskDef;
  });

  it("reports GRAPH_BUILDER_RAISED_ON_CHECK_INPUT when the build throws a value with no readable text", () => {
    const { impl: taskImpl } = makeBaseTask("graph_step_no_text");

    const badGraph = defineGraph({
      name: "throwing_no_text",
      version: 1,
      input: h.object({ id: h.string() }), output: h.object({ done: h.bool() }),
      execution: "SHARED_ASYNC", queue: defaultQueue,
      deadline: RunDeadline.after(Duration.minutes(5)),
      retention: Retention.days(7),
    });

    const res = check(
      Definitions({
        tasks: [taskImpl],
        workflows: [
          implement(badGraph, {
            checkInputs: [{ id: "boom" }],
            build() {
              throw Object.create(null); // oxlint-disable-line no-throw-literal -- the test throws a value that has no text
            },
          }),
        ],
      }),
    );

    assert.equal(res.kind, "ERR");
    assert.deepEqual(
      res.error.problems.filter((p) => p.code === "GRAPH_BUILDER_RAISED_ON_CHECK_INPUT").map((p) => p.detail),
      ["a thrown value with no readable text"],
    );
  });

  it("reports GRAPH_CHECK_INPUT_DOES_NOT_ENCODE, not a builder error, when a checkInput does not encode", () => {
    const { impl: taskImpl } = makeBaseTask("graph_step_encode");

    const graph = defineGraph({
      name: "unencodable_graph",
      version: 1,
      input: h.object({ id: h.string() }), output: h.object({ done: h.bool() }),
      execution: "SHARED_ASYNC", queue: defaultQueue,
      deadline: RunDeadline.after(Duration.minutes(5)),
      retention: Retention.days(7),
    });

    const res = check(
      Definitions({
        tasks: [taskImpl],
        workflows: [
          implement(graph, {
            // SAFETY: the test gives an input that does not fit the schema, to reach the encode refusal.
            checkInputs: [{ id: 5 } as unknown as { id: string }],
            build() {
              throw new Error("the builder is not reached");
            },
          }),
        ],
      }),
    );

    assert.equal(res.kind, "ERR");
    assert.deepEqual(
      res.error.problems.map((p) => [p.code, p.subject.text]),
      [["GRAPH_CHECK_INPUT_DOES_NOT_ENCODE", "workflow unencodable_graph version 1 check input 0"]],
    );
  });

  describe("a graph that an end hook starts", () => {
    const signature = { input: h.object({ id: h.string() }), output: h.object({ done: h.bool() }) };

    const common = {
      version: 1,
      execution: "SHARED_ASYNC",
      queue: defaultQueue,
      deadline: RunDeadline.after(Duration.minutes(5)),
      retention: Retention.days(7),
    } as const;

    const charge = defineTask({
      ...signature,
      name: "charge",
      execution: "SHARED_ASYNC",
      queue: defaultQueue,
      timeout: Duration.seconds(30),
      retention: Retention.days(14),
    });

    const chargeImpl = implement(charge, async () => ok({ done: true }));
    const afterRun = defineGraph({ ...common, name: "after_run", input: h.runEndHookInput(signature), output: signature.output });
    const flow = defineDurableFunction({ ...common, ...signature, name: "hooked_flow", endHooks: [EndHook.workflow(afterRun)] });
    const flowImpl = implement(flow, async () => ok({ done: true }));

    /** How a run or a step ended, as a sample for a check input. */
    const ended = { input: { id: "o1" }, end: { kind: "COMPLETED", value: { done: true } }, endKind: "COMPLETED" } as const;
    const runId = () => makeWorkflowRunIdFromUuid("0192f6b0-0000-7000-8000-000000000001");

    it("is built on its check input, for the end of a run and for the end of a step", () => {
      const afterStep = defineGraph({ ...common, name: "after_step", input: h.stepEndHookInput(charge), output: signature.output });
      const steps = defineGraph({ ...common, ...signature, name: "hooked_steps" });

      const res = check(
        Definitions({
          tasks: [chargeImpl],
          workflows: [
            flowImpl,
            implement(steps, {
              checkInputs: [{ id: "o1" }],
              build(g, input) {
                const node = g.task("charge", charge, input, { endHooks: [EndHook.workflow(afterStep)] });

                return g.end({ output: node, completesWhen: AllOf([node]) });
              },
            }),
            implement(afterRun, {
              checkInputs: [{ run: flow.ref(runId()), ...ended }],
              build(g, hook) {
                const node = g.task("charge", charge, hook.input);

                return g.end({ output: node, completesWhen: AllOf([node]) });
              },
            }),
            implement(afterStep, {
              checkInputs: [{ runId: runId(), step: 1, ...ended }],
              build(g, hook) {
                const node = g.task("charge", charge, hook.input);

                return g.end({ output: node, completesWhen: AllOf([node]) });
              },
            }),
          ],
        }),
      );

      assert.equal(res.kind, "OK", res.kind === "OK" ? "" : JSON.stringify(res.error.problems));
      assert.equal(res.value.buildersRun, 3);
    });

    it("is followed to its child graphs: CHILD_NESTING_CANNOT_END names its check input", () => {
      type Single = GraphDefinition<{ readonly id: string }, { readonly done: boolean }>;

      const left: Single = defineGraph({ ...common, ...signature, name: "left" });
      const right: Single = defineGraph({ ...common, ...signature, name: "right" });

      // Each one ends for its own check input. For another id it starts the other one with the same id.
      const leftBody: GraphBody<{ readonly id: string }, { readonly done: boolean }> = {
        checkInputs: [{ id: "ends" }],
        build(g, input) {
          const node = input.id === "ends" ? g.task("charge", charge, input) : g.child("other", right, input);

          return g.end({ output: node, completesWhen: AllOf([node]) });
        },
      };

      const rightBody: GraphBody<{ readonly id: string }, { readonly done: boolean }> = {
        checkInputs: [{ id: "ends" }],
        build(g, input) {
          const node = input.id === "ends" ? g.task("charge", charge, input) : g.child("other", left, input);

          return g.end({ output: node, completesWhen: AllOf([node]) });
        },
      };

      const res = check(
        Definitions({
          tasks: [chargeImpl],
          workflows: [
            flowImpl,
            implement(left, leftBody),
            implement(right, rightBody),
            implement(afterRun, {
              checkInputs: [{ run: flow.ref(runId()), ...ended }],
              build(g, hook) {
                const node = g.child("left", left, hook.input);

                return g.end({ output: node, completesWhen: AllOf([node]) });
              },
            }),
          ],
        }),
      );

      assert.equal(res.kind, "ERR");
      assert.deepEqual(
        res.error.problems.map((problem) => [problem.code, problem.subject.text]),
        [["CHILD_NESTING_CANNOT_END", "workflow after_run version 1 check input 0"]],
      );
    });
  });

  it("reports RUN_LIMIT_WAIT_CYCLE when a workflow waits on a task sharing the same WAIT run limit", () => {
    const sharedLimit = RunLimit("shared_wait_limit", { initialMaxOpen: 2, whenFull: "WAIT" });

    const limitedTask = defineTask({
      name: "limited_task",
      input: h.none(), output: h.none(),
      execution: "SHARED_ASYNC", cancelGrace: Duration.seconds(5), queue: defaultQueue,
      timeout: Duration.seconds(10),
      retry: Retry.none(),
      retention: Retention.days(7),
      runLimit: sharedLimit,
    });

    const limitedWf = defineDurableFunction({
      name: "limited_wf",
      version: 1,
      input: h.none(), output: h.none(),
      execution: "SHARED_ASYNC", queue: defaultQueue,
      deadline: RunDeadline.after(Duration.minutes(5)),
      retention: Retention.days(7),
      runLimit: sharedLimit,
      otherTargets: [limitedTask],
    });

    const res = check(
      Definitions({
        tasks: [implement(limitedTask, async () => ok(null))],
        workflows: [implement(limitedWf, async () => ok(null))],
      }),
    );

    assert.equal(res.kind, "ERR");
    assert.ok(res.error.problems.some((p) => p.code === "RUN_LIMIT_WAIT_CYCLE"));
  });

  it("reports LIMITED_WORKFLOW_WITHOUT_DEADLINE when a workflow has a WAIT run limit and RunDeadline.NO_DEADLINE", () => {
    const waitLimit = RunLimit("wf_wait_limit", { initialMaxOpen: 2, whenFull: "WAIT" });

    const unlimitedDeadlineWf = defineDurableFunction({
      name: "no_deadline_limited_wf",
      version: 1,
      input: h.none(), output: h.none(),
      execution: "SHARED_ASYNC", queue: defaultQueue,
      deadline: RunDeadline.NO_DEADLINE,
      retention: Retention.days(7),
      runLimit: waitLimit,
    });

    const res = check(
      Definitions({
        workflows: [implement(unlimitedDeadlineWf, async () => ok(null))],
      }),
    );

    assert.equal(res.kind, "ERR");
    assert.ok(res.error.problems.some((p) => p.code === "LIMITED_WORKFLOW_WITHOUT_DEADLINE"));
  });

  it("reports EXECUTION_MODE_NOT_SUPPORTED_BY_CLIENT for WorkflowExecution.sharedThread and accepts a SHARED_THREAD task", () => {
    const threadWf = defineDurableFunction({
      name: "thread_wf",
      version: 1,
      input: h.none(), output: h.none(),
      execution: "SHARED_THREAD", queue: defaultQueue,
      deadline: RunDeadline.after(Duration.minutes(5)),
      retention: Retention.days(7),
    });

    const resWf = check(Definitions({ workflows: [implement(threadWf, async () => ok(null))] }));

    assert.equal(resWf.kind, "ERR");
    assert.ok(resWf.error.problems.some((p) => p.code === "EXECUTION_MODE_NOT_SUPPORTED_BY_CLIENT"));

    const threadTask = defineTask({
      name: "thread_task",
      input: h.none(), output: h.none(),
      execution: "SHARED_THREAD", queue: defaultQueue,
      timeout: Duration.seconds(10),
      retry: Retry.none(),
      retention: Retention.days(7),
    });

    const resTask = check(Definitions({ tasks: [implement(threadTask, async () => ok(null))] }));

    assert.equal(resTask.kind, "OK");
  });

  it("refuses a task timeout outside 1 second to 49.7 days with VALUE_OUT_OF_BOUND at check", () => {
    const timeoutTask = (name: string, timeout: Duration) =>
      defineTask({
        name,
        input: h.none(),
        output: h.none(),
        execution: "SHARED_ASYNC",
        queue: defaultQueue,
        timeout,
        retry: Retry.none(),
        retention: Retention.days(7),
      });

    const within = (name: string, timeout: Duration) =>
      check(Definitions({ tasks: [implement(timeoutTask(name, timeout), async () => ok(null))] }));

    for (const [name, timeout] of [
      ["timeout_at_least", Duration.microseconds(1_000_000)],
      ["timeout_at_most", Duration.microseconds(4_294_967_295_000)],
    ] as const) {
      const res = within(name, timeout);
      assert.equal(res.kind, "OK", res.kind === "OK" ? "" : JSON.stringify(res.error.problems));
    }

    for (const [name, timeout] of [
      ["timeout_below", Duration.microseconds(999_999)],
      ["timeout_above", Duration.microseconds(4_294_967_295_001)],
    ] as const) {
      const res = within(name, timeout);

      assert.equal(res.kind, "ERR");
      assert.ok(
        res.kind === "ERR" &&
          res.error.problems.some((problem) => problem.code === "VALUE_OUT_OF_BOUND" && problem.subject.text === `task ${name}`),
      );
    }
  });

  it("reports a graph node id with a lone surrogate as TEXT_NOT_UTF8 naming the surrogate", () => {
    const { def, impl: taskImpl } = makeBaseTask("graph_surrogate_step");

    const graph = defineGraph({
      name: "surrogate_node_graph",
      version: 1,
      input: h.object({ id: h.string() }),
      output: h.object({ done: h.bool() }),
      execution: "SHARED_ASYNC",
      queue: defaultQueue,
      deadline: RunDeadline.after(Duration.minutes(5)),
      retention: Retention.days(7),
    });

    const res = check(
      Definitions({
        tasks: [taskImpl],
        workflows: [
          implement(graph, {
            checkInputs: [{ id: "ok" }],
            build(g, input) {
              const node = g.task("a\ud800", def, input);

              return g.end({ output: node, completesWhen: AllOf([node]) });
            },
          }),
        ],
      }),
    );

    assert.equal(res.kind, "ERR", res.kind === "OK" ? "" : JSON.stringify(res.error.problems));

    if (res.kind !== "ERR") {
      return;
    }

    assert.deepEqual(
      res.error.problems.map((problem) => [problem.code, problem.subject.text]),
      [["TEXT_NOT_UTF8", "workflow surrogate_node_graph version 1 check input 0"]],
    );
    assert.match(res.error.problems[0]?.detail ?? "", /lone surrogate/u);
  });

  it("reports SCHEDULE_NAME_REPEATED when two schedules have the same name", () => {
    const { def, impl } = makeBaseTask("sched_dup_task");

    const s1 = Schedule({
      name: "same_sched",
      target: def,
      input: { id: "1" },
      pattern: SchedulePattern.hourly({ minute: 0 }),
      timezone: "UTC",
      catchUp: 0,
    });

    const s2 = Schedule({
      name: "same_sched",
      target: def,
      input: { id: "2" },
      pattern: SchedulePattern.hourly({ minute: 30 }),
      timezone: "UTC",
      catchUp: 0,
    });

    const res = check(Definitions({ tasks: [impl], schedules: ScheduleSet({ name: "test", schedules: [s1, s2] }) }));

    assert.equal(res.kind, "ERR");
    assert.ok(res.error.problems.some((p) => p.code === "SCHEDULE_NAME_REPEATED"));
  });
});
