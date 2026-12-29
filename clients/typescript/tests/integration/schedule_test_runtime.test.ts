import assert from "node:assert/strict";
import { describe, test } from "node:test";

import {
  Definitions,
  Duration,
  h,
  implement,
  ok,
  Queue,
  Schedule,
  ScheduleSet,
  SchedulePattern,
  TestRuntime,
  defineTask,
} from "../../perennial/src/index.ts";
import { withTempDatabase } from "../support/pg.ts";

const QUEUE = Queue("sched_rt_q", { priority: 50 });

const scheduledTask = defineTask({
  name: "sched_rt_task",
  input: h.object({ tag: h.string() }),
  output: h.object({ tag: h.string() }),
  execution: "SHARED_ASYNC",
  timeout: Duration.seconds(30),
  queue: QUEUE,
});

const everyMinute = Schedule({
  name: "sched_rt_every_minute",
  target: scheduledTask,
  input: { tag: "scheduled" },
  pattern: SchedulePattern.interval(Duration.minutes(1)),
  timezone: "UTC",
  catchUp: 1,
});

/** The core stores this expression as JSON text of 282 bytes. */
const daysAndWeekdays = Schedule({
  name: "sched_rt_days_and_weekdays",
  target: scheduledTask,
  input: { tag: "scheduled" },
  pattern: SchedulePattern.cron("0 9 1,15 * 1-5"),
  timezone: "UTC",
  catchUp: 1,
});

const DEFINITIONS = Definitions({
  tasks: [implement(scheduledTask, async (_attempt, input) => ok({ tag: input.tag }))],
  schedules: ScheduleSet({ name: "test", schedules: [everyMinute] }),
});

const CRON_DEFINITIONS = Definitions({
  tasks: [implement(scheduledTask, async (_attempt, input) => ok({ tag: input.tag }))],
  schedules: ScheduleSet({ name: "test", schedules: [daysAndWeekdays] }),
});

describe("a step of the test runtime fires a due schedule", () => {
  test("a schedule that is due on the test clock fires at the next step", async () => {
    await withTempDatabase("sched_rt", async (dbUrl) => {
      const created = await TestRuntime.create(DEFINITIONS, { url: dbUrl });

      assert.ok(created.kind === "OK", JSON.stringify(created));

      const rt = created.value;

      try {
        const before = await rt.app.schedules.fires("sched_rt_every_minute", { pageSize: 10 });

        assert.ok(before.kind === "FOUND" && before.value.items.length === 0, JSON.stringify(before));

        const advanced = await rt.clock.advance(Duration.minutes(2));

        assert.equal(advanced.kind, "OK", JSON.stringify(advanced));
        assert.equal((await rt.runUntilIdle({ maxItems: 100 })).kind, "OK");

        const after = await rt.app.schedules.fires("sched_rt_every_minute", { pageSize: 10 });

        assert.ok(after.kind === "FOUND" && after.value.items.length >= 1, JSON.stringify(after));
      } finally {
        await rt.close();
      }
    });
  });

  test("a cron expression whose stored form is longer than 255 bytes fires", async () => {
    await withTempDatabase("sched_rt_cron", async (dbUrl) => {
      const created = await TestRuntime.create(CRON_DEFINITIONS, { url: dbUrl });

      assert.ok(created.kind === "OK", JSON.stringify(created));

      const rt = created.value;

      try {
        // Seven days hold a weekday, so the schedule is due at least one time.
        const advanced = await rt.clock.advance(Duration.days(7));

        assert.equal(advanced.kind, "OK", JSON.stringify(advanced));
        assert.equal((await rt.runUntilIdle({ maxItems: 100 })).kind, "OK");

        const fires = await rt.app.schedules.fires("sched_rt_days_and_weekdays", { pageSize: 10 });

        assert.ok(fires.kind === "FOUND" && fires.value.items.length >= 1, JSON.stringify(fires));
      } finally {
        await rt.close();
      }
    });
  });
});
