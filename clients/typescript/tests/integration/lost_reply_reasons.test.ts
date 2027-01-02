// Every lost-reply outcome reports the exact retry value the core sends, and a retry value outside the outcome's
// set is a defect with subject and cause.

import assert from "node:assert/strict";
import { describe, test } from "node:test";

import {
  Definitions,
  Duration,
  PerennialDefect,
  Once,
  Queue,
  Retention,
  RunDeadline,
  RunLimit,
  SchedulePattern,
  TestRuntime,
  defineDurableFunction,
  defineSignal,
  defineTask,
  h,
  implement,
  ok,
  ignore,
} from "../../perennial/src/index.ts";
import { requireDevAddon } from "../../perennial/src/native/dev-addon.ts";
import { failedCommand } from "../../perennial/src/api/write_outcomes.ts";
import { REPLY_LOST, makeLostReply } from "../../perennial/src/engine/results.ts";
import { failedOutcome } from "../../perennial/src/engine/subsurfaces.ts";
import { assertDone, assertKind, assertOk } from "../support/outcomes.ts";
import { LOST_REPLY_GIVE_UP, REPAIR_GIVE_UP } from "../support/give_up_bounds.ts";
import { withTempDatabase } from "../support/pg.ts";

requireDevAddon();

/** The hourly pattern of the test fires at the start of an hour: the start of the current hour is a fire time in an open id range. */
const MILLISECONDS_PER_HOUR = 3_600_000;

const QUEUE = Queue("lr_ts_queue", { priority: 10 });
const LIMIT = RunLimit("lr_ts_limit", { initialMaxOpen: 1, whenFull: "REFUSE" });
const Ping = defineSignal({ name: "lr_ts_ping", payload: h.object({ value: h.int() }), bufferLimit: 10 });

const taskDef = defineTask({
  name: "lr_ts_task",
  input: h.object({ n: h.int() }),
  output: h.int(),
  execution: "SHARED_ASYNC",
  timeout: Duration.seconds(10),
  queue: QUEUE,
  runLimit: LIMIT,
  retention: Retention.days(7),
});

const taskBody = implement(taskDef, async (_attempt, input) => ok(input.n));

const wfDef = defineDurableFunction({
  name: "lr_ts_wf",
  version: 1,
  input: h.object({ n: h.int() }),
  output: h.int(),
  execution: "SHARED_ASYNC",
  deadline: RunDeadline.after(Duration.minutes(5)),
  retention: Retention.days(7),
  signals: [Ping],
});

const wfBody = implement(wfDef, async (ctx) => {
  const got = await ctx.wait(Ping.arrival(), { until: Duration.minutes(1) });

  return ok(got.kind === "SIGNAL_RECEIVED" ? got.payload.value : 0);
});

describe("lost reply retry reasons", () => {
  test("failedOutcome throws PerennialDefect when retry does not match the outcome", () => {
    const sameCall = makeLostReply({ call: "CANCEL_RUN" }, "lost", { retry: "SAME_CALL_AGAIN", why: REPLY_LOST });
    const onlyRepeat = makeLostReply({ call: "REGISTER_FEED_READER" }, "lost", { retry: "ONLY_AS_REPEAT", why: REPLY_LOST, text: "t", runs: [] });

    assert.throws(
      () => failedCommand(sameCall, "app.cancel", undefined),
      (err: unknown) => err instanceof PerennialDefect && err.message.includes("app.cancel") && err.message.includes("SAME_CALL_AGAIN"),
    );

    assert.throws(
      () => failedOutcome(sameCall, "NOT_APPLIED", "MAYBE_APPLIED", undefined, "app.cancel"),
      (err: unknown) => err instanceof PerennialDefect && err.message.includes("app.cancel") && err.message.includes("SAME_CALL_AGAIN"),
    );

    assert.throws(
      () => failedOutcome(onlyRepeat, "NOT_APPLIED", "MAYBE_APPLIED", undefined, "app.cancel"),
      (err: unknown) => err instanceof PerennialDefect && err.message.includes("app.cancel") && err.message.includes("ONLY_AS_REPEAT"),
    );

    assert.throws(
      () => failedOutcome(sameCall, "SCHEDULE_NOT_CREATED", "MAYBE_SCHEDULE_CREATED", undefined, "schedules.create"),
      (err: unknown) => err instanceof PerennialDefect && err.message.includes("schedules.create") && err.message.includes("SAME_CALL_AGAIN"),
    );

    assert.throws(
      () => failedOutcome(sameCall, "NOT_FIRED", "MAYBE_FIRED", undefined, "schedules.fire"),
      (err: unknown) => err instanceof PerennialDefect && err.message.includes("schedules.fire") && err.message.includes("SAME_CALL_AGAIN"),
    );

    assert.throws(
      () => failedOutcome(onlyRepeat, "READER_NOT_REGISTERED", "MAYBE_READER_REGISTERED", undefined, "feed.register"),
      (err: unknown) => err instanceof PerennialDefect && err.message.includes("feed.register") && err.message.includes("ONLY_AS_REPEAT"),
    );

    assert.throws(
      () => failedOutcome(onlyRepeat, "READER_NOT_REMOVED", "MAYBE_READER_REMOVED", undefined, "feed.unregister"),
      (err: unknown) => err instanceof PerennialDefect && err.message.includes("feed.unregister") && err.message.includes("ONLY_AS_REPEAT"),
    );

    assert.throws(
      () => failedOutcome(onlyRepeat, "NOT_READ", "MAYBE_ACKNOWLEDGED", undefined, "feed.acknowledgeAndRead"),
      (err: unknown) => err instanceof PerennialDefect && err.message.includes("feed.acknowledgeAndRead") && err.message.includes("ONLY_AS_REPEAT"),
    );
  });

  test("every lost-reply outcome reports the retry the core sends", async () => {
    await withTempDatabase("lr_reasons", async (url) => {
      const created = await TestRuntime.create(
        Definitions({ tasks: [taskBody], workflows: [wfBody] }),
        { url, giveUpAfter: LOST_REPLY_GIVE_UP },
      );

      assert.equal(created.kind, "OK");

      if (created.kind !== "OK") {
        throw new Error("unreachable");
      }

      const rt = created.value;

      try {
        const sent = await rt.app.send(taskDef, { n: 1 });

        assert.equal(sent.kind, "SENT");

        if (sent.kind !== "SENT") {
          return;
        }

        rt.loseReplyUntilGiveUp("CANCEL_RUN");

        const cancelled = await rt.app.cancel(sent.run, { scope: "STOP_IF_RUNNING", reason: "lost cancel" });

        assert.equal(cancelled.kind, "MAYBE_APPLIED");
        assert.equal(cancelled.reason.retry, "SAME_CALL_READS_THE_STATE");

        rt.loseReplyUntilGiveUp("PAUSE_QUEUE");

        const paused = await rt.app.queues.pause(QUEUE.name, { reason: "lost pause" });

        assert.equal(paused.kind, "MAYBE_APPLIED");
        assert.equal(paused.reason.retry, "SAME_CALL_READS_THE_STATE");

        rt.loseReplyUntilGiveUp("SET_MAX_OPEN");

        const maxOpen = await rt.app.limits.setMaxOpen(LIMIT.name, { maxOpen: 2, reason: "lost limit" });

        assert.equal(maxOpen.kind, "MAYBE_APPLIED");
        assert.equal(maxOpen.reason.retry, "SAME_CALL_READS_THE_STATE");

        rt.loseReplyUntilGiveUp("CREATE_SCHEDULE");

        const sched = await rt.app.schedules.create({
          name: "lr_ts_sched",
          target: taskDef,
          input: { n: 1 },
          pattern: SchedulePattern.hourly({ minute: 0 }),
          timezone: "UTC",
          catchUp: 1,
          reason: "lost create",
        });

        assert.equal(sched.kind, "MAYBE_SCHEDULE_CREATED");
        assert.equal(sched.reason.retry, "SAME_CALL_READS_THE_STATE");

        const schedAgain = await rt.app.schedules.create({
          name: "lr_ts_sched",
          target: taskDef,
          input: { n: 1 },
          pattern: SchedulePattern.hourly({ minute: 0 }),
          timezone: "UTC",
          catchUp: 1,
          reason: "lost create",
        });

        assert.equal(schedAgain.kind, "SCHEDULE_ALREADY_CREATED");

        const createdSched = await rt.app.schedules.create({
          name: "lr_ts_sched_fire",
          target: taskDef,
          input: { n: 1 },
          pattern: SchedulePattern.hourly({ minute: 0 }),
          timezone: "UTC",
          catchUp: 1,
          reason: "for fire",
        });

        assert.equal(createdSched.kind, "SCHEDULE_CREATED");

        rt.loseReplyUntilGiveUp("FIRE_SCHEDULE");

        const fired = await rt.app.schedules.fire("lr_ts_sched_fire", {
          fireTime: new Date(Math.floor(Date.now() / MILLISECONDS_PER_HOUR) * MILLISECONDS_PER_HOUR),
          reason: "lost fire",
        });

        assert.equal(fired.kind, "MAYBE_FIRED");
        assert.equal(fired.reason.retry, "SAME_CALL_READS_THE_STATE");

        rt.loseReplyUntilGiveUp("REGISTER_FEED_READER");

        const reg = await rt.app.feed.register("lr_ts_reader", { start: "NOW", maxLag: Duration.minutes(5) });

        assert.equal(reg.kind, "MAYBE_READER_REGISTERED");
        assert.equal(reg.reason.retry, "SAME_CALL_AGAIN");

        const registered = await rt.app.feed.register("lr_ts_reader_live", {
          start: "NOW",
          maxLag: Duration.minutes(5),
        });

        assert.equal(registered.kind, "READER_REGISTERED");

        if (registered.kind !== "READER_REGISTERED") {
          return;
        }

        rt.loseReplyUntilGiveUp("READ_FEED");

        const read = await rt.app.feed.acknowledgeAndRead("lr_ts_reader_live", {
          acknowledgeTo: registered.position,
          maxWait: Duration.milliseconds(100),
        });

        assert.equal(read.kind, "MAYBE_ACKNOWLEDGED");
        assert.equal(read.reason.retry, "SAME_CALL_AGAIN");

        rt.loseReplyUntilGiveUp("UNREGISTER_FEED_READER");

        const unreg = await rt.app.feed.unregister("lr_ts_reader_live");

        assert.equal(unreg.kind, "MAYBE_READER_REMOVED");
        assert.equal(unreg.reason.retry, "SAME_CALL_AGAIN");

        const started = await rt.app.start(wfDef, { n: 1 });

        assert.equal(started.kind, "STARTED");

        if (started.kind !== "STARTED") {
          return;
        }

        rt.loseReplyUntilGiveUp("SIGNAL");

        const sigUnkeyed = await rt.app.signal(started.run, Ping, { value: 1 });

        assert.equal(sigUnkeyed.kind, "MAYBE_SIGNALED");
        assert.equal(sigUnkeyed.reason.retry, "ONLY_AS_REPEAT");

        rt.loseReplyUntilGiveUp("SIGNAL");

        const sigKeyed = await rt.app.signal(started.run, Ping, { value: 2 }, { dedupKey: "lr-ts-dedup" });

        assert.equal(sigKeyed.kind, "MAYBE_KEYED_SIGNALED");
        assert.equal(sigKeyed.reason.retry, "SAME_CALL_AGAIN");

        rt.loseReplyUntilGiveUp("SIGNAL_OR_START");

        const sos = await rt.app.signalOrStart(wfDef, { n: 1 }, Ping, { value: 4 }, {
          key: Once.forever("lr-ts-sos"),
          dedupKey: "lr-ts-sos-dedup",
        });

        assert.equal(sos.kind, "MAYBE_SIGNALED_OR_STARTED");
        assert.equal(sos.reason.retry, "SAME_CALL_AGAIN");
      } finally {
        await rt.close();
      }
    });
  });

  test("a lost keyed rerun names its run, and the same call again answers that run", async () => {
    await withTempDatabase("lr_rerun", async (url) => {
      const rt = assertOk(
        await TestRuntime.create(Definitions({ tasks: [taskBody], workflows: [wfBody] }), { url, giveUpAfter: REPAIR_GIVE_UP }),
      );

      try {
        const task = assertKind(await rt.app.send(taskDef, { n: 1 }), "SENT").run;
        const workflow = assertKind(await rt.app.start(wfDef, { n: 1 }), "STARTED").run;
        const reason = "a source to rerun";

        ignore(assertKind(await rt.app.cancel(task, { scope: "STOP_IF_RUNNING", reason }), "APPLIED"));
        ignore(assertKind(await rt.app.cancel(workflow, { runningSteps: "STOP_RUNNING_STEPS", reason }), "APPLIED"));
        assertDone(await rt.runUntilIdle({ maxItems: 200 }));

        const lostUntilGiveUp = { reason: "again", key: Once("lr-ts-until-give-up", { keep: Duration.days(1) }) };
        const lostOnce = { reason: "again", key: Once("lr-ts-once", { keep: Duration.days(1) }) };

        for (const rerunKeyed of [
          (options: typeof lostOnce) => rt.app.rerunKeyed(task, options),
          (options: typeof lostOnce) => rt.app.rerunKeyed(workflow, options),
        ]) {
          rt.loseReplyUntilGiveUp("RERUN");

          const lost = assertKind(await rerunKeyed(lostUntilGiveUp), "MAYBE_KEYED_RERUN");

          assert.equal(lost.reason.retry, "SAME_CALL_AGAIN");

          const again = assertKind(await rerunKeyed(lostUntilGiveUp), "ALREADY_RERUN");

          assert.equal(again.run.id.toText(), lost.run.id.toText());

          // The run of the task ends here, so the run limit has a place for the next rerun, and only one: the call that
          // loses its reply once finds the run that it made.
          assertDone(await rt.runUntilIdle({ maxItems: 200 }));
          rt.loseNextReply("RERUN");

          ignore(assertKind(await rerunKeyed(lostOnce), "RERUN"));
        }
      } finally {
        await rt.close();
      }
    });
  });
});
