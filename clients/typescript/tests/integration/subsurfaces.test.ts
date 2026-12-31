import assert from "node:assert/strict";
import { describe, test } from "node:test";

import {
  Definitions,
  Duration,
  h,
  implement,
  ok,
  Queue,
  RunFilter,
  RunLimit,
  SchedulePattern,
  TestRuntime,
  defineTask,
} from "../../perennial/src/index.ts";
import { OutcomeLedger } from "../../perennial/src/api/outcomes.ts";
import { failedOutcome } from "../../perennial/src/engine/subsurfaces.ts";
import type { WireRefusal } from "../../perennial/src/engine/results.ts";
import { withTempDatabase } from "../support/pg.ts";
import { isInstant } from "../../perennial/src/engine/value_kinds.ts";

const QUEUE = Queue("subs_q", { priority: 50 });
const LIMIT = RunLimit("subs_limit", { initialMaxOpen: 3, whenFull: "REFUSE" });

const schedTask = defineTask({
  name: "subs_sched_task",
  input: h.object({ tag: h.string() }),
  output: h.object({ tag: h.string() }),
  execution: "SHARED_ASYNC",
  timeout: Duration.seconds(30),
  queue: QUEUE,
});

const limitedTask = defineTask({
  name: "subs_limited_task",
  input: h.object({ id: h.string() }),
  output: h.object({ id: h.string() }),
  execution: "SHARED_ASYNC",
  timeout: Duration.seconds(30),
  queue: QUEUE,
  runLimit: LIMIT,
});

const DEFINITIONS = Definitions({
  tasks: [
    implement(schedTask, async (_attempt, input) => ok({ tag: input.tag })),
    implement(limitedTask, async (_attempt, input) => ok({ id: input.id })),
  ],
});

function scheduleDeclaration(name: string, tag: string) {
  return {
    name,
    target: schedTask,
    input: { tag },
    pattern: SchedulePattern.hourly({ minute: 0 }),
    timezone: "UTC",
    catchUp: 1,
    reason: "subs_test",
  } as const;
}

function pastFireTime(): Date {
  return new Date(Math.floor(Date.now() / 3_600_000) * 3_600_000);
}

async function openRuntime(dbUrl: string): Promise<TestRuntime> {
  const created = await TestRuntime.create(DEFINITIONS, { url: dbUrl });

  assert.equal(created.kind, "OK", JSON.stringify(created));
  assert.ok(created.kind === "OK");

  return created.value;
}

describe("subsurfaces give v10 outcomes", () => {
  test("schedules: SCHEDULE_CREATED, SCHEDULE_ALREADY_CREATED, SCHEDULE_NAME_TAKEN, FOUND, APPLIED, ALREADY_IN_TARGET_STATE, NOT_READ, FIRED, ALREADY_FIRED", async () => {
    await withTempDatabase("subs_sched", async (dbUrl) => {
      const rt = await openRuntime(dbUrl);

      try {
        const created = await rt.app.schedules.create(scheduleDeclaration("s_one", "a"));

        assert.equal(created.kind, "SCHEDULE_CREATED");
        assert.ok(created.kind === "SCHEDULE_CREATED" && created.name === "s_one");
        assert.ok(created.kind === "SCHEDULE_CREATED" && isInstant(created.firstFireAt));

        const createdAgain = await rt.app.schedules.create(scheduleDeclaration("s_one", "a"));

        assert.equal(createdAgain.kind, "SCHEDULE_ALREADY_CREATED");
        assert.ok(createdAgain.kind === "SCHEDULE_ALREADY_CREATED" && createdAgain.name === "s_one" && createdAgain.nextFireAt !== undefined && isInstant(createdAgain.nextFireAt));

        const taken = await rt.app.schedules.create(scheduleDeclaration("s_one", "b"));

        assert.equal(taken.kind, "SCHEDULE_NAME_TAKEN");

        const state = await rt.app.schedules.state("s_one");

        assert.equal(state.kind, "FOUND");
        assert.ok(state.kind === "FOUND" && state.value.owner === "DATA");

        const paused = await rt.app.schedules.pause("s_one", { reason: "p" });

        assert.equal(paused.kind, "APPLIED");
        assert.ok(paused.kind === "APPLIED" && isInstant(paused.appliedAt));
        assert.equal((await rt.app.schedules.pause("s_one", { reason: "p" })).kind, "ALREADY_IN_TARGET_STATE");
        assert.equal((await rt.app.schedules.resume("s_one", { reason: "r" })).kind, "APPLIED");

        const fireTime = pastFireTime();
        const fired = await rt.app.schedules.fire("s_one", { fireTime, reason: "f" });

        assert.equal(fired.kind, "FIRED", JSON.stringify(fired));
        assert.ok(fired.kind === "FIRED");
        const firedRun = fired.run;
        assert.ok("taskName" in firedRun);
        assert.equal(firedRun.taskName, "subs_sched_task");

        const again = await rt.app.schedules.fire("s_one", { fireTime, reason: "f" });

        assert.equal(again.kind, "ALREADY_FIRED");
        assert.ok(again.kind === "ALREADY_FIRED" && "taskName" in again.run && again.run.taskName === "subs_sched_task");
        assert.equal((await rt.runUntilIdle({ maxItems: 100 })).kind, "OK");
        const waited: unknown = await rt.app.wait(firedRun, { maxWait: Duration.seconds(5) });
        assert.ok(typeof waited === "object" && waited !== null && "kind" in waited && waited.kind === "COMPLETED");

        const fires = await rt.app.schedules.fires("s_one", { pageSize: 10 });

        assert.equal(fires.kind, "FOUND");
        assert.ok(fires.kind === "FOUND" && fires.value.items.length === 1);

        const removed = await rt.app.schedules.remove("s_one", { reason: "x" });

        assert.equal(removed.kind, "APPLIED");

        const gone = await rt.app.schedules.state("s_one");

        assert.equal(gone.kind, "NOT_READ");
        assert.ok(gone.kind === "NOT_READ" && gone.reason.kind === "SCHEDULE_WAS_REMOVED");
        assert.ok(gone.kind === "NOT_READ" && gone.reason.retry === "NEVER");

        const notApplied = await rt.app.schedules.pause("s_one", { reason: "p" });

        assert.equal(notApplied.kind, "NOT_APPLIED");
      } finally {
        await rt.close();
      }
    });
  });

  test("a reply of a schedule create lost once is repaired inside the call: SCHEDULE_CREATED", async () => {
    await withTempDatabase("subs_lost", async (dbUrl) => {
      const rt = await openRuntime(dbUrl);

      try {
        rt.loseNextReply("CREATE_SCHEDULE");

        const created = await rt.app.schedules.create(scheduleDeclaration("s_lost", "a"));

        assert.ok(created.kind === "SCHEDULE_CREATED", created.kind);
      } finally {
        await rt.close();
      }
    });
  });

  test("tasks: an operator lets a task run alone and share a process again", async () => {
    await withTempDatabase("subs_tasks", async (dbUrl) => {
      const rt = await openRuntime(dbUrl);

      try {
        const { tasks } = rt.app;
        const before = await tasks.state("subs_sched_task");

        assert.ok(before.kind === "FOUND", before.kind);
        assert.deepEqual(before.value, { kind: "SHARES_PROCESS" });
        assert.equal((await tasks.runAlone("subs_sched_task", { reason: "it crashes" })).kind, "APPLIED");

        const alone = await tasks.state("subs_sched_task");

        assert.ok(alone.kind === "FOUND" && alone.value.kind === "RUNS_ALONE", JSON.stringify(alone));
        assert.deepEqual(alone.value.cause, { kind: "SET_BY_OPERATOR", reason: "it crashes" });
        assert.ok(isInstant(alone.value.since));
        assert.equal(alone.value.runsWithoutCrash, 0);
        assert.equal((await tasks.shareAgain("subs_sched_task", { reason: "repaired" })).kind, "APPLIED");
        assert.equal((await tasks.shareAgain("subs_sched_task", { reason: "r" })).kind, "ALREADY_IN_TARGET_STATE");
        assert.equal((await tasks.state("no_such_task")).kind, "NOT_READ");
      } finally {
        await rt.close();
      }
    });
  });

  test("queues and limits: FOUND, APPLIED, ALREADY_IN_TARGET_STATE, MAX_OPEN_CHANGED, NOT_READ", async () => {
    await withTempDatabase("subs_ql", async (dbUrl) => {
      const rt = await openRuntime(dbUrl);

      try {
        const q = await rt.app.queues.state("subs_q");

        assert.equal(q.kind, "FOUND");
        assert.equal((await rt.app.queues.pause("subs_q", { reason: "p" })).kind, "APPLIED");
        assert.equal((await rt.app.queues.resume("subs_q", { reason: "r" })).kind, "APPLIED");
        assert.equal((await rt.app.queues.resume("subs_q", { reason: "r" })).kind, "ALREADY_IN_TARGET_STATE");

        const missing = await rt.app.queues.state("no_such_queue");

        assert.equal(missing.kind, "NOT_READ");

        const limit = await rt.app.limits.state("subs_limit");

        assert.equal(limit.kind, "FOUND");

        const changed = await rt.app.limits.setMaxOpen("subs_limit", { maxOpen: 2, reason: "t" });

        assert.equal(changed.kind, "MAX_OPEN_CHANGED");
        assert.ok(changed.kind === "MAX_OPEN_CHANGED" && changed.maxOpen === 2);

        const runs = await rt.app.limits.listRuns("subs_limit", { pageSize: 10 });

        assert.equal(runs.kind, "FOUND");
      } finally {
        await rt.close();
      }
    });
  });

  test("feed: READER_REGISTERED, READER_ALREADY_REGISTERED, FEED_EMPTY, FEED_WINDOW, READER_REMOVED, READER_ALREADY_ABSENT, NOT_READ", async () => {
    await withTempDatabase("subs_feed", async (dbUrl) => {
      const rt = await openRuntime(dbUrl);

      try {
        const position = await rt.app.feed.currentPosition();

        assert.equal(position.kind, "FOUND");
        assert.ok(position.kind === "FOUND");

        const registered = await rt.app.feed.register("r1", { start: position.value, maxLag: Duration.minutes(10) });

        assert.equal(registered.kind, "READER_REGISTERED");

        const again = await rt.app.feed.register("r1", { start: position.value, maxLag: Duration.minutes(10) });

        assert.equal(again.kind, "READER_ALREADY_REGISTERED");

        const empty = await rt.app.feed.acknowledgeAndRead("r1", { acknowledgeTo: position.value, maxWait: Duration.milliseconds(50) });

        assert.equal(empty.kind, "FEED_EMPTY");

        assert.equal((await rt.app.schedules.create(scheduleDeclaration("s_feed", "f"))).kind, "SCHEDULE_CREATED");
        const made = await rt.app.schedules.fire("s_feed", { fireTime: pastFireTime(), reason: "f" });

        assert.equal(made.kind, "FIRED");
        assert.equal((await rt.runUntilIdle({ maxItems: 100 })).kind, "OK");

        const window = await rt.app.feed.acknowledgeAndRead("r1", { acknowledgeTo: position.value, maxWait: Duration.seconds(2) });

        assert.equal(window.kind, "FEED_WINDOW");

        assert.equal((await rt.app.feed.unregister("r1")).kind, "READER_REMOVED");
        assert.equal((await rt.app.feed.unregister("r1")).kind, "READER_ALREADY_ABSENT");

        const unknown = await rt.app.feed.acknowledgeAndRead("r1", { acknowledgeTo: position.value, maxWait: Duration.milliseconds(50) });

        assert.equal(unknown.kind, "NOT_READ");
        assert.ok(unknown.kind === "NOT_READ" && unknown.reason.kind === "FEED_READER_NOT_REGISTERED");
      } finally {
        await rt.close();
      }
    });
  });

  test("ops: FOUND, NOT_READ, LIVE_CHECK_PASSED", async () => {
    await withTempDatabase("subs_ops", async (dbUrl) => {
      const rt = await openRuntime(dbUrl);

      try {
        assert.equal((await rt.app.ops.databaseTime()).kind, "FOUND");
        assert.equal((await rt.app.ops.health()).kind, "FOUND");
        assert.equal((await rt.app.ops.registeredWorkflow("none")).kind, "NOT_READ");

        const listed = await rt.app.ops.listRuns(RunFilter.openTaskRuns({ task: schedTask }), { pageSize: 10 });

        assert.equal(listed.kind, "FOUND");
        assert.ok(["LIVE_CHECK_PASSED", "LIVE_CHECK_REPORT"].includes((await rt.app.ops.checkLive()).kind));
      } finally {
        await rt.close();
      }
    });
  });
});

describe("failedOutcome", () => {
  const subject = { call: "PAUSE_QUEUE" } as const;

  test("a lost reply of a command becomes the MAYBE kind with SAME_CALL_READS_THE_STATE, and the ledger lists it until its kind is read", () => {
    const ledger = new OutcomeLedger();

    const lost: WireRefusal = {
      kind: "LOST_REPLY",
      code: "LOST_REPLY",
      retry: "SAME_CALL_READS_THE_STATE",
      why: { kind: "REPLY_LOST" },
      subject,
      detail: "lost",
    };

    const outcome = failedOutcome(lost, "NOT_APPLIED", "MAYBE_APPLIED", ledger, "queues.pause") as unknown as {
      readonly kind: string;
      readonly reason: { readonly retry: string };
    };

    assert.equal(ledger.unlooked().length, 1);
    assert.equal(outcome.reason.retry, "SAME_CALL_READS_THE_STATE");
    assert.equal(outcome.kind, "MAYBE_APPLIED");
    assert.equal(ledger.unlooked().length, 0);
  });

  test("a lost reply of a call that writes nothing is a defect", () => {
    const lost: WireRefusal = { kind: "LOST_REPLY", code: "LOST_REPLY", retry: "ONLY_AS_REPEAT", why: { kind: "REPLY_LOST" }, subject, detail: "x" };

    assert.throws(() => failedOutcome(lost, "NOT_READ", undefined, undefined, "queues.state"), /writes nothing/);
  });

  test("a key conflict or a defect code has no outcome in these calls: defect", () => {
    const defect: WireRefusal = { kind: "DEFECT", wireCode: "X", subject, detail: "x" };

    assert.throws(() => failedOutcome(defect, "NOT_READ", undefined, undefined, "queues.state"), /DEFECT/);
  });
});
