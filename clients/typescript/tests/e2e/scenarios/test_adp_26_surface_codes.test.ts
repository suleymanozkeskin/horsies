// Feature codes on live runs: context refusals, oversized values, serialization refusal, pause timers and limit waits.
//
// Every call runs against a real worker and a real PostgreSQL server through the public TypeScript API.

import assert from "node:assert/strict";
import { createHash, randomUUID } from "node:crypto";
import { test } from "bun:test";

import { Client } from "pg";

import * as H from "../../../perennial/src/index.ts";
import { makeTaskRunIdFromUuid, taskRunIdToUuid } from "../../../perennial/src/engine/ids.ts";
import { withTempDatabase } from "../../support/pg.ts";

import * as helpers from "./helpers.ts";
import * as helpersH from "./helpers_h.ts";
import * as harness from "./harness.ts";
import * as invariants from "./invariants.ts";
import * as ledger from "./ledger.ts";
import * as sc from "./programs/surface_codes.ts";

const LOCATOR = "surface_codes:shared_async";
const INLINE_LOCATOR = "surface_codes_inline:shared_async";
const CLUSTER_LOCATOR = "surface_codes_cluster:shared_async";
const ISOLATED_ONE_LOCATOR = "surface_codes_iso_one:shared_async";
const OUTBOX_LOCATOR = "surface_codes_outbox:shared_async";
const STEP_BOUND = harness.STEP_BOUND;

async function withDatabase<T>(url: string, body: (client: Client) => Promise<T>): Promise<T> {
  const client = new Client({ connectionString: url });

  await client.connect();

  try {
    return await body(client);
  } finally {
    await client.end();
  }
}

async function cancelRun(app: H.Perennial, run: invariants.AnyWorkflowRunRef): Promise<void> {
  const cancelled = await app.cancel(run, { runningSteps: "STOP_RUNNING_STEPS", reason: "scenario end" });

  assert.equal(cancelled.kind, "APPLIED", JSON.stringify(cancelled));
  const end = await helpers.waitForEnd(app, run, { bound: STEP_BOUND });

  assert.equal(end.kind, "NOT_COMPLETED", JSON.stringify(end));
}

/** The reason of an end or a read as its kind and code. */
function reasonOf(outcome: { readonly kind: string; readonly reason?: unknown }): string {
  const reason = outcome.reason as { readonly kind?: string; readonly code?: string } | undefined;

  return `${outcome.kind} ${String(reason?.kind)} ${String(reason?.code)}`;
}

/** The outcome of one step of a workflow run, read with its definition. */
async function stepEnd<I, O, E>(
  app: H.Perennial,
  run: H.DurableRunRef<unknown, unknown, unknown>,
  step: number,
  definition: H.TaskDefinition<I, O, E>,
): Promise<{ readonly kind: string; readonly reason?: unknown }> {
  const read = await app.step(run, step, definition);

  assert.equal(read.kind, "FOUND", JSON.stringify(read));

  if (read.kind !== "FOUND") {
    throw new Error(JSON.stringify(read));
  }

  return read.value.outcome as { readonly kind: string; readonly reason?: unknown };
}

/** Checks that `app.step` refuses the step because it runs no task and no workflow, and names `code` as its failure. */
async function checkFailedWithNoDefinition<I, O, E>(
  app: H.Perennial,
  run: H.DurableRunRef<unknown, unknown, unknown>,
  step: number,
  definition: H.TaskDefinition<I, O, E>,
  code: H.BuiltInCode,
): Promise<void> {
  const read = await app.step(run, step, definition);

  assert.equal(reasonOf(read), "NOT_READ INVALID_CALL STEP_OF_ANOTHER_DEFINITION", JSON.stringify(read));
  assert.ok(JSON.stringify(read).includes(code), `reason of step ${String(step)}: ${JSON.stringify(read)}`);
}

async function stepsOfKind(
  app: H.Perennial,
  run: invariants.AnyWorkflowRunRef,
  kind: H.StepKind,
): Promise<H.StepFacts[]> {
  return (await invariants.steps(app, run)).filter((step) => step.kind === kind);
}

async function started<R>(
  call: () => Promise<{ readonly kind: string; readonly run?: R }>,
): Promise<R> {
  const outcome = await harness.whenRangeOpen(call);

  assert.ok(outcome.kind === "STARTED" || outcome.kind === "SENT", JSON.stringify(outcome));

  if (outcome.run === undefined) {
    throw new Error(JSON.stringify(outcome));
  }

  return outcome.run;
}

/** The text of a deploy refusal of a send, a start or a schedule create. */
function deployRefusal(outcome: { readonly kind: string; readonly reason?: unknown }, code: H.DeployCode, what = "deployment refusal:"): string {
  assert.ok(["NOT_SENT", "NOT_STARTED", "SCHEDULE_NOT_CREATED"].includes(outcome.kind), JSON.stringify(outcome));
  assert.equal(reasonOf(outcome), `${outcome.kind} DEPLOY_ERROR ${code}`, `${what} ${JSON.stringify(outcome)}`);

  return String((outcome.reason as { readonly code?: string }).code);
}

async function waitBodyStarted(url: string, body: string, key: string, what: string): Promise<void> {
  await harness.waitUntil(
    async () => ((await ledger.bodyStarts(url, body)).some((start) => start.key === key) ? true : undefined),
    { bound: STEP_BOUND, what },
  );
}

test("surface_codes_step_refusals_and_oversized_values", async () => {
  await harness.withScenario("codes_step_refusals", async ({ url, workers }) => {
    const prog = sc.program();
    const worker = workers.start(LOCATOR, { name: "w1" });

    await harness.openApp(prog.definitions, url, async (app) => {
      await harness.liveWorkerId(app, worker.pid);

      const sendRun = await started(() => app.start(prog.refusedSend, { label: "send" }));
      const sendEnd = await helpers.waitForEnd(app, sendRun, { bound: STEP_BOUND });

      assert.deepEqual(sendEnd, { kind: "COMPLETED", value: { label: "send" } }, JSON.stringify(sendEnd));
      const sendSteps = await stepsOfKind(app, sendRun, "SEND");

      assert.equal(sendSteps.length, 1, JSON.stringify(sendSteps));
      await checkFailedWithNoDefinition(app, sendRun, sendSteps[0]?.number ?? 0, prog.echo, "STEP_INPUT_REFUSED");

      const recordRun = await started(() => app.start(prog.recordBig, { label: "record" }));
      const recordEnd = await helpers.waitForEnd(app, recordRun, { bound: STEP_BOUND });

      assert.deepEqual(recordEnd, { kind: "COMPLETED", value: { label: "record" } }, JSON.stringify(recordEnd));
      const recordSteps = await stepsOfKind(app, recordRun, "RECORDED_VALUE");

      assert.equal(recordSteps.length, 1, JSON.stringify(recordSteps));
      await checkFailedWithNoDefinition(app, recordRun, recordSteps[0]?.number ?? 0, prog.echo, "VALUE_TOO_LARGE_TO_RECORD");

      const publishRun = await started(() => app.start(prog.publishBig, { label: "publish" }));
      const held = await helpersH.waitQuarantined(app, publishRun, { what: "the oversize publish quarantined its run" });

      assert.equal(held.reason, "WORKFLOW_CODE_RAISED", JSON.stringify(held));
      assert.match(held.detail, /VALUE_TOO_LARGE_TO_PUBLISH/);
      const publishedSteps = await stepsOfKind(app, publishRun, "PUBLISHED_VALUE");

      assert.deepEqual(publishedSteps, []);
      await cancelRun(app, publishRun);
      await invariants.checkNoStuckRun(app);
    });
  });
}, 360_000);

const REFUSING_CODEC: H.ValueCodec = {
  encode(data: Uint8Array): Uint8Array {
    if (Buffer.from(data).includes("REFUSE_ME")) {
      throw new Error("the test codec refuses the value");
    }

    return data;
  },
  decode(data: Uint8Array): Uint8Array {
    return data;
  },
};

async function overwriteResult(url: string, run: H.TaskRunId, stored: Buffer): Promise<void> {
  await withDatabase(url, async (client) => {
    await client.query("UPDATE perennial.perennial_task_run_ends SET result = $1 WHERE task_run_id = $2", [
      stored,
      taskRunIdToUuid(run),
    ]);
  });
}

test("surface_codes_deploy_refusals_read_codes_and_schedule_store", async () => {
  await harness.withScenario("codes_deploy_refusals", async ({ url, workers }) => {
    const prog = sc.program();
    const alt = sc.alternateProgram();
    const worker = workers.start(LOCATOR, { name: "w1" });
    const pattern = H.SchedulePattern.interval(sc.SCHEDULE_EVERY);

    await harness.openApp(prog.definitions, url, async (app) => {
      await harness.openApp(alt.definitions, url, async (appAlt) => {
        await harness.liveWorkerId(app, worker.pid);

        // The public types refuse a send of a database step task, so a build that declares its name as a queued task
        // sends it.
        deployRefusal(await appAlt.send(alt.databaseStepAsTask, { label: "db-step" }), "TASK_NOT_QUEUED");

        deployRefusal(
          await app.send(prog.sharedTask, { label: "wrong-mode" }, { queue: sc.ISOLATED_QUEUE }),
          "QUEUE_NOT_SERVED_FOR_TASK_MODE",
        );

        deployRefusal(
          await appAlt.send(alt.limitedTask, { label: "limit-task" }),
          "RUN_LIMIT_OF_DEFINITION_DIFFERS",
        );

        deployRefusal(
          await appAlt.start(alt.limitedFlow, { label: "limit-flow" }),
          "RUN_LIMIT_OF_DEFINITION_DIFFERS",
        );

        const absent = await app.schedules.create({
          name: "surface_codes_absent_retention",
          target: prog.scheduleTask,
          input: { label: "absent-retention" },
          pattern,
          timezone: "UTC",
          catchUp: 1,
          reason: "test",
          retention: sc.ABSENT_RETENTION,
        });

        // guarantee: S19
        assert.equal(deployRefusal(absent, "RETENTION_CLASS_NOT_REGISTERED"), "RETENTION_CLASS_NOT_REGISTERED", `reason of the absent retention: `);

        const oversize = await app.schedules.create({
          name: "surface_codes_oversize_schedule",
          target: prog.scheduleTask,
          input: { label: "x".repeat(sc.OVERSIZE_BYTES) },
          pattern,
          timezone: "UTC",
          catchUp: 1,
          reason: "test",
        });

        deployRefusal(oversize, "VALUE_OVER_REGISTERED_LIMIT");

        const created = H.Perennial.create(prog.definitions, { database: { url }, valueCodec: REFUSING_CODEC });

        assert.equal(created.kind, "OK", JSON.stringify(created));

        if (created.kind !== "OK") {
          throw new Error(JSON.stringify(created));
        }

        const appCodec = created.value;

        try {
          const refused = await appCodec.send(prog.echo, { label: "REFUSE_ME" });

          deployRefusal(refused, "VALUE_CODEC_REFUSED");
          // The message of the error can hold a part of the value: it is in the log, and the refusal names the type.
          assert.ok(refused.kind === "NOT_SENT" && refused.reason.kind === "DEPLOY_ERROR", refused.kind);
          assert.match(refused.reason.detail, /value codec raised Error during encode/u);
          assert.doesNotMatch(refused.reason.detail, /the test codec refuses/u);

          const codecSchedule = await appCodec.schedules.create({
            name: "surface_codes_codec_schedule",
            target: prog.scheduleTask,
            input: { label: "REFUSE_ME" },
            pattern,
            timezone: "UTC",
            catchUp: 1,
            reason: "test",
          });

          deployRefusal(codecSchedule, "VALUE_CODEC_REFUSED");
        } finally {
          await appCodec.close();
        }

        const unreadable = [
          { label: "malformed-result", stored: Buffer.from("\x00[1,", "binary"), code: "RUN_VALUE_UNREADABLE" },
          { label: "bad-codec-header", stored: Buffer.from("\x07123", "binary"), code: "VALUE_CODEC_REFUSED" },
        ];

        for (const stored of unreadable) {
          const run = await started(() => app.send(prog.echo, { label: stored.label }));
          const ended = await helpers.waitForEnd(app, run, { bound: STEP_BOUND });

          assert.deepEqual(ended, { kind: "COMPLETED", value: { label: stored.label } }, JSON.stringify(ended));
          await overwriteResult(url, run.id, stored.stored);
          const read = await app.wait(run, { maxWait: H.Duration.seconds(0) });

          assert.equal(reasonOf(read), `NOT_READ DEPLOY_ERROR ${stored.code}`, JSON.stringify(read));
        }
      });
    });
  });
}, 360_000);

test("surface_codes_definition_options_on_live_runs", async () => {
  await harness.withScenario("codes_options", async ({ url, workers }) => {
    const prog = sc.program();
    const worker = workers.start(LOCATOR, { name: "w1" });

    await harness.openApp(prog.definitions, url, async (app) => {
      await harness.liveWorkerId(app, worker.pid);

      const first = await started(() => app.start(prog.limitedGraph, { label: "graph-1" }));

      await waitBodyStarted(url, "gate", "graph-1", "the graph node standing at its gate");
      const refused = await app.start(prog.limitedGraph, { label: "graph-2" });

      assert.ok(refused.kind === "NOT_STARTED" && refused.reason.kind === "RUN_LIMIT_FULL", JSON.stringify(refused));
      await ledger.openGate(url, sc.GATE);
      const firstEnd = await helpers.waitForEnd(app, first, { bound: STEP_BOUND });

      assert.deepEqual(firstEnd, { kind: "COMPLETED", value: { label: "graph-1" } }, JSON.stringify(firstEnd));

      const created = await app.schedules.create({
        name: "surface_codes_options",
        target: prog.scheduleTask,
        input: { label: "scheduled" },
        pattern: H.SchedulePattern.interval(sc.SCHEDULE_EVERY),
        timezone: "UTC",
        catchUp: 1,
        reason: "test",
        retention: sc.SCHEDULE_RETENTION,
        priority: sc.SCHEDULE_PRIORITY,
        startWithin: H.Duration.milliseconds(sc.SCHEDULE_DEADLINE_AFTER_MS),
      });

      assert.equal(created.kind, "SCHEDULE_CREATED", JSON.stringify(created));
      const scheduleState = await app.schedules.state("surface_codes_options");

      assert.ok(
        scheduleState.kind === "FOUND" && scheduleState.value.nextFireAt !== undefined,
        JSON.stringify(scheduleState),
      );

      if (scheduleState.kind !== "FOUND" || scheduleState.value.nextFireAt === undefined) {
        return;
      }

      const fired = await app.schedules.fire("surface_codes_options", {
        fireTime: scheduleState.value.nextFireAt,
        reason: "test",
      });

      assert.equal(fired.kind, "FIRED", JSON.stringify(fired));

      if (fired.kind !== "FIRED") {
        return;
      }

      assert.ok(
        "taskName" in fired.run && fired.run.taskName === prog.scheduleTask.name,
        JSON.stringify(fired.run),
      );
      const scheduled = prog.scheduleTask.ref(fired.run.id as H.TaskRunId);
      const state = await app.state(scheduled);

      assert.ok(state.kind === "FOUND", JSON.stringify(state));

      if (state.kind !== "FOUND") {
        return;
      }

      assert.equal(state.value.priority, sc.SCHEDULE_PRIORITY, JSON.stringify(state.value));
      assert.equal(
        state.value.startBy?.toDate().getTime(),
        fired.fireTime.toDate().getTime() + sc.SCHEDULE_DEADLINE_AFTER_MS,
        JSON.stringify(state.value),
      );

      const row = await withDatabase(url, async (client) => {
        const found = await client.query(
          "SELECT c.kind, c.period_days FROM perennial.perennial_task_runs r "
            + "JOIN perennial.perennial_retention_classes c USING (retention_class_id) WHERE r.id = $1",
          [taskRunIdToUuid(scheduled.id)],
        );

        return found.rows[0] as { readonly kind: unknown; readonly period_days: unknown };
      });

      assert.deepEqual([Number(row.kind), Number(row.period_days)], [1, 2], JSON.stringify(row));
      const scheduledEnd = await helpers.waitForEnd(app, scheduled, { bound: STEP_BOUND });

      assert.deepEqual(scheduledEnd, { kind: "COMPLETED", value: { label: "scheduled" } }, JSON.stringify(scheduledEnd));
      const removed = await app.schedules.remove("surface_codes_options", { reason: "test end" });

      assert.equal(removed.kind, "APPLIED", JSON.stringify(removed));

      const hookFlow = await started(() => app.start(prog.endHookFlow, { label: "hook" }));
      const hookFlowEnd = await helpers.waitForEnd(app, hookFlow, { bound: STEP_BOUND });

      assert.deepEqual(hookFlowEnd, { kind: "COMPLETED", value: { label: "hook" } }, JSON.stringify(hookFlowEnd));
      const found = await app.endHooks(hookFlow);

      assert.ok(found.kind === "FOUND" && found.value.runs.length === 1, JSON.stringify(found));

      if (found.kind !== "FOUND") {
        return;
      }

      const hookId = found.value.runs[0];

      assert.equal(hookId?.kind, "TASK_RUN_ID", JSON.stringify(found));
      const hookRun = prog.hookTask.ref(hookId as H.TaskRunId);
      const hookEnd = await helpers.waitForEnd(app, hookRun, { bound: STEP_BOUND });

      assert.deepEqual(hookEnd, { kind: "COMPLETED", value: { label: "hook" } }, JSON.stringify(hookEnd));
      const hookState = await app.state(hookRun);

      assert.ok(hookState.kind === "FOUND", JSON.stringify(hookState));

      if (hookState.kind !== "FOUND") {
        return;
      }

      assert.equal(
        hookState.value.startBy?.toDate().getTime(),
        hookState.value.dueAt.toDate().getTime() + sc.HOOK_DEADLINE_MS,
        `deadline of the end hook run: ${JSON.stringify(hookState.value)}`,
      );

      const retried = await started(() => app.send(prog.retryTask, { label: "retry" }));
      const retriedEnd = await helpers.waitForEnd(app, retried, { bound: H.Duration.seconds(30) });

      assert.deepEqual(retriedEnd, { kind: "COMPLETED", value: { label: "retry" } }, JSON.stringify(retriedEnd));
      const attempts = await invariants.attempts(app, retried);

      assert.equal(attempts.length, 2, JSON.stringify(attempts));
      const [timedOut, completed] = attempts;

      assert.ok(
        timedOut?.kind === "ENDED"
          && timedOut.end.kind === "ATTEMPT_ENDED_BY_ENGINE"
          && timedOut.end.code === "TASK_TIMEOUT",
        JSON.stringify(timedOut),
      );
      assert.ok(completed?.kind === "ENDED" && completed.end.kind === "ATTEMPT_COMPLETED", JSON.stringify(completed));
      await invariants.checkNoStuckRun(app);
    });
  });
}, 360_000);

function createdApp(
  definitions: H.Definitions,
  options: Parameters<typeof H.Perennial.create>[1],
): H.Perennial {
  const created = H.Perennial.create(definitions, options);

  assert.equal(created.kind, "OK", JSON.stringify(created));

  if (created.kind !== "OK") {
    throw new Error(JSON.stringify(created));
  }

  return created.value;
}

test("surface_codes_pool_acquire_timeout_and_cluster_settings", async () => {
  await harness.withScenario("codes_cluster", async ({ url, workers }) => {
    const prog = sc.program();
    const worker = workers.start(CLUSTER_LOCATOR, { name: "w1" });

    await harness.openApp(prog.definitions, url, async (app) => {
      await harness.liveWorkerId(app, worker.pid);
      const checked = await app.ops.checkLive();

      assert.equal(checked.kind, "LIVE_CHECK_REPORT", JSON.stringify(checked));
      const problems = checked.kind === "LIVE_CHECK_REPORT" ? [...checked.problems, ...checked.findings] : [];
      const mismatch = problems.filter((problem) => problem.code === "WORKERS_DISAGREE_ON_CLUSTER_SETTINGS");

      assert.ok(mismatch.length === 1 && mismatch[0]?.detail.includes("batches_at_once"), `cluster settings disagreement: ${JSON.stringify(mismatch)}`);
    });

    const clusterApp = createdApp(prog.definitionsWithOtherClusterSettings, { database: { url }, worker: sc.worker("checker") });

    try {
      const checked = await clusterApp.ops.checkLive();

      assert.equal(checked.kind, "LIVE_CHECK_REPORT", JSON.stringify(checked));
      const problems = checked.kind === "LIVE_CHECK_REPORT" ? [...checked.problems, ...checked.findings] : [];

      assert.ok(
        !problems.some((problem) => problem.code === "WORKERS_DISAGREE_ON_CLUSTER_SETTINGS"),
        JSON.stringify(problems),
      );
      const lockSmall = problems.find((problem) => problem.code === "SHARED_LOCK_TABLE_SMALL_FOR_BATCHES");

      assert.ok(lockSmall?.detail.includes("margin for other apps 1000000"), JSON.stringify(problems));
    } finally {
      await clusterApp.close();
    }

    const installLock = createHash("sha256").update("perennial:schema:v1").digest().readBigInt64BE(0).toString();

    await withDatabase(url, async (holder) => {
      await holder.query("SELECT pg_advisory_lock($1)", [installLock]);

      const locked = createdApp(prog.definitions, {
        database: { url, acquireTimeout: H.Duration.milliseconds(200) },
        giveUpAfter: H.Duration.seconds(0),
      });

      try {
        const outcome = await locked.send(prog.echo, { label: "install-lock" });

        assert.equal(
          reasonOf(outcome),
          "NOT_SENT TRANSIENT_ERROR DATABASE_LOCK_WAIT_TIMED_OUT",
          JSON.stringify(outcome),
        );
      } finally {
        await locked.close();
      }

      const waiting = createdApp(prog.definitions, {
        database: { url, poolSize: 1, acquireTimeout: H.Duration.seconds(10) },
        giveUpAfter: H.Duration.seconds(2),
      });

      try {
        const waited = await waiting.wait(prog.echo.ref(makeTaskRunIdFromUuid(randomUUID())), {
          maxWait: H.Duration.milliseconds(200),
        });

        assert.equal(
          reasonOf(waited),
          "NOT_READ TRANSIENT_ERROR DATABASE_POOL_WAIT_TIMED_OUT",
          JSON.stringify(waited),
        );
        await holder.query("SELECT pg_advisory_unlock($1)", [installLock]);
        const health = await waiting.ops.health();

        assert.equal(health.kind, "FOUND", JSON.stringify(health));
      } finally {
        await waiting.close();
      }
    });
  });
}, 360_000);

async function waitEnding(app: H.Perennial, run: invariants.AnyWorkflowRunRef, what: string): Promise<void> {
  await harness.waitUntil(
    async () => {
      const read = await app.state(run as H.DurableRunRef<unknown, unknown, unknown>);

      assert.equal(read.kind, "FOUND", JSON.stringify(read));

      return read.kind === "FOUND" && read.value.state.kind === "OPEN" && read.value.state.code === "ENDING"
        ? true
        : undefined;
    },
    { bound: STEP_BOUND, what },
  );
}

async function waitLimitPlace(
  app: H.Perennial,
  run: H.DurableRunRef<unknown, unknown, unknown>,
  expected: H.LimitPlace,
  what: string,
): Promise<void> {
  await harness.waitUntil(
    async () => {
      const read = await app.state(run);

      assert.equal(read.kind, "FOUND", JSON.stringify(read));

      return read.kind === "FOUND" && read.value.limitPlace === expected ? true : undefined;
    },
    { bound: STEP_BOUND, what },
  );
}

async function setQueue(app: H.Perennial, queue: H.Queue, state: "PAUSED" | "FIRING", reason: string): Promise<void> {
  const set = state === "PAUSED"
    ? await app.queues.pause(queue.name, { reason })
    : await app.queues.resume(queue.name, { reason });

  assert.equal(set.kind, "APPLIED", JSON.stringify(set));
}

test("surface_codes_serialization_and_paused_timer_causes", async () => {
  await harness.withScenario("codes_timers", async ({ url, workers }) => {
    const prog = sc.program();
    const worker = workers.start(LOCATOR, { name: "w1" });

    await harness.openApp(prog.definitions, url, async (app) => {
      await harness.liveWorkerId(app, worker.pid);

      await setQueue(app, sc.SERIALIZE_QUEUE, "PAUSED", "hold the claim");
      const sent = await app.send(prog.serialize, { label: "serialize" });

      assert.equal(sent.kind, "SENT", JSON.stringify(sent));

      if (sent.kind !== "SENT") {
        return;
      }

      await withDatabase(url, async (client) => {
        await client.query(
          "UPDATE perennial.perennial_task_options o SET options = convert_to("
            + "regexp_replace(convert_from(o.options, 'UTF8'), '\"timeout_micros\":[0-9]+', "
            + "'\"timeout_micros\":null'), 'UTF8') "
            + "FROM perennial.perennial_task_names n WHERE n.options_id = o.options_id AND n.name = $1",
          [prog.serialize.name],
        );
      });
      await setQueue(app, sc.SERIALIZE_QUEUE, "FIRING", "claim the stored options");
      const serialized = await helpers.waitForEnd(app, sent.run, { bound: STEP_BOUND });

      // guarantee: X4
      assert.equal(reasonOf(serialized), "NOT_COMPLETED BUILT_IN_FAILURE TASK_RUN_RECORD_UNREADABLE", `cause of the damaged stored options: ${JSON.stringify(serialized)}`);

      await setQueue(app, sc.PAUSED_QUEUE, "PAUSED", "hold the wake-up");
      const sleeper = await started(() => app.start(prog.pausedSleep, { label: "window" }));
      const requested = await app.requestEnd(sleeper, { window: H.Duration.seconds(2), reason: "shutdown" });

      assert.equal(requested.kind, "END_REQUEST_RECORDED", JSON.stringify(requested));
      await waitEnding(app, sleeper, "the end window entered ending");
      await setQueue(app, sc.PAUSED_QUEUE, "FIRING", "drain the ending");
      const windowed = await helpers.waitForEnd(app, sleeper, { bound: STEP_BOUND });

      assert.equal(
        reasonOf(windowed),
        "NOT_COMPLETED CANCELLED END_WINDOW_PASSED_WHILE_QUEUE_PAUSED",
        JSON.stringify(windowed),
      );

      await setQueue(app, sc.PAUSED_DEADLINE_QUEUE, "PAUSED", "hold the deadline run");
      const expiring = await started(() => app.start(prog.pausedDeadline, { label: "deadline" }));

      await waitEnding(app, expiring, "the run deadline entered ending");
      await setQueue(app, sc.PAUSED_DEADLINE_QUEUE, "FIRING", "drain the expired run");
      const expired = await helpers.waitForEnd(app, expiring, { bound: STEP_BOUND });

      // guarantee: R52p
      assert.equal(reasonOf(expired), "NOT_COMPLETED DEADLINE_PASSED WORKFLOW_RUN_DEADLINE_PASSED_WHILE_QUEUE_PAUSED", `cause of the run deadline in a paused queue: ${JSON.stringify(expired)}`);

      const holder = await started(() => app.start(prog.limitedHolder, { label: "holder" }));
      const waiter = await started(() => app.start(prog.limitedWaiter, { label: "waiter" }));

      await waitLimitPlace(app, holder, "HOLDS_PLACE", "the holder holds the place");
      await waitLimitPlace(app, waiter, "WAITS_FOR_PLACE", "the waiter waits");
      const ending = await app.requestEnd(waiter, { window: H.Duration.seconds(2), reason: "end the waiter" });

      assert.equal(ending.kind, "END_REQUEST_RECORDED", JSON.stringify(ending));
      const waiterEnd = await helpers.waitForEnd(app, waiter, { bound: STEP_BOUND });

      assert.equal(
        reasonOf(waiterEnd),
        "NOT_COMPLETED CANCELLED END_WINDOW_PASSED_WAITING_FOR_LIMIT_PLACE",
        JSON.stringify(waiterEnd),
      );
      const cancelled = await app.cancel(holder, { runningSteps: "STOP_RUNNING_STEPS", reason: "scenario end" });

      assert.equal(cancelled.kind, "APPLIED", JSON.stringify(cancelled));
      const holderEnd = await app.wait(holder, { maxWait: STEP_BOUND });

      assert.equal(holderEnd.kind, "NOT_COMPLETED", JSON.stringify(holderEnd));
      await invariants.checkNoStuckRun(app);
    });
  });
}, 360_000);

test("surface_codes_quarantine_reasons_from_missing_definitions_and_deployment", async () => {
  await harness.withScenario("codes_quarantine", async ({ url, workers }) => {
    const prog = sc.program();
    const worker = workers.start(LOCATOR, { name: "w1" });

    await harness.openApp(prog.definitions, url, async (app) => {
      await harness.liveWorkerId(app, worker.pid);

      const cases: readonly {
        readonly workflow: H.DurableFunctionDefinition<sc.Label, sc.Done, never>;
        readonly label: string;
        readonly reason: H.QuarantineReason;
        readonly detail?: string;
      }[] = [
        { workflow: prog.missingHookFlow, label: "missing-hook", reason: "END_HOOK_TARGET_NOT_IN_DEFINITIONS" },
        {
          workflow: prog.missingRetentionFlow,
          label: "missing-retention",
          reason: "STEP_START_DEPLOYMENT_PROBLEM",
          detail: "RETENTION_CLASS_NOT_REGISTERED",
        },
        { workflow: prog.missingSegmentFlow, label: "missing-segment", reason: "NEW_SEGMENT_VERSION_NOT_REGISTERED" },
      ];

      for (const { workflow, label, reason, detail } of cases) {
        const run = await started(() => app.start(workflow, { label }));
        const held = await helpersH.waitQuarantined(app, run, { what: `${label} quarantined its run` });

        assert.equal(held.reason, reason, `quarantine reason of ${label}: ${label}: ${JSON.stringify(held)}`);

        if (detail !== undefined) {
          assert.ok(held.detail.includes(detail), `${label}: ${JSON.stringify(held)}`);
        }

        await cancelRun(app, run);
      }

      await invariants.checkNoStuckRun(app);
    });
  });
}, 360_000);

test("surface_codes_unregistered_send_quarantines_sent_run_not_in_definitions", async () => {
  await harness.withScenario("codes_missing_send", async ({ url, workers }) => {
    const prog = sc.program();
    const worker = workers.start(LOCATOR, { name: "w1" });

    await harness.openApp(prog.definitions, url, async (app) => {
      await harness.liveWorkerId(app, worker.pid);
      const run = await started(() => app.start(prog.missingSendFlow, { label: "missing-send" }));
      const held = await helpersH.waitQuarantined(app, run, { what: "missing-send quarantined its run" });

      try {
        assert.equal(held.reason, "SENT_RUN_NOT_IN_DEFINITIONS", `quarantine reason of the unregistered send: ${JSON.stringify(held)}`);
      } finally {
        await cancelRun(app, run);
      }
    });
  });
}, 360_000);

test("surface_codes_wake_up_time_limit_stops_inline_step", async () => {
  await harness.withScenario("codes_inline_stop", async ({ url, workers }) => {
    const prog = sc.program();
    const worker = workers.start(INLINE_LOCATOR, { name: "w-inline" });

    await harness.openApp(prog.definitions, url, async (app) => {
      await harness.liveWorkerId(app, worker.pid);
      const run = await started(() => app.start(prog.inlineFlow, { label: "inline-stop" }));
      const inlineEnd = await helpers.waitForEnd(app, run, { bound: H.Duration.seconds(30) });

      // guarantee: D68p
      assert.deepEqual(inlineEnd, { kind: "COMPLETED", value: { label: "INLINE_STEP_STOPPED_BY_WAKE_UP_TIME_LIMIT" } }, `end of the inline step over the wake-up limit: ${JSON.stringify(inlineEnd)}`);
      const inlineSteps = await stepsOfKind(app, run, "INLINE_TASK");

      assert.equal(inlineSteps.length, 2, JSON.stringify(inlineSteps));
      const stopped = await stepEnd(app, run, inlineSteps[1]?.number ?? 0, prog.inlineProbe);

      assert.equal(
        reasonOf(stopped),
        "NOT_COMPLETED BUILT_IN_FAILURE INLINE_STEP_STOPPED_BY_WAKE_UP_TIME_LIMIT",
        JSON.stringify(stopped),
      );
      const exit = await worker.terminate();

      assert.equal(exit, 0, worker.logTail());
    });
  });
}, 360_000);

test("surface_codes_drain_stop_request_releases_attempt", async () => {
  await harness.withScenario("codes_drain_stop", async ({ url, workers }) => {
    const prog = sc.program();
    const worker = workers.start(LOCATOR, { name: "w1" });

    await harness.openApp(prog.definitions, url, async (app) => {
      const workerId = await harness.liveWorkerId(app, worker.pid);
      const run = await started(() => app.send(prog.drainTask, { label: "drain-stop" }));

      await waitBodyStarted(url, "drain", "drain-stop", "drain-stop task body started");
      const drained = await app.ops.drainWorker(workerId, { reason: "stop cause drain" });

      assert.equal(drained.kind, "APPLIED", JSON.stringify(drained));
      const exit = await worker.waitForExit(harness.WORKER_STOP_BOUND_MS);

      assert.equal(exit, 0, worker.logTail());
      await harness.waitUntil(
        async () =>
          (await ledger.effects(url)).some(
            (effect) => effect.effect === "stop_cause" && effect.key === "drain-stop:WORKER_DRAINING",
          )
            ? true
            : undefined,
        { bound: STEP_BOUND, what: "worker draining stop cause recorded" },
      );
      const attempts = await invariants.attempts(app, run);

      assert.ok(attempts.some((attempt) => attempt.kind === "RELEASED_AT_DRAIN"), JSON.stringify(attempts));
    });
  });
}, 360_000);

test("surface_codes_cancel_by_run_reports_cancel_by_run_stop_cause", async () => {
  await harness.withScenario("codes_cancel_by_run", async ({ url, workers }) => {
    const prog = sc.program();
    const worker = workers.start(LOCATOR, { name: "w1" });

    await harness.openApp(prog.definitions, url, async (app) => {
      await harness.liveWorkerId(app, worker.pid);
      const run = await started(() => app.start(prog.cancelTaskByRunFlow, { label: "by-run" }));

      await waitBodyStarted(url, "drain", "by-run", "by-run drain task body started");
      const signaled = await app.signal(run, sc.Go, { note: "cancel" }, { matchKey: "by-run" });

      assert.equal(signaled.kind, "SIGNALED", JSON.stringify(signaled));
      const end = await helpers.waitForEnd(app, run, { bound: STEP_BOUND });

      assert.deepEqual(end, { kind: "COMPLETED", value: { label: "CANCELLED_BY_RUN" } }, JSON.stringify(end));

      const recorded = (await ledger.effects(url))
        .filter((effect) => effect.effect === "stop_cause")
        .map((effect) => effect.key);

      assert.ok(recorded.includes("by-run:TASK_RUN_CANCEL_BY_RUN"), `stop cause of the cancel by run: ${JSON.stringify(recorded)}`);
    });
  });
}, 360_000);

/** Ends a caller transaction with a rollback: the body of `inTransaction` throws it. */
class RollBack extends Error {}

test("surface_codes_app_database_outbox_schema_and_value_refusals", async () => {
  await withTempDatabase("codes_app_database", async (appUrl) => {
    await withDatabase(appUrl, async (client) => {
      await client.query(`CREATE SCHEMA ${sc.OUTBOX_SCHEMA}`);
    });

    await harness.withScenario("codes_outbox", async ({ url, workers }) => {
      const prog = sc.program();

      const worker = workers.start(OUTBOX_LOCATOR, {
        name: "w-outbox",
        env: {
          [sc.APP_DATABASE_URL_VARIABLE]: appUrl,
          [sc.APP_DATABASE_SCHEMA_VARIABLE]: sc.OUTBOX_SCHEMA,
        },
      });

      const appDb = sc.appDatabase(appUrl, sc.OUTBOX_SCHEMA);

      const app = createdApp(prog.definitions, {
        database: { url },
        worker: sc.outboxWorker("surface-codes-outbox-client"),
        appDatabases: [appDb],
      });

      try {
        await harness.liveWorkerId(app, worker.pid);
        const installed = await app.ops.installOutbox(sc.APP_DATABASE_NAME);

        assert.equal(installed.kind, "OUTBOX_INSTALLED", JSON.stringify(installed));
        await withDatabase(appUrl, async (client) => {
          const custom = await client.query("SELECT to_regclass($1) IS NOT NULL AS found", [
            `${sc.OUTBOX_SCHEMA}.perennial_app_outbox`,
          ]);

          const inPublic = await client.query("SELECT to_regclass('public.perennial_app_outbox') IS NOT NULL AS found");

          assert.deepEqual(custom.rows, [{ found: true }]);
          assert.deepEqual(inPublic.rows, [{ found: false }]);
        });

        await withDatabase(appUrl, async (connection) => {
          await assert.rejects(
            app.inTransaction(connection, { database: sc.APP_DATABASE_NAME }, async (tx) => {
              const oversize = await tx.afterCommit.send(prog.echo, { label: "x".repeat(sc.OVERSIZE_BYTES) });

              deployRefusal(oversize, "VALUE_OVER_REGISTERED_LIMIT", "reason of the oversized outbox send:");

              throw new RollBack("roll the transaction back");
            }),
            RollBack,
          );
        });

        const appCodec = createdApp(prog.definitions, {
          database: { url },
          worker: sc.outboxWorker("surface-codes-outbox-codec"),
          appDatabases: [appDb],
          valueCodec: REFUSING_CODEC,
        });

        try {
          await withDatabase(appUrl, async (connection) => {
            await assert.rejects(
              appCodec.inTransaction(connection, { database: sc.APP_DATABASE_NAME }, async (tx) => {
                const refused = await tx.afterCommit.send(prog.echo, { label: "REFUSE_ME" });

                deployRefusal(refused, "VALUE_CODEC_REFUSED");

                throw new RollBack("roll the transaction back");
              }),
              RollBack,
            );
          });
        } finally {
          await appCodec.close();
        }

        const held = await withDatabase(appUrl, async (connection) => {
          const committed = await app.inTransaction(connection, { database: sc.APP_DATABASE_NAME }, async (tx) =>
            await tx.afterCommit.send(prog.echo, { label: "schema-outbox" })
          );

          assert.equal(committed.kind, "COMMITTED", JSON.stringify(committed));

          if (committed.kind !== "COMMITTED") {
            throw new Error(JSON.stringify(committed));
          }

          return committed.value;
        });

        assert.equal(held.kind, "SEND_HELD", JSON.stringify(held));

        if (held.kind !== "SEND_HELD") {
          return;
        }

        const run = await harness.waitUntil(
          async () => {
            const answer = await app.heldAnswer(held.call);

            return answer.kind === "SENT" ? answer.run : undefined;
          },
          { bound: STEP_BOUND, what: "the custom-schema outbox send relayed" },
        );

        const end = await helpers.waitForEnd(app, run, { bound: STEP_BOUND });

        assert.deepEqual(end, { kind: "COMPLETED", value: { label: "schema-outbox" } }, JSON.stringify(end));
      } finally {
        await app.close();
      }

      const exit = await worker.terminate();

      assert.equal(exit, 0, worker.logTail());
    });
  });
}, 360_000);

test("surface_codes_absent_cluster_settings_refuses_send", async () => {
  await harness.withScenario("codes_no_settings", async ({ url, workers }) => {
    const prog = sc.program();
    const worker = workers.start(LOCATOR, { name: "w-schema" });

    await harness.openApp(prog.definitions, url, async (app) => {
      await harness.liveWorkerId(app, worker.pid);
    });
    const exit = await worker.terminate();

    assert.equal(exit, 0, worker.logTail());
    await withDatabase(url, async (client) => {
      await client.query("DELETE FROM perennial.perennial_cluster_settings");
    });

    await harness.openApp(prog.definitions, url, async (app) => {
      deployRefusal(await app.send(prog.echo, { label: "no-cluster-settings" }), "CLUSTER_SETTINGS_NOT_REGISTERED", "reason of the send with no cluster settings:");
    });
  });
}, 360_000);

test("surface_codes_graph_published_value_and_reused_child_loss", async () => {
  await harness.withScenario("codes_reused_child", async ({ url, workers }) => {
    const prog = sc.program();
    const worker = workers.start(ISOLATED_ONE_LOCATOR, { name: "w-iso-one" });

    await harness.openApp(prog.definitions, url, async (app) => {
      await harness.liveWorkerId(app, worker.pid);

      const graph = await started(() => app.start(prog.publishedGraph, { label: "pub" }));
      const graphEnd = await helpers.waitForEnd(app, graph, { bound: STEP_BOUND });

      assert.deepEqual(graphEnd, { kind: "COMPLETED", value: "graph:pub" }, JSON.stringify(graphEnd));
      const seen = await app.waitPublished(graph, sc.BULK, { maxWait: STEP_BOUND });

      assert.ok(seen.kind === "SEEN" && seen.value === "graph:pub", JSON.stringify(seen));

      const warm = await started(() => app.send(prog.reusedWarm, { label: "warm" }));
      const warmEnd = await helpers.waitForEnd(app, warm, { bound: STEP_BOUND });

      assert.deepEqual(warmEnd, { kind: "COMPLETED", value: { label: "warm" } }, JSON.stringify(warmEnd));
      const warmStarts = (await ledger.bodyStarts(url, "reused_warm")).filter((start) => start.key === "warm");

      assert.equal(warmStarts.length, 1, String(warmStarts.length));

      const victim = await started(() => app.send(prog.reusedIsolated, { label: "victim" }));

      const childPid = await harness.waitUntil(
        async () => (await ledger.bodyStarts(url, "reused_isolated")).find((start) => start.key === "victim")?.pid,
        { bound: STEP_BOUND, what: "the reused isolated child running" },
      );

      assert.equal(childPid, warmStarts[0]?.pid);
      process.kill(childPid, "SIGKILL");

      const lost = await helpers.waitForEnd(app, victim, { bound: STEP_BOUND });

      assert.equal(
        reasonOf(lost),
        "NOT_COMPLETED BUILT_IN_FAILURE ATTEMPT_LOST_WHEN_REUSED_CHILD_PROCESS_DIED",
        `end of the attempt in a dead reused child: ${JSON.stringify(lost)}`,
      );
      await invariants.checkNoStuckRun(app);
    });
  });
}, 360_000);
