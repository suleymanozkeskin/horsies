import assert from "node:assert/strict";
import { describe, test } from "node:test";
import { Client } from "pg";

import {
  Definitions,
  Duration,
  Once,
  Retention,
  Retry,
  RunDeadline,
  SchedulePattern,
  TestRuntime,
  defineDurableFunction,
  defineSignal,
  defineTask,
  h,
  ignore,
  implement,
  ok,
} from "perennial-engine";
import { encodeRetentionOption } from "../../perennial/src/engine/app.ts";

import { assertOk } from "../support/outcomes.ts";
import { withTempDatabase } from "../support/pg.ts";

const INPUT = h.object({ n: h.int() });

const defaultTask = defineTask({
  name: "ts_sr_default_task",
  input: INPUT,
  output: h.int(),
  execution: "SHARED_ASYNC",
  cancelGrace: Duration.seconds(1),
  timeout: Duration.seconds(10),
  retry: Retry.none(),
});

const foreverTask = defineTask({
  name: "ts_sr_forever_task",
  input: INPUT,
  output: h.int(),
  execution: "SHARED_ASYNC",
  cancelGrace: Duration.seconds(1),
  timeout: Duration.seconds(10),
  retry: Retry.none(),
  retention: Retention.forever(),
});

const defaultWorkflow = defineDurableFunction({
  name: "ts_sr_default_wf",
  version: 1,
  input: INPUT,
  output: h.int(),
  execution: "SHARED_ASYNC",
  deadline: RunDeadline.after(Duration.minutes(2)),
});

const foreverWorkflow = defineDurableFunction({
  name: "ts_sr_forever_wf",
  version: 1,
  input: INPUT,
  output: h.int(),
  execution: "SHARED_ASYNC",
  deadline: RunDeadline.after(Duration.minutes(2)),
  retention: Retention.forever(),
});

const defaultTaskBody = implement(defaultTask, async (_attempt, input) => ok(input.n));
const foreverTaskBody = implement(foreverTask, async (_attempt, input) => ok(input.n));
const defaultWorkflowBody = implement(defaultWorkflow, async (_ctx, input) => ok(input.n));
const foreverWorkflowBody = implement(foreverWorkflow, async (_ctx, input) => ok(input.n));

async function classOfRun(
  dbUrl: string,
  table: "perennial_task_runs" | "perennial_workflow_runs",
  runId: string,
): Promise<{ readonly kind: number; readonly period_days: number | null }> {
  const client = new Client({ connectionString: dbUrl });

  await client.connect();

  try {
    const res = await client.query<{ kind: number; period_days: number | null }>(
      `SELECT c.kind, c.period_days FROM perennial.${table} r ` +
        "JOIN perennial.perennial_retention_classes c ON c.retention_class_id = r.retention_class_id " +
        "WHERE r.id = $1",
      [runId],
    );

    assert.equal(res.rows.length, 1);

    return res.rows[0]!;
  } finally {
    await client.end();
  }
}

describe("send and start default retention lives in the core", () => {
  test("encodeRetentionOption returns null when the call names no retention", () => {
    assert.equal(encodeRetentionOption(undefined), null);
  });

  test("send and start with no retention land in the registered default class", async () => {
    await withTempDatabase("send_ret_default", async (dbUrl) => {
      const defs = Definitions({
        tasks: [defaultTaskBody, foreverTaskBody],
        workflows: [defaultWorkflowBody, foreverWorkflowBody],
        defaultRetention: Retention.days(30),
      });

      const rt = assertOk(await TestRuntime.create(defs, { url: dbUrl }));

      try {
        const sentDefault = assertOk(await rt.app.send(defaultTask, { n: 1 }));
        const sentExplicit = assertOk(await rt.app.send(defaultTask, { n: 2 }, { retention: Retention.forever() }));
        const startedDefault = assertOk(await rt.app.start(defaultWorkflow, { n: 3 }));
        const startedExplicit = assertOk(await rt.app.start(defaultWorkflow, { n: 4 }, { retention: Retention.forever() }));
        ignore(
          assertOk(
            await rt.app.schedules.create({
              name: "ts.sr.default.sched",
              target: defaultTask,
              input: { n: 5 },
              pattern: SchedulePattern.interval(Duration.hours(1)),
              timezone: "UTC",
              catchUp: 1,
              reason: "default retention",
            }),
          ),
        );

        // SAFETY: opaque run ids built by this package carry their backing UUID in `_uuid`.
        const uuidOf = (id: object): string => (id as { readonly _uuid: string })._uuid;

        assert.deepEqual(await classOfRun(dbUrl, "perennial_task_runs", uuidOf(sentDefault.run.id)), { kind: 1, period_days: 30 });
        assert.deepEqual(await classOfRun(dbUrl, "perennial_task_runs", uuidOf(sentExplicit.run.id)), { kind: 2, period_days: null });
        assert.deepEqual(await classOfRun(dbUrl, "perennial_workflow_runs", uuidOf(startedDefault.run.id)), { kind: 1, period_days: 30 });
        assert.deepEqual(await classOfRun(dbUrl, "perennial_workflow_runs", uuidOf(startedExplicit.run.id)), { kind: 2, period_days: null });

        const client = new Client({ connectionString: dbUrl });

        await client.connect();

        try {
          const schedRes = await client.query<{ kind: number; period_days: number | null }>(
            "SELECT c.kind, c.period_days FROM perennial.perennial_schedule_definitions d " +
              "JOIN perennial.perennial_schedule_names n ON n.schedule_name_id = d.schedule_name_id " +
              "JOIN perennial.perennial_retention_classes c ON c.retention_class_id = d.retention_class_id " +
              "WHERE n.name = $1",
            ["ts.sr.default.sched"],
          );

          assert.equal(schedRes.rows.length, 1);
          assert.deepEqual(schedRes.rows[0], { kind: 1, period_days: 30 });
        } finally {
          await client.end();
        }
      } finally {
        await rt.close();
      }
    });
  });

  test("ctx.signalOrStart takes receiver retention from the core answer for both new and open runs", async () => {
    await withTempDatabase("sos_ret_core", async (dbUrl) => {
      const ping = defineSignal({ name: "ts_sr_ping", payload: h.object({ v: h.string() }), bufferLimit: 8 });

      const receiver = defineDurableFunction({
        name: "ts_sr_sos_receiver",
        version: 1,
        input: INPUT,
        output: h.int(),
        execution: "SHARED_ASYNC",
        deadline: RunDeadline.after(Duration.minutes(2)),
        signals: [ping],
      });

      const seen: {
        started: { readonly _kind: string; readonly _days?: number } | undefined;
        open: { readonly _kind: string; readonly _days?: number } | undefined;
      } = { started: undefined, open: undefined };

      const caller = defineDurableFunction({
        name: "ts_sr_sos_caller",
        version: 1,
        input: INPUT,
        output: h.int(),
        execution: "SHARED_ASYNC",
        deadline: RunDeadline.after(Duration.minutes(2)),
        otherTargets: [receiver],
      });

      const receiverBody = implement(receiver, async (_ctx, input) => ok(input.n));

      const callerBody = implement(caller, async (ctx, input) => {
        const key = Once(`sos-ret-${input.n}`, { keep: Duration.minutes(1) });
        const first = await ctx.signalOrStart(receiver, input, ping, { v: "a" }, { key });

        assert.equal(first.kind, "STARTED_WITH_SIGNAL");
        // SAFETY: internal retention handle produced by the client.
        seen.started = (first.sent as unknown as { readonly _retention: { readonly _kind: string; readonly _days?: number } })._retention;

        // Pass Retention.forever() on the call; the open run lives in 30d, so the core answer must still say 30d.
        const second = await ctx.signalOrStart(receiver, input, ping, { v: "b" }, {
          key,
          retention: Retention.forever(),
        });

        assert.equal(second.kind, "SIGNALED_OPEN_RUN");
        // SAFETY: internal retention handle produced by the client.
        seen.open = (second.sent as unknown as { readonly _retention: { readonly _kind: string; readonly _days?: number } })._retention;

        return ok(input.n);
      });

      const defs = Definitions({
        workflows: [receiverBody, callerBody, foreverWorkflowBody],
        defaultRetention: Retention.days(30),
      });

      const rt = assertOk(await TestRuntime.create(defs, { url: dbUrl }));

      try {
        ignore(assertOk(await rt.app.start(caller, { n: 1 })));
        assertOk(await rt.runUntilIdle({ maxItems: 100 }));
        assert.equal(seen.started?._kind, "PERIOD");
        assert.equal(seen.started?._days, 30);
        assert.equal(seen.open?._kind, "PERIOD");
        assert.equal(seen.open?._days, 30);
      } finally {
        await rt.close();
      }
    });
  });
});
