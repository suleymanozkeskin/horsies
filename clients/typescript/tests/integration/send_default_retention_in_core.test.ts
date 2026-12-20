import assert from "node:assert/strict";
import { describe, test } from "node:test";
import { Client } from "pg";

import {
  Definitions,
  Duration,
  Retention,
  Retry,
  SchedulePattern,
  TestRuntime,
  defineDurableFunction,
  defineTask,
  h,
  implement,
  ok,
} from "horsies";
import { encodeRetentionOption } from "../../horsies/src/v9/app.ts";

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
  deadline: Duration.minutes(2),
});

const foreverWorkflow = defineDurableFunction({
  name: "ts_sr_forever_wf",
  version: 1,
  input: INPUT,
  output: h.int(),
  execution: "SHARED_ASYNC",
  deadline: Duration.minutes(2),
  retention: Retention.forever(),
});

const defaultTaskBody = implement(defaultTask, async (_attempt, input) => ok(input.n));
const foreverTaskBody = implement(foreverTask, async (_attempt, input) => ok(input.n));
const defaultWorkflowBody = implement(defaultWorkflow, async (_ctx, input) => ok(input.n));
const foreverWorkflowBody = implement(foreverWorkflow, async (_ctx, input) => ok(input.n));

async function classOfRun(
  dbUrl: string,
  table: "horsies_task_runs" | "horsies_workflow_runs",
  runId: string,
): Promise<{ readonly kind: number; readonly period_days: number | null }> {
  const client = new Client({ connectionString: dbUrl });

  await client.connect();

  try {
    const res = await client.query<{ kind: number; period_days: number | null }>(
      `SELECT c.kind, c.period_days FROM horsies.${table} r ` +
        "JOIN horsies.horsies_retention_classes c ON c.retention_class_id = r.retention_class_id " +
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
  test("encodeRetentionOption returns null when neither call nor definition sets retention", () => {
    assert.equal(encodeRetentionOption(undefined, undefined), null);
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
        );

        // SAFETY: opaque run ids built by this package carry their backing UUID in `_uuid`.
        const uuidOf = (id: object): string => (id as { readonly _uuid: string })._uuid;

        assert.deepEqual(await classOfRun(dbUrl, "horsies_task_runs", uuidOf(sentDefault.run.id)), { kind: 1, period_days: 30 });
        assert.deepEqual(await classOfRun(dbUrl, "horsies_task_runs", uuidOf(sentExplicit.run.id)), { kind: 2, period_days: null });
        assert.deepEqual(await classOfRun(dbUrl, "horsies_workflow_runs", uuidOf(startedDefault.run.id)), { kind: 1, period_days: 30 });
        assert.deepEqual(await classOfRun(dbUrl, "horsies_workflow_runs", uuidOf(startedExplicit.run.id)), { kind: 2, period_days: null });

        const client = new Client({ connectionString: dbUrl });

        await client.connect();

        try {
          const schedRes = await client.query<{ kind: number; period_days: number | null }>(
            "SELECT c.kind, c.period_days FROM horsies.horsies_schedule_definitions d " +
              "JOIN horsies.horsies_schedule_names n ON n.schedule_name_id = d.schedule_name_id " +
              "JOIN horsies.horsies_retention_classes c ON c.retention_class_id = d.retention_class_id " +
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
});
