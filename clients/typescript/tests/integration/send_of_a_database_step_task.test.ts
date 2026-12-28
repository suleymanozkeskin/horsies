import assert from "node:assert/strict";
import { describe, test } from "node:test";

import {
  Definitions,
  Duration,
  Once,
  Retention,
  Retry,
  TestRuntime,
  defineDatabaseStepTask,
  defineTask,
  h,
  implement,
  ok,
} from "perennial-engine";
import type { TaskDefinition } from "perennial-engine";

import { assertOk } from "../support/outcomes.ts";
import { withTempDatabase } from "../support/pg.ts";

const INPUT = h.object({ n: h.int() });

const dbStep = defineDatabaseStepTask({
  name: "ts_sdb_step",
  input: INPUT,
  output: h.int(),
  timeout: Duration.seconds(10),
  retry: Retry.none(),
});

const sevenDayTask = defineTask({
  name: "ts_sdb_seven_day",
  input: INPUT,
  output: h.int(),
  execution: "SHARED_ASYNC",
  cancelGrace: Duration.seconds(1),
  timeout: Duration.seconds(10),
  retry: Retry.none(),
  retention: Retention.days(7),
});

const oneDayTask = defineTask({
  name: "ts_sdb_one_day",
  input: INPUT,
  output: h.int(),
  execution: "SHARED_ASYNC",
  cancelGrace: Duration.seconds(1),
  timeout: Duration.seconds(10),
  retry: Retry.none(),
  retention: Retention.days(1),
});

const dbStepBody = implement(dbStep, async (_tx, input) => ok(input.n));
const sevenDayBody = implement(sevenDayTask, async (_attempt, input) => ok(input.n));
const oneDayBody = implement(oneDayTask, async (_attempt, input) => ok(input.n));

const asQueuedTask = dbStep as unknown as TaskDefinition<{ readonly n: number }, number, never>;

function assertTaskNotQueued(outcome: unknown): void {
  assert.equal(typeof outcome, "object");
  assert.notEqual(outcome, null);

  const record = outcome as {
    readonly kind?: unknown;
    readonly reason?: { readonly kind?: unknown; readonly code?: unknown };
  };

  assert.equal(record.kind, "NOT_SENT", JSON.stringify(outcome));
  assert.equal(record.reason?.kind, "DEPLOY_ERROR", JSON.stringify(outcome));
  assert.equal(record.reason?.code, "TASK_NOT_QUEUED", JSON.stringify(outcome));
}

const CASES = [
  { label: "with_7d", defs: () => Definitions({ tasks: [dbStepBody, sevenDayBody] }) },
  { label: "without_7d", defs: () => Definitions({ tasks: [dbStepBody, oneDayBody] }) },
] as const;

describe("sending a database step task is refused with TASK_NOT_QUEUED", () => {
  for (const item of CASES) {
    test(`send refuses a database step task (${item.label})`, async () => {
      await withTempDatabase(`sdb_send_${item.label}`, async (dbUrl) => {
        const rt = assertOk(await TestRuntime.create(item.defs(), { url: dbUrl }));

        try {
          const outcome = await rt.app.send(asQueuedTask, { n: 1 });

          assertTaskNotQueued(outcome);
        } finally {
          await rt.close();
        }
      });
    });

    test(`sendKeyed refuses a database step task (${item.label})`, async () => {
      await withTempDatabase(`sdb_key_${item.label}`, async (dbUrl) => {
        const rt = assertOk(await TestRuntime.create(item.defs(), { url: dbUrl }));

        try {
          const outcome = await rt.app.sendKeyed(asQueuedTask, { n: 1 }, { key: Once.forever("ts-sdb-key") });

          assertTaskNotQueued(outcome);
        } finally {
          await rt.close();
        }
      });
    });

    test(`sendBatch refuses a database step task (${item.label})`, async () => {
      await withTempDatabase(`sdb_bat_${item.label}`, async (dbUrl) => {
        const rt = assertOk(await TestRuntime.create(item.defs(), { url: dbUrl }));

        try {
          const outcome = await rt.app.sendBatch(asQueuedTask, [{ input: { n: 1 } }]);

          assertTaskNotQueued(outcome);
        } finally {
          await rt.close();
        }
      });
    });
  }
});
