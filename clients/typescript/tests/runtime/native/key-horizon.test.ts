// The key horizon through the addon: the text of `check` in the core's words, the core's cap check of a task's
// horizon under an accepted config, and a keyed send that stores the horizon of its key, else its task, else the app
// in the reservation row.
//
// Runs only where a built addon exists, with `HORSIES_NATIVE_ADDON_PATH` naming the file, and with the throwaway test
// PostgreSQL database for the sends.

import assert from "node:assert/strict";
import { after, before, describe, test } from "node:test";

import pg from "pg";

import { appCoreHandle } from "../../../horsies/src/app/core-access.ts";
import { appInternals } from "../../../horsies/src/app/internals.ts";
import { parseAppConfig } from "../../../horsies/src/config/app-config.ts";
import type { TaskId } from "../../../horsies/src/contract/ids.ts";
import { defineTask, h, Horsies, OutageTolerance, type TaskSendOptions } from "../../../horsies/src/index.ts";
import { requireDevAddon } from "../../../horsies/src/native/dev-addon.ts";
import type { NativeSendRules } from "../../../horsies/src/native/sends/addon.ts";
import { checkAppConfig, keyHorizonCheck, keyHorizonLines } from "../../../horsies/src/native/sends/sends.ts";
import { testDatabaseUrl } from "./manifest.ts";

// The addon of these tests is the dev build that HORSIES_NATIVE_ADDON_PATH names.
void requireDevAddon();

const MICROSECONDS_PER_HOUR = 3_600_000_000;
const MICROSECONDS_PER_DAY = 86_400_000_000;

/** The task whose keyed sends take the app's horizon. */
const appSourced = defineTask({ name: "key_horizon_probe_app", input: {}, output: h.null() });

/** The task that declares a horizon of 3 days. */
const taskSourced = defineTask({
  name: "key_horizon_probe_task",
  input: {},
  output: h.null(),
  idempotencyKeyHorizon: Temporal.Duration.from({ days: 3 }),
});

/** The send rules of the core for an app of the default queue mode with the app horizon of 1 day. */
function defaultRules(): NativeSendRules {
  const parsed = parseAppConfig(
    {
      database: { databaseUrl: { kind: "value", value: "postgresql://postgres@127.0.0.1:1/unused" } },
      databaseOutageTolerance: OutageTolerance.none(),
      idempotencyKeyHorizon: Temporal.Duration.from({ days: 1 }),
    },
    () => undefined,
  );

  if (!parsed.ok) {
    assert.fail(`the config is refused: ${JSON.stringify(parsed.error)}`);
  }

  const checked = checkAppConfig(parsed.value.coreConfigJson, "MIGRATE_AND_VALIDATE");

  if (checked.kind !== "accepted") {
    assert.fail(`the core refuses the config: ${JSON.stringify(checked.refusals)}`);
  }

  return checked.rules;
}

describe("the key horizon text of the core", () => {
  test("the app's horizon, then each task's in list order, in the largest whole unit with its source", () => {
    const lines = keyHorizonLines(36 * MICROSECONDS_PER_HOUR, [
      { kind: "notDeclared" },
      { kind: "declared", micros: 7 * MICROSECONDS_PER_DAY },
      { kind: "declared", micros: 1_500 },
    ]);

    assert.deepEqual(lines, { app: "36 h (app)", tasks: ["36 h (app)", "7 d (task)", "1500 µs (task)"] });
  });
});

describe("the core's cap check of a task's horizon", () => {
  test("a horizon at the period of the default class is accepted", () => {
    const declared = { kind: "declared", micros: 30 * MICROSECONDS_PER_DAY } as const;

    assert.deepEqual(keyHorizonCheck(defaultRules(), "receipt", "default", declared), { kind: "accepted" });
  });

  test("a horizon above it is KEY_HORIZON_ABOVE_RETENTION with the source in the note and a help line", () => {
    const declared = { kind: "declared", micros: 31 * MICROSECONDS_PER_DAY } as const;
    const checked = keyHorizonCheck(defaultRules(), "receipt", "default", declared);

    if (checked.kind !== "refused") {
      assert.fail("a 31-day horizon on the 30-day class is refused");
    }

    assert.equal(checked.refusal.code, "HRS-234");
    assert.match(checked.refusal.message, /receipt/);
    assert.deepEqual(checked.refusal.notes, ["the horizon is declared at the task level"]);
    assert.equal(checked.refusal.help.kind, "help");
  });

  test("a task that declares none is checked with the app's horizon", () => {
    assert.deepEqual(keyHorizonCheck(defaultRules(), "receipt", "default", { kind: "notDeclared" }), { kind: "accepted" });
  });
});

describe("a keyed send stores its horizon", () => {
  let app: Horsies | undefined;
  /** A key that no earlier run stored: the reservations of the test database outlive a run. */
  const runKey = `key-horizon-${crypto.randomUUID()}`;

  before(() => {
    const created = Horsies.create({
      database: { databaseUrl: { kind: "value", value: testDatabaseUrl() } },
      databaseOutageTolerance: OutageTolerance.none(),
      idempotencyKeyHorizon: Temporal.Duration.from({ days: 1 }),
      tasks: [appSourced, taskSourced],
    });

    if (!created.ok) {
      assert.fail(`Horsies.create refused: ${created.error.refusals.map((refusal) => refusal.message).join("; ")}`);
    }

    app = created.value;
  });

  after(async () => {
    if (app !== undefined) {
      await appCoreHandle(appInternals(app).core).close();
    }
  });

  /** The id of the task of one send of `contract` with `options`. */
  async function sent(contract: typeof appSourced | typeof taskSourced, options: TaskSendOptions): Promise<TaskId> {
    if (app === undefined) {
      assert.fail("the app is built before the tests");
    }

    const outcome = await app.send(contract, {}, options);

    if (!outcome.ok) {
      assert.fail(`the send failed: ${outcome.error.code}: ${outcome.error.message}`);
    }

    return outcome.value.taskId;
  }

  /** The reservation window of the key of `taskId`, in microseconds. Effects: one connection to the test database. */
  async function storedWindowMicros(taskId: TaskId): Promise<number> {
    const client = new pg.Client({ connectionString: testDatabaseUrl() });

    await client.connect();

    try {
      const result = await client.query<{ micros: string }>(
        "SELECT (EXTRACT(EPOCH FROM reservation_window) * 1000000)::bigint::text AS micros FROM horsies_key_reservations WHERE task_id = $1",
        [taskId],
      );

      return Number(result.rows[0]?.micros);
    } finally {
      await client.end();
    }
  }

  test("the app's horizon for a task that declares none", async () => {
    const taskId = await sent(appSourced, { idempotencyKey: `${runKey}-app` });

    assert.equal(await storedWindowMicros(taskId), MICROSECONDS_PER_DAY);
  });

  test("the task's horizon for a plain key of a task that declares one", async () => {
    const taskId = await sent(taskSourced, { idempotencyKey: `${runKey}-task` });

    assert.equal(await storedWindowMicros(taskId), 3 * MICROSECONDS_PER_DAY);
  });

  test("the key's horizon, exact to the microsecond, in place of the task's", async () => {
    const horizon = Temporal.Duration.from({ hours: 36, microseconds: 500 });
    const taskId = await sent(taskSourced, { idempotencyKey: { key: `${runKey}-key`, horizon } });

    assert.equal(await storedWindowMicros(taskId), 36 * MICROSECONDS_PER_HOUR + 500);
  });

  test("a key horizon above the class of the send is VALIDATION_FAILED with the core's text", async () => {
    if (app === undefined) {
      assert.fail("the app is built before the tests");
    }

    const options: TaskSendOptions = { idempotencyKey: { key: `${runKey}-long`, horizon: Temporal.Duration.from({ days: 31 }) } };
    const outcome = await app.send(appSourced, {}, options);

    assert.equal(outcome.ok ? "sent" : outcome.error.code, "VALIDATION_FAILED");
    assert.match(outcome.ok ? "" : outcome.error.message, /else the task's, else the app's/);
  });
});
