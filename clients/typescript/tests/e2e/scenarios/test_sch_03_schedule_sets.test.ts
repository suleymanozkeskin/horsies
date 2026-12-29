// Scenario SCH-03 (schedules): two services with two schedule sets on one database, and a worker that lists schedules
// and has no `scheduler`.

import assert from "node:assert/strict";
import { spawnSync, type SpawnSyncReturns } from "node:child_process";
import { isDeepStrictEqual } from "node:util";
import { test } from "bun:test";
import { Client } from "pg";

import * as H from "../../../perennial/src/index.ts";

import { BIN_PATH } from "../../support/cli_worker.ts";
import * as harness from "./harness.ts";
import * as helpersG from "./helpers_g.ts";
import {
  BILLING_SET,
  EVERY,
  INVOICES,
  REPORTS_SET,
  WEEKLY,
  definitionsOf,
  tick,
  type ScheduleSetBuild,
} from "./programs/schedule_sets.ts";

const WORKER_EXIT_BOUND_MS = 60_000;
const DEPLOYMENT_PROBLEM_EXIT_CODE = 3;
const EXIT_OK = 0;
const EXIT_FINDINGS = 7;
const CHECK_BOUND_MS = 60_000;

const FINDING_LINE =
  "[FINDING] WORKER_HAS_NO_SCHEDULER (worker profile sch03-worker): the schedule set billing lists 1 schedule(s), and "
  + "the app has no scheduler: they do not fire on this worker";

/** Five fire times and one more second: a scheduler that checks each second fires in this time. */
const QUIET_SPAN = H.Duration.milliseconds(5 * harness.durationMs(EVERY) + 1000);

const BILLING_ROW = [BILLING_SET, INVOICES];
const REPORTS_ROW = [REPORTS_SET, WEEKLY];

/** The set and the name of each stored code schedule. */
async function storedSchedules(url: string): Promise<readonly (readonly unknown[])[]> {
  const client = new Client({ connectionString: url });

  await client.connect();

  try {
    const found = await client.query({
      text:
        "SELECT d.schedule_set, n.name FROM perennial.perennial_schedule_definitions d " +
        "JOIN perennial.perennial_schedule_names n USING (schedule_name_id) ORDER BY 1, 2",
      rowMode: "array",
    });

    return found.rows as readonly (readonly unknown[])[];
  } finally {
    await client.end();
  }
}

async function waitStored(url: string, expected: readonly (readonly unknown[])[]): Promise<void> {
  await harness.waitUntil(async () => (isDeepStrictEqual(await storedSchedules(url), expected) ? true : undefined), {
    bound: harness.STEP_BOUND,
    what: `the stored schedules ${JSON.stringify(expected)}`,
  });
}

/** `perennial check` of the app of `build` as a process. */
function runCheck(url: string, build: ScheduleSetBuild): SpawnSyncReturns<string> {
  return spawnSync(process.execPath, [BIN_PATH, "check", harness.SERVE_ENTRY], {
    encoding: "utf8",
    timeout: CHECK_BOUND_MS,
    env: { ...process.env, DATABASE_URL: url, PERENNIAL_SCENARIO_APP: `schedule_sets_${build}:shared_async` },
  });
}

function start(workers: harness.Workers, build: ScheduleSetBuild): harness.WorkerProcess {
  return workers.start(`schedule_sets_${build}:shared_async`, { name: build });
}

/** Starts the worker of `build` and waits until it is live, which is after its registration. */
async function startLive(workers: harness.Workers, app: H.Perennial, build: ScheduleSetBuild): Promise<harness.WorkerProcess> {
  const worker = start(workers, build);

  await harness.liveWorkerId(app, worker.pid);

  return worker;
}

async function stopClean(worker: harness.WorkerProcess): Promise<void> {
  assert.equal(await worker.terminate(), 0, worker.logTail());
}

/** Waits for one more fire of `name` than it has now. */
async function waitNextFire(app: H.Perennial, name: string): Promise<void> {
  const fired = await helpersG.firesOf(app, name);

  await helpersG.waitFires(app, name, fired.length + 1);
}

test("sch_03_a_service_changes_only_the_schedules_of_its_own_set", async () => {
  await harness.withScenario("sch03_sets", async ({ url, workers }) => {
    await harness.openApp(definitionsOf("no_set"), url, async (app) => {
      // Two services start one after the other. The second one keeps the schedule of the first one.
      const billing = await startLive(workers, app, "billing");

      assert.deepEqual(await storedSchedules(url), [BILLING_ROW]);
      await startLive(workers, app, "reports");
      assert.deepEqual(await storedSchedules(url), [BILLING_ROW, REPORTS_ROW]);
      await helpersG.waitFires(app, WEEKLY, 1);

      // An old build of the first service starts late, writes its own list and stops. The list of the live worker of
      // the set comes back with no restart, although the worker of the other service is newer.
      const oldBilling = await startLive(workers, app, "billing_empty");

      assert.deepEqual(await storedSchedules(url), [REPORTS_ROW]);
      await stopClean(oldBilling);
      await waitStored(url, [BILLING_ROW, REPORTS_ROW]);
      await waitNextFire(app, INVOICES);

      // The schedule of the first service still fires when only the worker of the second one runs.
      await stopClean(billing);
      await waitNextFire(app, INVOICES);

      // A set that lists a name of the other set: the worker does not start, and writes nothing.
      const refused = start(workers, "reports_takes_invoices");

      assert.equal(await refused.waitForExit(WORKER_EXIT_BOUND_MS), DEPLOYMENT_PROBLEM_EXIT_CODE, refused.logTail());
      const lines = refused.logTail().split(/\r?\n/u);

      assert.ok(
        lines.some((line) => line.startsWith("perennial worker refused [SCHEDULE_NAME_OWNED_BY_OTHER_SET]")),
        lines.join("\n"),
      );
      assert.deepEqual(await storedSchedules(url), [BILLING_ROW, REPORTS_ROW]);

      // Definitions with no set delete nothing.
      const withoutSet = await startLive(workers, app, "no_set");

      assert.deepEqual(await storedSchedules(url), [BILLING_ROW, REPORTS_ROW]);
      await stopClean(withoutSet);

      // The empty set removes the schedules of its own name only.
      await startLive(workers, app, "billing_empty");
      assert.deepEqual(await storedSchedules(url), [REPORTS_ROW]);
      const removed = await app.schedules.state(INVOICES);

      assert.ok(removed.kind === "NOT_READ" && removed.reason.kind === "SCHEDULE_WAS_REMOVED", JSON.stringify(removed));
      await waitNextFire(app, WEEKLY);
    });
  });
}, 480_000);

test("sch_03_a_worker_that_lists_schedules_and_has_no_scheduler_is_a_finding_and_fires_none", async () => {
  await harness.withScenario("sch03_finding", async ({ url, workers }) => {
    const checked = runCheck(url, "billing_no_scheduler");

    assert.equal(checked.status, EXIT_FINDINGS, checked.stderr);
    assert.deepEqual(checked.stderr.split(/\r?\n/u).filter((line) => line.startsWith("[")), [FINDING_LINE]);
    const withScheduler = runCheck(url, "billing");

    assert.deepEqual([withScheduler.status, withScheduler.stderr], [EXIT_OK, ""]);

    await harness.openApp(definitionsOf("no_set"), url, async (app) => {
      // The worker starts, stores its schedule and serves tasks. It names the finding one time, and no child does.
      const noScheduler = await startLive(workers, app, "billing_no_scheduler");

      assert.deepEqual(await storedSchedules(url), [BILLING_ROW]);
      const sent = await harness.whenRangeOpen(() => app.send(tick, { label: "sent" }));

      assert.ok(sent.kind === "SENT", JSON.stringify(sent));
      const end = await app.wait(sent.run, { maxWait: harness.STEP_BOUND });

      assert.ok(end.kind === "COMPLETED" && end.value === "sent", end.kind);
      const log = noScheduler.logTail();

      assert.equal(log.split(FINDING_LINE).length - 1, 1, log);

      // The schedule is due each second, and nothing fires it.
      await helpersG.passDatabaseTime(app, QUIET_SPAN, "the time of five fires passes");
      assert.deepEqual(await helpersG.historyOf(app, INVOICES), []);

      // Another worker of the same definitions has a scheduler, and fires it.
      const billing = await startLive(workers, app, "billing");

      await helpersG.waitFires(app, INVOICES, 1);
      assert.ok(!billing.logTail().includes("WORKER_HAS_NO_SCHEDULER"), billing.logTail());
    });
  });
}, 480_000);
