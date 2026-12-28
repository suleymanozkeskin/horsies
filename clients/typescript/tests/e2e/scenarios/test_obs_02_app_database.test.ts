// Scenario OBS-02: the app database installation-id check refuses the Perennial database itself, and an unreachable
// app database does not refuse the boot.

import assert from "node:assert/strict";
import { test } from "bun:test";

import * as H from "../../../perennial/src/index.ts";

import * as helpers from "./helpers.ts";
import * as helpersH from "./helpers_h.ts";
import * as harness from "./harness.ts";
import { exitCodeOfStart, ofKind, rowsOf } from "./helpers_o.ts";
import * as identity from "./programs/app_database_identity.ts";

const LOCATOR = "app_database_identity:shared_async";
const DEPLOYMENT_PROBLEM_EXIT_CODE = 3;
const UNREACHABLE_URL = "postgresql://postgres:unused@127.0.0.1:1/perennial_identity_missing";

function clientApp(definitions: H.Definitions, url: string, appDbUrl: string): H.Perennial {
  const created = H.Perennial.create(definitions, {
    database: { url },
    appDatabases: [identity.appDatabase(appDbUrl)],
  });

  assert.equal(created.kind, "OK", JSON.stringify(created));

  if (created.kind !== "OK") {
    throw new Error(JSON.stringify(created));
  }

  return created.value;
}

test("obs_02_the_installation_id_check_refuses_the_perennial_database_as_an_app_database", async () => {
  await harness.withScenario("obs02_identity", async ({ url, workers }) => {
    const prog = identity.program();

    const unreachable = workers.start(LOCATOR, {
      name: "unreachable",
      env: { [identity.APP_DATABASE_URL_VARIABLE]: UNREACHABLE_URL },
    });

    await harness.openApp(prog.definitions, url, async (client) => {
      await helpersH.liveWorkerId(client, unreachable.pid);
      const sent = await harness.whenRangeOpen(() => client.send(prog.ping, { label: "unreachable" }));

      // guarantee: O03p
      assert.equal(sent.kind, "SENT", JSON.stringify(sent));

      if (sent.kind !== "SENT") {
        return;
      }

      const end = await helpers.waitForEnd(client, sent.run, { bound: harness.STEP_BOUND });

      // guarantee: O03p
      assert.deepEqual(end, { kind: "COMPLETED", value: { label: "unreachable" } }, JSON.stringify(end));
    });

    const app = clientApp(prog.definitions, url, url);

    try {
      const installed = await app.ops.installOutbox(identity.APP_DATABASE_NAME);

      // guarantee: O03p
      assert.equal(installed.kind, "OUTBOX_NOT_INSTALLED", JSON.stringify(installed));
      // guarantee: O03p
      assert.ok(
        installed.kind === "OUTBOX_NOT_INSTALLED"
          && installed.reason.kind === "DEPLOY_ERROR"
          && installed.reason.code === "APP_DATABASE_IS_ENGINE_DATABASE",
        JSON.stringify(installed),
      );

      const checked = await app.ops.checkLive();

      assert.equal(checked.kind, "LIVE_CHECK_REPORT", JSON.stringify(checked));
      const problems = checked.kind === "LIVE_CHECK_REPORT" ? [...checked.problems, ...checked.findings] : [];
      const sameProblems = problems.filter((problem) => problem.code === "APP_DATABASE_IS_ENGINE_DATABASE");

      // guarantee: O03p
      assert.ok(
        sameProblems.length === 1 && sameProblems[0]?.subject.text === identity.APP_DATABASE_NAME,
        JSON.stringify(checked),
      );
    } finally {
      await app.close();
    }

    const sameWorker = workers.start(LOCATOR, {
      name: "same",
      env: { [identity.APP_DATABASE_URL_VARIABLE]: url },
    });

    const exitCode = await sameWorker.waitForExit(harness.WORKER_STOP_BOUND_MS);

    // guarantee: O03p
    assert.equal(exitCode, DEPLOYMENT_PROBLEM_EXIT_CODE, `${String(exitCode)}: ${sameWorker.logTail()}`);
    const lines = sameWorker.logTail().split(/\r?\n/u);

    // guarantee: O03p
    assert.ok(
      lines.some((line) => line.startsWith("perennial worker refused [APP_DATABASE_IS_ENGINE_DATABASE]")),
      lines.join("\n"),
    );
    assert.deepEqual(await sameWorker.leakedChildren(), [], `same left child processes: ${JSON.stringify(await sameWorker.leakedChildren())}`);

    const unreachableExit = await unreachable.terminate();

    assert.equal(unreachableExit, 0, `${String(unreachableExit)}: ${unreachable.logTail()}`);
    assert.deepEqual(
      await unreachable.leakedChildren(),
      [],
      `unreachable left child processes: ${JSON.stringify(await unreachable.leakedChildren())}`,
    );
  });
}, 180_000);

/** The two names of the host of the scenario server, which listens on the loopback address. */
const OTHER_LOOPBACK_NAME: ReadonlyMap<string, string> = new Map([["127.0.0.1", "localhost"], ["localhost", "127.0.0.1"]]);

/** The URL of the same database with the other name of the host: a comparison of the two URLs, as text or by host, port
 * and database name, finds two databases. */
function urlByAnotherHostName(url: string): string {
  const parsed = new URL(url);
  const other = OTHER_LOOPBACK_NAME.get(parsed.hostname);

  assert.ok(other !== undefined, `the scenario server is not on the loopback address: ${parsed.hostname}`);
  parsed.hostname = other;

  return parsed.toString();
}

/** What the database behind `url` is for the server: the start of the server process and the id of the database. */
async function databaseBehind(url: string): Promise<string> {
  const rows = await rowsOf<{ readonly identity: string }>(
    url,
    "SELECT pg_postmaster_start_time()::text || ' ' || oid AS identity FROM pg_database WHERE datname = current_database()",
  );

  return String(rows[0]?.identity);
}

// The app database URL differs from the Perennial URL in its text and reaches the same database. The two databases are
// compared by the installation ids that they hold, so the install of the outbox, the live check and the start of a worker
// refuse it, and no outbox is written into the Perennial database.
test("obs_02_the_perennial_database_under_another_url_is_refused_as_an_app_database", async () => {
  await harness.withScenario("obs02_other_url", async ({ url, workers }) => {
    const prog = identity.program();
    const otherUrl = urlByAnotherHostName(url);

    assert.notEqual(new URL(otherUrl).hostname, new URL(url).hostname);
    assert.equal(await databaseBehind(otherUrl), await databaseBehind(url));

    // A worker installs the Perennial schema, with the installation id of the database.
    const setup = workers.start(LOCATOR, { name: "setup", env: { [identity.APP_DATABASE_URL_VARIABLE]: UNREACHABLE_URL } });
    const app = clientApp(prog.definitions, url, otherUrl);

    try {
      await harness.liveWorkerId(app, setup.pid);
      await setup.terminate();

      const installed = await app.ops.installOutbox(identity.APP_DATABASE_NAME);

      // guarantee: O03p
      assert.ok(
        installed.kind === "OUTBOX_NOT_INSTALLED"
          && installed.reason.kind === "DEPLOY_ERROR"
          && installed.reason.code === "APP_DATABASE_IS_ENGINE_DATABASE",
        `install_outbox on the Perennial database under ${otherUrl}: ${JSON.stringify(installed)}`,
      );

      const outbox = await rowsOf<{ readonly present: boolean }>(
        url,
        "SELECT to_regclass('public.perennial_app_outbox') IS NOT NULL AS present",
      );

      assert.equal(outbox[0]?.present, false);

      const checked = ofKind(await app.ops.checkLive(), "LIVE_CHECK_REPORT", "check_live");

      const same = [...checked.problems, ...checked.findings]
        .filter((problem) => problem.code === "APP_DATABASE_IS_ENGINE_DATABASE")
        .map((problem) => problem.subject.text);

      // guarantee: O03p
      assert.deepEqual(
        same,
        [identity.APP_DATABASE_NAME],
        `check_live with the Perennial database under ${otherUrl}: ${JSON.stringify(checked)}`,
      );

      const worker = workers.start(LOCATOR, { name: "other-url", env: { [identity.APP_DATABASE_URL_VARIABLE]: otherUrl } });
      const started = await exitCodeOfStart(worker);

      // guarantee: O03p
      assert.equal(
        started,
        DEPLOYMENT_PROBLEM_EXIT_CODE,
        `a worker with the Perennial database under ${otherUrl}: ${String(started)}; ${worker.logTail()}`,
      );
      // guarantee: O03p
      assert.ok(
        worker.logTail().split(/\r?\n/u).some((line) => line.startsWith("perennial worker refused [APP_DATABASE_IS_ENGINE_DATABASE]")),
        worker.logTail(),
      );
      assert.deepEqual(await worker.leakedChildren(), []);
    } finally {
      await app.close();
    }
  });
}, 180_000);
