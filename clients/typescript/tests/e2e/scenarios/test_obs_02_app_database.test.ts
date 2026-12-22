// Scenario OBS-02: the app database installation-id check refuses the horsies database itself, and an unreachable
// app database does not refuse the boot.

import assert from "node:assert/strict";
import { test } from "bun:test";

import * as H from "../../../horsies/src/index.ts";

import * as helpers from "./helpers.ts";
import * as helpersH from "./helpers_h.ts";
import * as harness from "./harness.ts";
import * as identity from "./programs/app_database_identity.ts";

const LOCATOR = "app_database_identity:shared_async";
const DEPLOYMENT_PROBLEM_EXIT_CODE = 3;
const UNREACHABLE_URL = "postgresql://postgres:unused@127.0.0.1:1/horsies_identity_missing";

function clientApp(definitions: H.Definitions, url: string, appDbUrl: string): H.Horsies {
  const created = H.Horsies.create(definitions, {
    database: { url },
    appDatabases: [identity.appDatabase(appDbUrl)],
  });

  assert.equal(created.kind, "OK", JSON.stringify(created));

  if (created.kind !== "OK") {
    throw new Error(JSON.stringify(created));
  }

  return created.value;
}

test("obs_02_the_installation_id_check_refuses_the_horsies_database_as_an_app_database", async () => {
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
          && installed.reason.code === "APP_DATABASE_IS_HORSIES_DATABASE",
        JSON.stringify(installed),
      );

      const checked = await app.ops.checkLive();

      assert.equal(checked.kind, "LIVE_CHECK_FOUND_PROBLEMS", JSON.stringify(checked));
      const problems = checked.kind === "LIVE_CHECK_FOUND_PROBLEMS" ? checked.problems : [];
      const sameProblems = problems.filter((problem) => problem.code === "APP_DATABASE_IS_HORSIES_DATABASE");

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
      lines.some((line) => line.startsWith("horsies worker refused [APP_DATABASE_IS_HORSIES_DATABASE]")),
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
