// `<entry> upgrade` as a process (Rust `<binary> upgrade`, Python `horsies upgrade`): the core operation that advances
// the release line of the app's database to the line of this build.
//
// The worker entry builds the app of the default instance from the database URL of its environment and hands over to
// `cli.run`, as the entry of an app does. A database of the line before this build is the suite's database with its
// stored line set one lower (the core's own tests use the same state); a live worker of that line is a liveness row
// of that line whose advisory lock a session of the test holds. Each test checks the exit code, the stream of the
// core's report, the last record of the run, and the stored line.

import assert from "node:assert/strict";
import { describe } from "node:test";

import { loadAddon } from "#horsies";
import { connectionEnv, DATABASE_URL_ENV } from "../src/connection.ts";
import { INSTANCE_ENV } from "../src/instances.ts";
import {
  createDatabase,
  dropDatabase,
  dropRefusedText,
  openDatabaseSession,
  serverSettings,
  settingsRefusedText,
  type TestDatabase,
} from "../support/database.ts";
import { postgresErrorText, type PostgresSession } from "../support/postgres/client.ts";
import { found, NOT_YET, pollFor } from "../support/poll.ts";
import { exitText, type TestProcess } from "../support/process.ts";
import { e2eTest, type Suite } from "../support/suite.ts";

// The addon of these tests is the one that the entry of the lane loads (`entry/`).
void loadAddon();

/** The longest run of one `upgrade` process that waits for no worker: the build of the app, the connect, the install. */
const UPGRADE_LIMIT_MS = 120_000;

/** The longest wait for the run to write its request of the advance. */
const REQUEST_LIMIT_MS = 30_000;

/** The longest wait for the server to free the advance holder of a process that ended. */
const HOLDER_FREE_LIMIT_MS = 30_000;

/** The wall bound of a test that runs the drain, the cancel and the rerun. */
const DRAIN_TEST_LIMIT_MS = 300_000;

/** A URL whose port has no server (port 1). It holds a password, so the connect reads no password source. */
const UNREACHABLE_DATABASE_URL = "postgresql://postgres:unused@127.0.0.1:1/horsies";

/** The id of the liveness row of the older worker that a drain test holds. */
const OLDER_WORKER_ID = "e2e-older-line-worker";

/** The end of one `upgrade` process: its exit code and every output line. */
type UpgradeEnd = { readonly code: number; readonly output: string };

/** Start `upgrade` with the extra environment `env`. Not waited for. */
function spawnUpgrade(suite: Suite, env: Readonly<Record<string, string>> = {}): TestProcess {
  return suite.spawnEntry("upgrade", ["upgrade", "--log-level", "INFO"], env);
}

/** Start `upgrade --withdraw`. Not waited for. */
function spawnWithdraw(suite: Suite): TestProcess {
  return suite.spawnEntry("upgrade", ["upgrade", "--withdraw", "--log-level", "INFO"], {});
}

/** Wait for the end of `upgrade`. Fails the test when it does not exit with a code in time. */
async function upgradeEnd(upgrade: TestProcess): Promise<UpgradeEnd> {
  const exit = await upgrade.waitExit(UPGRADE_LIMIT_MS);

  if (exit.kind !== "exitedWithCode") {
    assert.fail(`upgrade did not exit with a code within ${String(UPGRADE_LIMIT_MS)} ms (${exitText(exit)})\n${upgrade.report()}`);
  }

  return { code: exit.code, output: upgrade.logLines().join("\n") };
}

/** Run `upgrade` to its end with the extra environment `env`. */
async function runUpgrade(suite: Suite, env: Readonly<Record<string, string>> = {}): Promise<UpgradeEnd> {
  return upgradeEnd(spawnUpgrade(suite, env));
}

/** Assert that `end` is the outcome `outcome` with `code`: the core's report and the last record of the run. */
function assertOutcome(end: UpgradeEnd, code: 0 | 1, outcome: string): void {
  assert.equal(end.code, code, end.output);
  assert.ok(end.output.includes(`horsies upgrade: ${outcome}: `), end.output);
  assert.ok(end.output.includes(`horsies upgrade ended: ${outcome}`), end.output);
}

/** Assert that `end` is the withdraw outcome `outcome` with `code`: the core's report and the last record of the run. */
function assertWithdrawOutcome(end: UpgradeEnd, code: 0 | 1, outcome: string): void {
  assert.equal(end.code, code, end.output);
  assert.ok(end.output.includes(`horsies upgrade --withdraw: ${outcome}: `), end.output);
  assert.ok(end.output.includes(`horsies upgrade ended: ${outcome}`), end.output);
}

/** The stored state and settled line of the suite's database. */
async function storedLine(suite: Suite): Promise<{ readonly state: string; readonly line: number }> {
  const read = await suite.rows.query("the stored release line", "SELECT state, settled_line FROM horsies_release_line_state()");
  const [state, line] = read.rows[0] ?? [];

  assert.ok(state !== null && state !== undefined && line !== null && line !== undefined, "the line table has its row");

  return { state, line: Number(line) };
}

/** Store the line before this build's as the settled line of the suite's database. Gives that line. */
async function settleAtTheLineBefore(suite: Suite): Promise<number> {
  const own = await storedLine(suite);

  assert.equal(own.state, "SETTLED");
  assert.ok(own.line > 1, "this build's release line is above 1");

  const before = own.line - 1;

  await suite.rows.query("store the line before this build", `UPDATE horsies_release_line SET settled_line = ${String(before)}`);

  return before;
}

/** A session of the test on the suite's database. Fails the test when it does not open. */
async function testSession(suite: Suite): Promise<PostgresSession> {
  const settings = serverSettings((name) => process.env[name]);

  if (!settings.ok) {
    assert.fail(settingsRefusedText(settings.error));
  }

  const opened = await openDatabaseSession(settings.value, suite.db.name);

  if (!opened.ok) {
    assert.fail(`open a session of the test: ${postgresErrorText(opened.error)}`);
  }

  return opened.value;
}

/** A live worker of `line`: its liveness row, and its advisory lock held by a session of the test. Close the session to end it. */
async function liveOlderWorker(suite: Suite, line: number): Promise<PostgresSession> {
  await suite.rows.query(
    "the liveness row of the older worker",
    `INSERT INTO horsies_worker_liveness
       (worker_id, generation, release_line, regain_bound_ms, outage_tolerance_ms, lock_release_bound_ms)
     VALUES ('${OLDER_WORKER_ID}', nextval('horsies_worker_liveness_generation'), ${String(line)}, 25000, 0, 60000)`,
  );

  const worker = await testSession(suite);
  const locked = await worker.query(`SELECT pg_advisory_lock(horsies_worker_liveness_key('${OLDER_WORKER_ID}'))`);

  assert.ok(locked.ok, `take the liveness lock: ${locked.ok ? "" : postgresErrorText(locked.error)}`);

  return worker;
}

/** Run `body` with a new empty database of the run; drop it after. */
async function withEmptyDatabase(body: (database: TestDatabase) => Promise<void>): Promise<void> {
  const settings = serverSettings((name) => process.env[name]);

  if (!settings.ok) {
    assert.fail(settingsRefusedText(settings.error));
  }

  const created = await createDatabase(settings.value);

  if (!created.ok) {
    assert.fail(`create the empty database: ${postgresErrorText(created.error)}`);
  }

  try {
    await body(created.value);
  } finally {
    const dropped = await dropDatabase(settings.value, created.value.name);

    assert.ok(dropped.ok, dropped.ok ? "" : dropRefusedText(dropped.error));
  }
}

describe("upgrade", () => {
  e2eTest("a new empty database: FIRST_LINE_SETTLED on stdout and exit 0; a rerun is ALREADY_SETTLED", "default", async (suite) => {
    await withEmptyDatabase(async (database) => {
      assertOutcome(await runUpgrade(suite, connectionEnv(database.connection)), 0, "FIRST_LINE_SETTLED");
      assertOutcome(await runUpgrade(suite, connectionEnv(database.connection)), 0, "ALREADY_SETTLED");
    });
  });

  e2eTest("the suite's database, settled at this build's line, is ALREADY_SETTLED", "default", async (suite) => {
    assertOutcome(await runUpgrade(suite), 0, "ALREADY_SETTLED");
    assert.equal((await storedLine(suite)).state, "SETTLED");
  });

  e2eTest("a database of the line before with no live worker drains at once and is SETTLED at this build's line", "default", async (suite) => {
    const before = await settleAtTheLineBefore(suite);

    assertOutcome(await runUpgrade(suite), 0, "SETTLED");
    assert.deepEqual(await storedLine(suite), { state: "SETTLED", line: before + 1 });
  });

  e2eTest("another session that holds the advance: ADVANCE_IN_PROGRESS on stderr and exit 1, nothing written", "default", async (suite) => {
    const before = await settleAtTheLineBefore(suite);
    const holder = await testSession(suite);

    try {
      const taken = await holder.query("SELECT pg_try_advisory_lock(horsies_release_line_advance_key())");

      assert.ok(taken.ok && taken.value.rows[0]?.[0] === "t", "the test takes the advance holder lock");
      assertOutcome(await runUpgrade(suite), 1, "ADVANCE_IN_PROGRESS");
      assert.deepEqual(await storedLine(suite), { state: "SETTLED", line: before });
    } finally {
      await holder.close();
    }
  });

  e2eTest(
    "SIGTERM in the drain: INTERRUPTED and exit 1, the request stays; a rerun after the worker ends is SETTLED",
    "default",
    async (suite) => {
      const before = await settleAtTheLineBefore(suite);
      const worker = await liveOlderWorker(suite, before);
      const upgrade = spawnUpgrade(suite);

      await upgrade.waitUntil(REQUEST_LIMIT_MS, "the run writes its request", async () => (await storedLine(suite)).state === "ADVANCE_REQUESTED");
      upgrade.signal("SIGTERM");

      const interrupted = await upgradeEnd(upgrade);

      assertOutcome(interrupted, 1, "INTERRUPTED");
      assert.ok(interrupted.output.includes("horsies upgrade: SIGTERM received; the run ends at its next safe point"), interrupted.output);
      assert.equal((await storedLine(suite)).state, "ADVANCE_REQUESTED");

      await worker.close();
      await suite.rows.query("the older worker ends", `DELETE FROM horsies_worker_liveness WHERE worker_id = '${OLDER_WORKER_ID}'`);

      // The session of the ended run ends when the server sees its socket close; the rerun waits for that.
      await pollFor(HOLDER_FREE_LIMIT_MS, "the advance holder of the ended run is free", async () => {
        const read = await suite.rows.query("the advance holder", "SELECT advance_holder FROM horsies_release_line_state()");

        return read.rows[0]?.[0] === "ABANDONED" ? found(undefined) : NOT_YET;
      });
      assertOutcome(await runUpgrade(suite), 0, "SETTLED");
      assert.deepEqual(await storedLine(suite), { state: "SETTLED", line: before + 1 });
    },
    DRAIN_TEST_LIMIT_MS,
  );

  e2eTest("--withdraw on a database with no advance request: NOT_REQUESTED on stderr and exit 1, nothing written", "default", async (suite) => {
    const before = await storedLine(suite);

    assertWithdrawOutcome(await upgradeEnd(spawnWithdraw(suite)), 1, "NOT_REQUESTED");
    assert.deepEqual(await storedLine(suite), before);
  });

  e2eTest(
    "--withdraw while a run holds the request: ADVANCE_IN_PROGRESS on stderr and exit 1, the request stays",
    "default",
    async (suite) => {
      const before = await settleAtTheLineBefore(suite);
      const worker = await liveOlderWorker(suite, before);

      try {
        const upgrade = spawnUpgrade(suite);

        await upgrade.waitUntil(REQUEST_LIMIT_MS, "the run writes its request", async () => (await storedLine(suite)).state === "ADVANCE_REQUESTED");
        assertWithdrawOutcome(await upgradeEnd(spawnWithdraw(suite)), 1, "ADVANCE_IN_PROGRESS");
        assert.deepEqual(await storedLine(suite), { state: "ADVANCE_REQUESTED", line: before });
        upgrade.signal("SIGTERM");
        assertOutcome(await upgradeEnd(upgrade), 1, "INTERRUPTED");
      } finally {
        await worker.close();
      }
    },
    DRAIN_TEST_LIMIT_MS,
  );

  e2eTest(
    "--withdraw of a request that no run holds: WITHDRAWN on stdout and exit 0, the database stays at its settled line",
    "default",
    async (suite) => {
      const before = await settleAtTheLineBefore(suite);
      const worker = await liveOlderWorker(suite, before);

      try {
        const upgrade = spawnUpgrade(suite);

        await upgrade.waitUntil(REQUEST_LIMIT_MS, "the run writes its request", async () => (await storedLine(suite)).state === "ADVANCE_REQUESTED");
        upgrade.signal("SIGTERM");
        assertOutcome(await upgradeEnd(upgrade), 1, "INTERRUPTED");

        await pollFor(HOLDER_FREE_LIMIT_MS, "the advance holder of the ended run is free", async () => {
          const read = await suite.rows.query("the advance holder", "SELECT advance_holder FROM horsies_release_line_state()");

          return read.rows[0]?.[0] === "ABANDONED" ? found(undefined) : NOT_YET;
        });
        assertWithdrawOutcome(await upgradeEnd(spawnWithdraw(suite)), 0, "WITHDRAWN");
        assert.deepEqual(await storedLine(suite), { state: "SETTLED", line: before });
      } finally {
        await worker.close();
      }
    },
    DRAIN_TEST_LIMIT_MS,
  );

  e2eTest("a pool of one connection: SESSION_POOL_TOO_SMALL on stderr and exit 1, nothing written", "default", async (suite) => {
    const before = await settleAtTheLineBefore(suite);
    const end = await runUpgrade(suite, { [INSTANCE_ENV]: "single_connection_pool" });

    assertOutcome(end, 1, "SESSION_POOL_TOO_SMALL");
    assert.deepEqual(await storedLine(suite), { state: "SETTLED", line: before });
  });

  e2eTest(
    "a transaction that holds the line table lock through every try of MIGRATING: LINE_TABLE_LOCK_WAIT_EXHAUSTED on stderr and exit 1, the request stays",
    "default",
    async (suite) => {
      const before = await settleAtTheLineBefore(suite);
      const holder = await testSession(suite);

      try {
        // ACCESS SHARE blocks only the ACCESS EXCLUSIVE lock of `horsies_begin_line_migration`. The reads and the request of
        // the run do not wait. The lock wait of each try is the pool timeout of the instance (`SHORT_POOL_TIMEOUT_SECONDS`).
        const began = await holder.query("BEGIN");
        const locked = await holder.query("LOCK TABLE horsies_release_line IN ACCESS SHARE MODE");

        assert.ok(began.ok && locked.ok, "the test holds ACCESS SHARE on the line table");

        const end = await runUpgrade(suite, { [INSTANCE_ENV]: "short_pool_timeout" });

        assertOutcome(end, 1, "LINE_TABLE_LOCK_WAIT_EXHAUSTED");
        assert.deepEqual(await storedLine(suite), { state: "ADVANCE_REQUESTED", line: before });
      } finally {
        // Ends the transaction and frees the lock. The close below frees it too, so a failed ROLLBACK changes nothing:
        // its result is discarded.
        void (await holder.query("ROLLBACK"));
        await holder.close();
      }
    },
  );

  e2eTest("a port with no server: refused on stderr and exit 1", "default", async (suite) => {
    const end = await runUpgrade(suite, { [DATABASE_URL_ENV]: UNREACHABLE_DATABASE_URL });

    assert.equal(end.code, 1, end.output);
    assert.match(end.output, /horsies upgrade: (CONNECT_FAILED|DATABASE_UNAVAILABLE): /u);
  });
});
