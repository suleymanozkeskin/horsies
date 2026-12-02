// The `upgrade` area of the addon with a built addon: the core operation of `horsies upgrade` on a new empty database,
// one case per outcome that a database of this build's line can give, and the cancel. The core's own tests cover every
// step and outcome on a scripted database; these tests cover the bridge: the record of each report, and the cancel
// that JavaScript holds across the two calls.
//
// Runs only where a built addon exists (`HORSIES_NATIVE_ADDON_PATH`) and `HORSIES_TEST_DATABASE_URL` names a
// throwaway PostgreSQL server. Run it under the memory watchdog (2 GiB, with a wall-time bound).

import assert from "node:assert/strict";
import { after, before, describe, test } from "node:test";

import { requireDevAddon } from "../../../horsies/src/native/dev-addon.ts";
import { buildCoreHandle } from "../../../horsies/src/native/handle/core-handle.ts";
import type { UpgradeEnded } from "../../../horsies/src/native/upgrade/addon.ts";
import { cancelUpgrade, newUpgradeCancel, runUpgrade, withdrawUpgrade } from "../../../horsies/src/native/upgrade/upgrade.ts";
import { openSession, parseTarget, type PostgresSession, postgresErrorText } from "../../e2e/support/postgres/client.ts";
import { createFreshDatabase, type FreshDatabase } from "./fresh-database.ts";
import { manifestJsonWithSchema } from "./manifest.ts";

// The addon of these tests is the dev build that HORSIES_NATIVE_ADDON_PATH names.
void requireDevAddon();

/** A database URL whose connect is refused at once: nothing listens on port 1. */
const REFUSED_DATABASE_URL = "postgresql://horsies@127.0.0.1:1/none";

/** The outcome names of a run that did not reach the database: the broker did not connect, or no session checked out. */
const NOT_REACHED_OUTCOMES: readonly string[] = ["CONNECT_FAILED", "DATABASE_UNAVAILABLE"];

/** One run on a new handle of `url` (schema mode `OBSERVE_ONLY`, as the command builds it), cancelled first when `cancelFirst`. */
async function upgradeOnce(url: string, cancelFirst: "cancelFirst" | "noCancel"): Promise<UpgradeEnded> {
  const handle = buildCoreHandle(manifestJsonWithSchema(url, false, "OBSERVE_ONLY"), "PRODUCER");
  const cancel = newUpgradeCancel();

  if (cancelFirst === "cancelFirst") {
    cancelUpgrade(cancel);
    cancelUpgrade(cancel);
  }

  try {
    return await runUpgrade(handle, cancel);
  } finally {
    await handle.close();
  }
}

/** A session on `url`. Fails the test when it does not open. */
async function sessionOn(url: string): Promise<PostgresSession> {
  const target = parseTarget(url);

  assert.ok(target.ok, `the URL of the new database parses: ${target.ok ? "" : postgresErrorText(target.error)}`);

  const opened = await openSession(target.value);

  assert.ok(opened.ok, `a session opens: ${opened.ok ? "" : postgresErrorText(opened.error)}`);

  return opened.value;
}

/** The first value of the first row of `sql` on `session`. Fails the test when the query fails. */
async function firstValue(session: PostgresSession, sql: string): Promise<string | null> {
  const read = await session.query(sql);

  assert.ok(read.ok, `${sql}: ${read.ok ? "" : postgresErrorText(read.error)}`);

  return read.value.rows[0]?.[0] ?? null;
}

/** Assert that `ended` is the record `kind` of the outcome `outcome`, with the core's report text. */
function assertEnded(ended: UpgradeEnded, kind: UpgradeEnded["kind"], outcome: string): void {
  assert.equal(ended.kind, kind, ended.text);
  assert.equal(ended.outcome, outcome, ended.text);
  assert.ok(ended.text.startsWith(`horsies upgrade: ${outcome}: `), ended.text);
}

describe("the upgrade area of the addon", () => {
  let database: FreshDatabase;

  before(async () => {
    database = await createFreshDatabase();
  });

  after(async () => {
    await database.drop();
  });

  test("an empty database with no live worker: the chain is installed and the first line settles", async () => {
    assertEnded(await upgradeOnce(database.url, "noCancel"), "done", "FIRST_LINE_SETTLED");

    const session = await sessionOn(database.url);

    try {
      assert.equal(await firstValue(session, "SELECT state FROM horsies_release_line_state()"), "SETTLED");
    } finally {
      await session.close();
    }
  });

  test("a second run on the settled database is ALREADY_SETTLED", async () => {
    assertEnded(await upgradeOnce(database.url, "noCancel"), "done", "ALREADY_SETTLED");
  });

  test("a run cancelled before it starts is INTERRUPTED and writes nothing", async () => {
    const ended = await upgradeOnce(database.url, "cancelFirst");

    assertEnded(ended, "refused", "INTERRUPTED");
    assert.ok(ended.text.endsWith("nothing was written"), ended.text);
  });

  test("a run while another session holds the advance is ADVANCE_IN_PROGRESS", async () => {
    const holder = await sessionOn(database.url);

    try {
      assert.equal(await firstValue(holder, "SELECT pg_try_advisory_lock(horsies_release_line_advance_key())"), "t");
      assertEnded(await upgradeOnce(database.url, "noCancel"), "refused", "ADVANCE_IN_PROGRESS");
    } finally {
      await holder.close();
    }
  });

  test("a withdraw on the settled database is NOT_REQUESTED and writes nothing", async () => {
    const handle = buildCoreHandle(manifestJsonWithSchema(database.url, false, "OBSERVE_ONLY"), "PRODUCER");

    try {
      const ended = await withdrawUpgrade(handle);

      assert.equal(ended.kind, "refused", ended.text);
      assert.equal(ended.outcome, "NOT_REQUESTED", ended.text);
      assert.ok(ended.text.startsWith("horsies upgrade --withdraw: NOT_REQUESTED: "), ended.text);
    } finally {
      await handle.close();
    }
  });

  test("a database that cannot be reached is refused, and the run reached nothing", async () => {
    const ended = await upgradeOnce(REFUSED_DATABASE_URL, "noCancel");

    assert.equal(ended.kind, "refused", ended.text);
    assert.ok(NOT_REACHED_OUTCOMES.includes(ended.outcome), ended.text);
  });
});
