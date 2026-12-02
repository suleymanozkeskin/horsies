// The public schema install, `app.installSchema()`, with a built addon and a database: on an empty database it installs
// the chain at the schema version of this build and settles the build's release line; a second call answers the same;
// under OBSERVE_ONLY on the installed database it runs nothing and answers notRun; under OBSERVE_ONLY on an empty
// database the release line refusal is its own variant, and the database stays empty.
//
// Runs only where a built addon exists (`HORSIES_NATIVE_ADDON_PATH`) and `HORSIES_TEST_DATABASE_URL` names a
// throwaway PostgreSQL server; each test database is new.

import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import { after, before, describe, test } from "node:test";

import { appCoreHandle } from "../../../horsies/src/app/core-access.ts";
import { appInternals } from "../../../horsies/src/app/internals.ts";
import { defineTask, h, Horsies, OutageTolerance, type SchemaMode } from "../../../horsies/src/index.ts";
import { requireDevAddon } from "../../../horsies/src/native/dev-addon.ts";
import { openSession, parseTarget, type PostgresSession, postgresErrorText } from "../../e2e/support/postgres/client.ts";
import { createFreshDatabase, type FreshDatabase } from "./fresh-database.ts";

// The addon of these tests is the dev build that HORSIES_NATIVE_ADDON_PATH names.
void requireDevAddon();

/** The release line of this build: the committed `core/contract/release_line`. */
const BUILD_LINE = Number(readFileSync(new URL("../../../../../core/contract/release_line", import.meta.url), "utf8").trim());

const probe = defineTask({ name: "install_schema_probe", input: { n: h.int() }, output: h.int() });

/** The app of the database `url` with the schema mode `schemaMode`, or the failed test with every refusal. */
function appOn(url: string, schemaMode: SchemaMode): Horsies {
  const created = Horsies.create({
    database: { databaseUrl: { kind: "value", value: url } },
    databaseOutageTolerance: OutageTolerance.none(),
    idempotencyKeyHorizon: Temporal.Duration.from({ days: 1 }),
    tasks: [probe],
    schemaMode,
  });

  if (!created.ok) {
    assert.fail(`Horsies.create refused: ${created.error.refusals.map((refusal) => refusal.message).join("; ")}`);
  }

  return created.value;
}

/** Close the core pools of `app`. */
async function closeApp(app: Horsies): Promise<void> {
  await appCoreHandle(appInternals(app).core).close();
}

/** The rows of `sql` on a new session of `url`, each as its column texts. Fails the test when a step fails. */
async function rowsOf(url: string, sql: string): Promise<ReadonlyArray<ReadonlyArray<string | null>>> {
  const target = parseTarget(url);

  assert.ok(target.ok, `the URL of the test database parses: ${target.ok ? "" : postgresErrorText(target.error)}`);

  const opened = await openSession(target.value);

  assert.ok(opened.ok, `a session opens: ${opened.ok ? "" : postgresErrorText(opened.error)}`);

  const session: PostgresSession = opened.value;

  try {
    const read = await session.query(sql);

    assert.ok(read.ok, `${sql}: ${read.ok ? "" : postgresErrorText(read.error)}`);

    return read.value.rows;
  } finally {
    await session.close();
  }
}

describe("app.installSchema on an empty database, then on the installed one", () => {
  let database: FreshDatabase;

  before(async () => {
    database = await createFreshDatabase();
  });

  after(async () => {
    await database.drop();
  });

  test("MIGRATE_AND_VALIDATE installs at the schema version of this build and settles the build's release line", async () => {
    const app = appOn(database.url, "MIGRATE_AND_VALIDATE");

    try {
      const installed = await app.installSchema();

      if (!installed.ok) {
        assert.fail(`the install failed: ${installed.error.code}: ${installed.error.message}`);
      }

      const status = await appCoreHandle(appInternals(app).core).schemaStatus();

      assert.deepEqual(installed.value, { kind: "installed", version: status.expectedVersion });
      assert.equal(status.state, "MATCH");
      assert.deepEqual(await rowsOf(database.url, "SELECT state, settled_line FROM horsies_release_line_state()"), [
        ["SETTLED", String(BUILD_LINE)],
      ]);
      assert.deepEqual(await app.installSchema(), installed);
    } finally {
      await closeApp(app);
    }
  });

  test("OBSERVE_ONLY on the installed database runs nothing and answers notRun", async () => {
    const app = appOn(database.url, "OBSERVE_ONLY");

    try {
      assert.deepEqual(await app.installSchema(), { ok: true, value: { kind: "notRun" } });
    } finally {
      await closeApp(app);
    }
  });
});

describe("app.installSchema under OBSERVE_ONLY on an empty database", () => {
  test("the release line refuses the build with releaseLineNotYetAdvanced, and the database stays empty", async () => {
    const empty = await createFreshDatabase();
    const app = appOn(empty.url, "OBSERVE_ONLY");

    try {
      const answered = await app.installSchema();

      if (answered.ok) {
        assert.fail(`the install answered ${answered.value.kind}`);
      }

      assert.ok(answered.error.code === "RELEASE_LINE_NOT_YET_ADVANCED", answered.error.code);
      assert.equal(answered.error.kind, "releaseLineNotYetAdvanced");
      assert.equal(answered.error.retryable, true);
      assert.equal(answered.error.stored, "no horsies schema");
      assert.equal(answered.error.ownLine, BUILD_LINE);
      assert.deepEqual(await rowsOf(empty.url, "SELECT count(*) FROM pg_tables WHERE tablename LIKE 'horsies%'"), [["0"]]);
    } finally {
      await closeApp(app);
      await empty.drop();
    }
  });
});
