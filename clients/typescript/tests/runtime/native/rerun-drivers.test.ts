// `app.rerunTaskIn` and `app.commandResult` of a rerun id with a built addon, a database, and each driver adapter:
// `pg` and `postgres.js`. One case per answer of the statements that a database can give here, per state of a `pg`
// connection, and per answer of the command read. The drivers are dev dependencies of the tests; this file loads them
// at run time, so the type check needs neither.
//
// Each rerun runs in a transaction that the test owns. The test, not the rerun, ends it.

import assert from "node:assert/strict";
import { randomUUID } from "node:crypto";
import { after, before, describe, test } from "node:test";

import type { CallerTransaction } from "../../../horsies/src/caller/caller.ts";
import { pgTransaction } from "../../../horsies/src/caller/pg.ts";
import type { PgTextQuery, PgTextResult } from "../../../horsies/src/caller/pg.ts";
import { postgresTransaction } from "../../../horsies/src/caller/postgres.ts";
import type { PostgresTransactionSql } from "../../../horsies/src/caller/postgres.ts";
import { TaskId } from "../../../horsies/src/contract/ids.ts";
import type { Horsies } from "../../../horsies/src/index.ts";
import { requireDevAddon } from "../../../horsies/src/native/dev-addon.ts";
import { mintTaskId } from "../../../horsies/src/native/process-core/process-core.ts";
import type { RerunInError } from "../../../horsies/src/rerun/rerun-in-errors.ts";
import type { RerunApplied, RerunCommand, RerunCommandId, RerunRefused } from "../../../horsies/src/rerun/types.ts";
import type { Queued } from "../../../horsies/src/send-in/types.ts";
import type { Result } from "../../../horsies/src/wire/result.ts";
import { createFreshDatabase, type FreshDatabase } from "./fresh-database.ts";
import { testDatabaseUrl } from "./manifest.ts";
import { closeApp, KEEP_POLICY, sendCancelled, sendPending, sentApp } from "./sent-support.ts";

// The addon of these tests is the dev build that HORSIES_NATIVE_ADDON_PATH names.
void requireDevAddon();

/** The answer of one rerun in the caller's transaction. */
type RerunOutcome = Result<Queued<RerunApplied, RerunRefused>, RerunInError>;

/** The part of a `pg` client that the tests call. */
interface PgTestClient {
  connect(): Promise<void>;
  query(config: PgTextQuery): Promise<PgTextResult>;
  query(text: string): Promise<object>;
  getTransactionStatus(): string | null;
  end(): Promise<void>;
}

/** The part of the `pg` module that the tests call. */
interface PgModule {
  readonly Client: new (config: { readonly connectionString: string; readonly binary?: boolean }) => PgTestClient;
}

/** A parameter of `postgres.js`, which the tests pass through. */
interface PostgresParameter {
  readonly type: number;
}

/** The part of a root `sql` of `postgres.js` that the tests call. */
interface PostgresTestSql {
  begin<T>(callback: (sql: PostgresTransactionSql<PostgresParameter>) => Promise<T>): Promise<T>;
  end(): Promise<void>;
}

/** The `postgres` function of `postgres.js`. */
type PostgresModule = (url: string, options: { readonly onnotice: () => void }) => PostgresTestSql;

/** A retention period that no install of the tests registers. */
const UNREGISTERED_DAYS = 1777;

/** The default export of the driver package `name`. Throws when the dev dependency is missing. */
async function driverDefault(name: "pg" | "postgres"): Promise<object> {
  // A specifier of type `string`: the type check does not resolve the package.
  const specifier: string = name;

  try {
    // SAFETY: an import of a package gives its module namespace, whose `default` is the export of the package.
    const loaded = (await import(specifier)) as { readonly default: object };

    return loaded.default;
  } catch (cause) {
    throw new Error(`the rerun driver tests need the dev dependency ${name} in clients/typescript/tests`, { cause });
  }
}

async function pg(): Promise<PgModule> {
  // SAFETY: `pg` exports `Client`, a class with these methods (`@types/pg`).
  return (await driverDefault("pg")) as PgModule;
}

async function postgres(): Promise<PostgresModule> {
  // SAFETY: the default export of `postgres` is this function (`postgres/types`).
  return (await driverDefault("postgres")) as PostgresModule;
}

/** How a test ends its transaction. */
type TransactionEnd = "commit" | "rollback";

/** Run `body` in a `pg` transaction on `url`, then end it as `end` says. */
async function inPg<T>(url: string, end: TransactionEnd, body: (transaction: CallerTransaction) => Promise<T>): Promise<T> {
  const client = new (await pg()).Client({ connectionString: url });

  await client.connect();

  try {
    await client.query("BEGIN");

    const answer = await body(pgTransaction(client));

    await client.query(end === "commit" ? "COMMIT" : "ROLLBACK");

    return answer;
  } finally {
    await client.end();
  }
}

/** The rollback of `sql.begin`: a throw of its callback rolls the transaction back. */
class RollBack<T> extends Error {
  readonly answer: T;

  constructor(answer: T) {
    super("the test rolls the transaction back");
    this.answer = answer;
  }
}

/** Run `body` in a `postgres.js` transaction on `url`, then end it as `end` says. */
async function inPostgres<T>(url: string, end: TransactionEnd, body: (transaction: CallerTransaction) => Promise<T>): Promise<T> {
  const sql = (await postgres())(url, { onnotice: () => undefined });

  try {
    return await sql.begin(async (transactionSql) => {
      const answer = await body(postgresTransaction(transactionSql));

      if (end === "rollback") {
        throw new RollBack(answer);
      }

      return answer;
    });
  } catch (cause) {
    if (cause instanceof RollBack) {
      // SAFETY: the callback of this call threw the value with the answer of `body`, of type `T`.
      return cause.answer as T;
    }

    throw cause;
  } finally {
    await sql.end();
  }
}

/** The adapters under test, each with its transaction runner. */
const PG_DRIVER = { name: "pg", run: inPg } as const;
const POSTGRES_JS_DRIVER = { name: "postgres.js", run: inPostgres } as const;
const DRIVERS: readonly { readonly name: string; readonly run: typeof inPg }[] = [PG_DRIVER, POSTGRES_JS_DRIVER];

type Driver = (typeof DRIVERS)[number];

/** An unkeyed command for an unsent UUIDv7, with no deadline. */
function unsentCommand(): RerunCommand {
  const minted = mintTaskId();

  assert.ok(minted.kind === "minted");

  const sourceTaskId = TaskId.parse(minted.taskId);

  assert.ok(sourceTaskId.ok, "the core mints a canonical UUID text");

  return { sourceTaskId: sourceTaskId.value, goodUntil: { kind: "none" } };
}

/** A keyed command of `source` with no deadline. */
function keyedCommand(source: TaskId, key: string = `rerun-in-${randomUUID()}`): RerunCommand {
  return { sourceTaskId: source, goodUntil: { kind: "none" }, idempotencyKey: key };
}

/** The command id of a queued rerun. */
function queued(outcome: RerunOutcome): RerunCommandId {
  assert.ok(outcome.ok, JSON.stringify(outcome));

  return outcome.value.commandId;
}

/** The number of rows of the task `taskId` in the live table and in history, read on a connection of its own. */
async function rowsOfTask(taskId: string): Promise<number> {
  const client = new (await pg()).Client({ connectionString: testDatabaseUrl() });

  await client.connect();

  try {
    const result = await client.query({
      text: `SELECT (SELECT count(*) FROM horsies_tasks WHERE id = $1::uuid)
                  + (SELECT count(*) FROM horsies_task_history WHERE task_id = $1::uuid)`,
      values: [taskId],
      rowMode: "array",
    });

    const count = Number(result.rows[0]?.[0] ?? Number.NaN);

    assert.ok(Number.isInteger(count), "the count is an integer cell");

    return count;
  } finally {
    await client.end();
  }
}

/** A deadline with every microsecond digit set, a year ahead: it holds a value in each part of the stored time. */
function microsecondDeadline(): Temporal.Instant {
  return Temporal.Instant.from(`${String(Temporal.Now.plainDateISO().year + 1)}-03-04T05:06:07.123456Z`);
}

describe("app.rerunTaskIn with a database", () => {
  let app: Horsies;

  before(() => {
    app = sentApp(testDatabaseUrl(), "keep");
  });

  after(async () => {
    await closeApp(app);
  });

  const committedRerun = (driver: Driver) => async (): Promise<void> => {
    const source = await sendCancelled(app, 20);

    const commandId = queued(await driver.run(testDatabaseUrl(), "commit", async (transaction) =>
      app.rerunTaskIn({ transaction, database: "core" }, keyedCommand(source), KEEP_POLICY),
    ));

    assert.equal(await rowsOfTask(commandId.text), 1);
    assert.deepEqual(await app.commandResult(commandId), {
      ok: true,
      value: { kind: "commandApplied", answer: { kind: "enqueued", newTaskId: commandId.text, sourceTaskId: source, rerunRootTaskId: source } },
    });
  };

  const rolledBackRerun = (driver: Driver) => async (): Promise<void> => {
    const source = await sendCancelled(app, 21);

    const commandId = queued(await driver.run(testDatabaseUrl(), "rollback", async (transaction) =>
      app.rerunTaskIn({ transaction, database: "core" }, keyedCommand(source), KEEP_POLICY),
    ));

    assert.equal(await rowsOfTask(commandId.text), 0);
    assert.deepEqual(await app.commandResult(commandId), { ok: true, value: { kind: "commandNotRecorded" } });
  };

  test("pg: a committed rerun is Queued, its task is written, and its answer is commandApplied enqueued with the lineage", committedRerun(PG_DRIVER));
  test("postgres.js: a committed rerun is Queued, its task is written, and its answer is commandApplied enqueued with the lineage", committedRerun(POSTGRES_JS_DRIVER));
  test("pg: a rolled back rerun leaves no row, and its answer is commandNotRecorded", rolledBackRerun(PG_DRIVER));
  test("postgres.js: a rolled back rerun leaves no row, and its answer is commandNotRecorded", rolledBackRerun(POSTGRES_JS_DRIVER));

  for (const driver of DRIVERS) {
    test(`${driver.name}: the same keyed command in a second transaction is Queued, and its answer is the key replay of the first task`, async () => {
      const command = keyedCommand(await sendCancelled(app, 22));

      const first = queued(await driver.run(testDatabaseUrl(), "commit", async (transaction) =>
        app.rerunTaskIn({ transaction, database: "core" }, command, KEEP_POLICY),
      ));

      const second = queued(await driver.run(testDatabaseUrl(), "commit", async (transaction) =>
        app.rerunTaskIn({ transaction, database: "core" }, command, KEEP_POLICY),
      ));

      assert.notEqual(second.text, first.text);
      assert.deepEqual(await app.commandResult(second), {
        ok: true,
        value: { kind: "commandApplied", answer: { kind: "keyReplay", existingTaskId: first.text } },
      });
      assert.deepEqual(await app.rerunTask(command, KEEP_POLICY), { ok: true, value: { kind: "keyReplay", existingTaskId: first.text } });
    });

    test(`${driver.name}: a live source is refused at the call, the transaction stays usable, and the commit records the refusal`, async () => {
      const source = await sendPending(app, 23);

      const refused = await driver.run(testDatabaseUrl(), "commit", async (transaction) => {
        const outcome = await app.rerunTaskIn({ transaction, database: "core" }, keyedCommand(source), KEEP_POLICY);
        const usable = await transaction.queryOne({ name: "probe", sql: "SELECT 1::text", parameters: [], columns: [{ name: "text", type: "text" }] });

        return { outcome, usable: usable.ok };
      });

      assert.ok(!refused.outcome.ok && refused.outcome.error.kind === "refused", JSON.stringify(refused.outcome));
      assert.deepEqual(refused.outcome.error.refusal, { kind: "sourceLive", sourceTaskId: source });
      assert.deepEqual([refused.outcome.error.transactionAfter, refused.outcome.error.retry, refused.usable], ["USABLE_ANSWER_WRITTEN", "WHEN_CAUSE_CLEARS", true]);
      assert.equal(await rowsOfTask(refused.outcome.error.commandId.text), 0);
      assert.deepEqual(await app.commandResult(refused.outcome.error.commandId), {
        ok: true,
        value: { kind: "commandRefused", refusal: { kind: "sourceLive", sourceTaskId: source } },
      });
    });

    test(`${driver.name}: an unsent source is refused sourceAbsent, and the commit records it with its source`, async () => {
      const command = unsentCommand();

      const outcome = await driver.run(testDatabaseUrl(), "commit", async (transaction) =>
        app.rerunTaskIn({ transaction, database: "core" }, command, KEEP_POLICY),
      );

      const refusal = { kind: "sourceAbsent", sourceTaskId: command.sourceTaskId, reason: "WITHIN_RETAINED_HISTORY" };

      assert.ok(!outcome.ok && outcome.error.kind === "refused", JSON.stringify(outcome));
      assert.deepEqual(outcome.error.refusal, refusal);
      assert.deepEqual(await app.commandResult(outcome.error.commandId), { ok: true, value: { kind: "commandRefused", refusal } });
    });

    test(`${driver.name}: a period with no class row is refused retentionClassNotRegistered and writes nothing`, async () => {
      const source = await sendCancelled(app, 24);

      const outcome = await driver.run(testDatabaseUrl(), "commit", async (transaction) =>
        app.rerunTaskIn({ transaction, database: "core" }, keyedCommand(source), {
          ...KEEP_POLICY,
          retention: { kind: "period", days: UNREGISTERED_DAYS },
        }),
      );

      assert.ok(!outcome.ok && outcome.error.kind === "refused", JSON.stringify(outcome));
      assert.deepEqual(outcome.error.refusal, {
        kind: "retentionClassNotRegistered",
        sourceTaskId: source,
        classKey: `standard_${String(UNREGISTERED_DAYS)}d`,
      });
      assert.deepEqual([outcome.error.transactionAfter, outcome.error.retry], ["USABLE_NOTHING_WRITTEN", "IN_NEW_TRANSACTION"]);
      assert.deepEqual(await app.commandResult(outcome.error.commandId), { ok: true, value: { kind: "commandNotRecorded" } });
    });

    test(`${driver.name}: a keyed rerun with a deadline sends each parameter type, and the detail read gives the deadline to the microsecond`, async () => {
      const goodUntil = microsecondDeadline();
      const command: RerunCommand = { ...keyedCommand(await sendCancelled(app, 25)), goodUntil: { kind: "until", at: goodUntil } };

      const commandId = queued(await driver.run(testDatabaseUrl(), "commit", async (transaction) =>
        app.rerunTaskIn({ transaction, database: "core" }, command, KEEP_POLICY),
      ));

      const parsed = TaskId.parse(commandId.text);

      assert.ok(parsed.ok, "the command id is the canonical id of the new task");

      const detail = await app.monitoring.getTaskDetail(parsed.value);

      assert.ok(detail.ok && detail.value.kind === "found", JSON.stringify(detail));
      assert.equal(detail.value.taskDetail.taskRow.goodUntil?.epochNanoseconds, goodUntil.epochNanoseconds);
    });

    test(`${driver.name}: an undeclared app database is APP_DATABASE_NOT_DECLARED, and nothing runs`, async () => {
      const outcome = await driver.run(testDatabaseUrl(), "rollback", async (transaction) =>
        app.rerunTaskIn({ transaction, database: "billing" }, unsentCommand(), KEEP_POLICY),
      );

      assert.ok(!outcome.ok && outcome.error.kind === "appDatabaseNotDeclared", JSON.stringify(outcome));
      assert.equal(outcome.error.transactionAfter, "UNCHANGED");
    });
  }

  test("a rerun id parsed from its text reads the same answer", async () => {
    const commandId = queued(await inPg(testDatabaseUrl(), "commit", async (transaction) =>
      app.rerunTaskIn({ transaction, database: "core" }, keyedCommand(await sendCancelled(app, 26)), KEEP_POLICY),
    ));

    const parsed = app.parseRerunCommandId(commandId.text);

    assert.ok(parsed.ok);
    assert.deepEqual(await app.commandResult(parsed.value), await app.commandResult(commandId));
  });

  test("pg: a client with no BEGIN is TRANSACTION_NOT_USABLE NO_OPEN_TRANSACTION, and no statement runs", async () => {
    const client = new (await pg()).Client({ connectionString: testDatabaseUrl() });

    await client.connect();

    try {
      const outcome = await app.rerunTaskIn({ transaction: pgTransaction(client), database: "core" }, unsentCommand(), KEEP_POLICY);

      assert.ok(!outcome.ok && outcome.error.kind === "transactionNotUsable", JSON.stringify(outcome));
      assert.deepEqual([outcome.error.reason, outcome.error.transactionAfter], ["NO_OPEN_TRANSACTION", "UNCHANGED"]);
      assert.equal(client.getTransactionStatus(), "I");
    } finally {
      await client.end();
    }
  });

  test("pg: a failed transaction is TRANSACTION_NOT_USABLE FAILED_TRANSACTION", async () => {
    const client = new (await pg()).Client({ connectionString: testDatabaseUrl() });

    await client.connect();

    try {
      await client.query("BEGIN");
      await assert.rejects(client.query("SELECT 1 / 0"));
      // pg sets the failed status at the ReadyForQuery after the error; the second rejected query waits for it.
      await assert.rejects(client.query("SELECT 1"));

      const outcome = await app.rerunTaskIn({ transaction: pgTransaction(client), database: "core" }, unsentCommand(), KEEP_POLICY);

      assert.ok(!outcome.ok && outcome.error.kind === "transactionNotUsable", JSON.stringify(outcome));
      assert.equal(outcome.error.reason, "FAILED_TRANSACTION");
    } finally {
      await client.query("ROLLBACK");
      await client.end();
    }
  });

  test("pg: a client closed in its transaction is STATEMENT_FAILED with the driver's error, ABORTED", async () => {
    const client = new (await pg()).Client({ connectionString: testDatabaseUrl() });

    await client.connect();
    await client.query("BEGIN");
    await client.end();

    const outcome = await app.rerunTaskIn({ transaction: pgTransaction(client), database: "core" }, unsentCommand(), KEEP_POLICY);

    assert.ok(!outcome.ok && outcome.error.kind === "statementFailed", JSON.stringify(outcome));
    assert.deepEqual(outcome.error.sqlState, { kind: "notADatabaseError" });
    assert.equal(outcome.error.driverError.message, "Client was closed and is not queryable");
    assert.equal(outcome.error.transactionAfter, "ABORTED");
  });

  test("pg: a client with binary: true is TRANSACTION_NOT_USABLE RESULT_NOT_TEXT, MAY_HAVE_WRITTEN", async () => {
    const client = new (await pg()).Client({ connectionString: testDatabaseUrl(), binary: true });

    await client.connect();

    try {
      await client.query("BEGIN");

      const outcome = await app.rerunTaskIn({ transaction: pgTransaction(client), database: "core" }, unsentCommand(), KEEP_POLICY);

      assert.ok(!outcome.ok && outcome.error.kind === "transactionNotUsable", JSON.stringify(outcome));
      assert.deepEqual([outcome.error.reason, outcome.error.transactionAfter], ["RESULT_NOT_TEXT", "MAY_HAVE_WRITTEN"]);
    } finally {
      await client.query("ROLLBACK");
      await client.end();
    }
  });

  test("postgres.js: a transaction sql after its end is STATEMENT_FAILED with the driver's error", async () => {
    const sql = (await postgres())(testDatabaseUrl(), { onnotice: () => undefined });
    const ended = await sql.begin(async (transactionSql) => transactionSql);

    await sql.end();

    const outcome = await app.rerunTaskIn({ transaction: postgresTransaction(ended), database: "core" }, unsentCommand(), KEEP_POLICY);

    assert.ok(!outcome.ok && outcome.error.kind === "statementFailed", JSON.stringify(outcome));
    assert.ok(outcome.error.driverError instanceof Error);
  });
});

describe("app.rerunTaskIn on a database that is not the app's horsies database", () => {
  let app: Horsies;
  let plain: FreshDatabase;
  let other: FreshDatabase;
  let otherApp: Horsies;

  before(async () => {
    app = sentApp(testDatabaseUrl(), "keep");
    plain = await createFreshDatabase();
    other = await createFreshDatabase();
    // A send of a second app installs the horsies schema, and so a second installation, in the database `other`.
    otherApp = sentApp(other.url, "keep");
    await sendPending(otherApp, 0);
  });

  after(async () => {
    await closeApp(otherApp);
    await closeApp(app);
    await plain.drop();
    await other.drop();
  });

  for (const driver of DRIVERS) {
    test(`${driver.name}: a database with no horsies schema is HORSIES_SCHEMA_MISSING, and the transaction is aborted`, async () => {
      const outcome = await driver.run(plain.url, "rollback", async (transaction) =>
        app.rerunTaskIn({ transaction, database: "core" }, unsentCommand(), KEEP_POLICY),
      );

      assert.ok(!outcome.ok && outcome.error.kind === "horsiesSchemaMissing", JSON.stringify(outcome));
      assert.equal(outcome.error.transactionAfter, "ABORTED");
    });

    test(`${driver.name}: another installation is TRANSACTION_ON_OTHER_DATABASE after the read, and nothing is written`, async () => {
      const outcome = await driver.run(other.url, "commit", async (transaction) =>
        app.rerunTaskIn({ transaction, database: "core" }, unsentCommand(), KEEP_POLICY),
      );

      assert.ok(!outcome.ok && outcome.error.kind === "transactionOnOtherDatabase", JSON.stringify(outcome));
      assert.equal(outcome.error.found.kind, "recorded");
      assert.equal(outcome.error.transactionAfter, "USABLE_NOTHING_WRITTEN");
    });
  }
});
