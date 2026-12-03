// `app.sendIn` and `app.commandResult` with a built addon, a database, and each driver adapter: `pg` and `postgres.js`.
// One case per answer of the statement that a database can give here, per state of a `pg` connection, and per answer
// of the command read. The drivers are dev dependencies of the tests; this file loads them at run time.
//
// Each send runs in a transaction that the test owns. The test, not the send, ends it.

import assert from "node:assert/strict";
import { randomUUID } from "node:crypto";
import { after, before, describe, test } from "node:test";
import { setTimeout as delay } from "node:timers/promises";

import type { CallerTransaction } from "../../../horsies/src/caller/caller.ts";
import { pgTransaction } from "../../../horsies/src/caller/pg.ts";
import type { PgTextQuery, PgTextResult } from "../../../horsies/src/caller/pg.ts";
import { postgresTransaction } from "../../../horsies/src/caller/postgres.ts";
import type { PostgresTransactionSql } from "../../../horsies/src/caller/postgres.ts";
import { OutageTolerance } from "../../../horsies/src/config/outage-tolerance.ts";
import { defineTask } from "../../../horsies/src/contract/public.ts";
import { Horsies } from "../../../horsies/src/index.ts";
import { requireDevAddon } from "../../../horsies/src/native/dev-addon.ts";
import { AppDatabase } from "../../../horsies/src/send-in/app-databases.ts";
import type { TaskSendInError } from "../../../horsies/src/send-in/errors.ts";
import type { CommandId, Queued, TaskSendApplied, TaskSendRefused } from "../../../horsies/src/send-in/types.ts";
import { h } from "../../../horsies/src/wire/public.ts";
import type { Result } from "../../../horsies/src/wire/result.ts";
import { createFreshDatabase, type FreshDatabase } from "./fresh-database.ts";
import { closeApp } from "./sent-support.ts";
import { testDatabaseUrl } from "./manifest.ts";

// The addon of these tests is the dev build that HORSIES_NATIVE_ADDON_PATH names.
void requireDevAddon();

/** The task of the tests. */
const receipt = defineTask({ name: "send_in_receipt_probe", input: { orderId: h.int() }, output: h.null() });

/** A retention period that no install of the tests registers. */
const UNREGISTERED_DAYS = 1777;

type SendOutcome = Result<Queued<TaskSendApplied<null, string>, TaskSendRefused>, TaskSendInError>;

/** A notification that a `pg` client receives. */
interface PgNotification {
  readonly channel: string;
  readonly payload?: string;
}

/** The part of a `pg` client that the tests call. */
interface PgTestClient {
  connect(): Promise<void>;
  query(config: PgTextQuery): Promise<PgTextResult>;
  query(text: string): Promise<object>;
  getTransactionStatus(): string | null;
  on(event: "notification", listener: (notification: PgNotification) => void): void;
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
  /** Ends the connections; `timeout: 0` destroys them at once. */
  end(options?: { readonly timeout: number }): Promise<void>;
}

/** The `postgres` function of `postgres.js`. */
type PostgresModule = (url: string, options: { readonly onnotice: () => void }) => PostgresTestSql;

/** The default export of the driver package `name`. Throws when the dev dependency is missing. */
async function driverDefault(name: "pg" | "postgres"): Promise<object> {
  const specifier: string = name;

  try {
    // SAFETY: an import of a package gives its module namespace, whose `default` is the export of the package.
    const loaded = (await import(specifier)) as { readonly default: object };

    return loaded.default;
  } catch (cause) {
    throw new Error(`the send-in driver tests need the dev dependency ${name} in clients/typescript/tests`, { cause });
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

/** The app of `databaseUrl` that declares the app database `core` in the horsies database. */
function sendInApp(databaseUrl: string): Horsies {
  const created = Horsies.create({
    database: { databaseUrl: { kind: "value", value: databaseUrl } },
    databaseOutageTolerance: OutageTolerance.none(),
    idempotencyKeyHorizon: Temporal.Duration.from({ days: 1 }),
    appDatabases: { core: AppDatabase.sameAsHorsiesDatabase() },
    tasks: [receipt],
  });

  if (!created.ok) {
    assert.fail(`Horsies.create refused: ${created.error.refusals.map((refusal) => refusal.message).join("; ")}`);
  }

  return created.value;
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

/** The count of the task rows of the probe task in the test database, as text. */
async function probeRows(): Promise<string | null | undefined> {
  const client = new (await pg()).Client({ connectionString: testDatabaseUrl() });

  await client.connect();

  try {
    const result = await client.query({
      text: `SELECT count(*)::text FROM horsies_tasks WHERE task_name = '${receipt.name}'`,
      rowMode: "array",
    });

    return result.rows[0]?.[0];
  } finally {
    await client.end();
  }
}

/** The command id of a queued send. */
function queued(outcome: SendOutcome): CommandId<TaskSendApplied<null, string>, TaskSendRefused> {
  assert.ok(outcome.ok, JSON.stringify(outcome));

  return outcome.value.commandId;
}

describe("app.sendIn with a database", () => {
  let app: Horsies;

  before(() => {
    app = sendInApp(testDatabaseUrl());
  });

  after(async () => {
    await closeApp(app);
  });

  const committedSend = (driver: Driver) => async (): Promise<void> => {
    const commandId = queued(await driver.run(testDatabaseUrl(), "commit", async (transaction) =>
      app.sendIn({ transaction, database: "core" }, receipt, { orderId: 1 }),
    ));

    const answer = await app.commandResult(commandId);

    assert.ok(answer.ok && answer.value.kind === "commandApplied", JSON.stringify(answer));
    assert.equal(answer.value.answer.kind, "taskEnqueued");
    assert.equal(answer.value.answer.handle.taskId, commandId.text);
  };

  const rolledBackSend = (driver: Driver) => async (): Promise<void> => {
    const commandId = queued(await driver.run(testDatabaseUrl(), "rollback", async (transaction) =>
      app.sendIn({ transaction, database: "core" }, receipt, { orderId: 2 }),
    ));

    assert.deepEqual(await app.commandResult(commandId), { ok: true, value: { kind: "commandNotRecorded" } });
  };

  test("pg: a committed send is Queued, and its answer is commandApplied taskEnqueued", committedSend(PG_DRIVER));
  test("postgres.js: a committed send is Queued, and its answer is commandApplied taskEnqueued", committedSend(POSTGRES_JS_DRIVER));
  test("pg: a rolled back send leaves no record, and its answer is commandNotRecorded", rolledBackSend(PG_DRIVER));
  test("postgres.js: a rolled back send leaves no record, and its answer is commandNotRecorded", rolledBackSend(POSTGRES_JS_DRIVER));

  for (const driver of DRIVERS) {
    test(`${driver.name}: the answer read before the caller's commit is commandNotRecorded`, async () => {
      const before = await driver.run(testDatabaseUrl(), "commit", async (transaction) => {
        const commandId = queued(await app.sendIn({ transaction, database: "core" }, receipt, { orderId: 3 }));

        return { commandId, answer: await app.commandResult(commandId) };
      });

      assert.deepEqual(before.answer, { ok: true, value: { kind: "commandNotRecorded" } });
      assert.equal((await app.commandResult(before.commandId)).ok, true);
    });

    test(`${driver.name}: a key that another command holds is refused at the call, and the transaction stays usable`, async () => {
      const key = `send-in-key-${randomUUID()}`;

      const holder = queued(await driver.run(testDatabaseUrl(), "commit", async (transaction) =>
        app.sendIn({ transaction, database: "core" }, receipt, { orderId: 4 }, { idempotencyKey: key }),
      ));

      const refused = await driver.run(testDatabaseUrl(), "commit", async (transaction) => {
        const outcome = await app.sendIn({ transaction, database: "core" }, receipt, { orderId: 5 }, { idempotencyKey: key });
        const usable = await transaction.queryOne({ name: "probe", sql: "SELECT 1::text", parameters: [], columns: [{ name: "text", type: "text" }] });

        return { outcome, usable: usable.ok };
      });

      assert.ok(!refused.outcome.ok && refused.outcome.error.kind === "refused", JSON.stringify(refused.outcome));
      assert.deepEqual(refused.outcome.error.refusal, { kind: "taskKeyConflict", holderTaskId: holder.text });
      assert.equal(refused.outcome.error.transactionAfter, "USABLE_ANSWER_WRITTEN");
      assert.equal(refused.usable, true);

      const answer = await app.commandResult(refused.outcome.error.commandId);

      assert.ok(answer.ok && answer.value.kind === "commandRefused", JSON.stringify(answer));
      assert.deepEqual(answer.value.refusal, { kind: "taskKeyConflict", holderTaskId: holder.text });
    });

    test(`${driver.name}: a period that the app's retention config does not register is VALIDATION_FAILED before the statement`, async () => {
      const outcome = await driver.run(testDatabaseUrl(), "commit", async (transaction) =>
        app.sendIn({ transaction, database: "core" }, receipt, { orderId: 6 }, { retention: { kind: "period", days: UNREGISTERED_DAYS } }),
      );

      assert.ok(!outcome.ok && outcome.error.kind === "validationFailed", JSON.stringify(outcome));
    });

    test(`${driver.name}: an undeclared app database is APP_DATABASE_NOT_DECLARED, and nothing runs`, async () => {
      const outcome = await driver.run(testDatabaseUrl(), "rollback", async (transaction) =>
        app.sendIn({ transaction, database: "billing" }, receipt, { orderId: 7 }),
      );

      assert.ok(!outcome.ok && outcome.error.kind === "appDatabaseNotDeclared", JSON.stringify(outcome));
    });
  }

  test("pg: a client with no BEGIN is TRANSACTION_NOT_USABLE NO_OPEN_TRANSACTION, and no statement runs", async () => {
    const client = new (await pg()).Client({ connectionString: testDatabaseUrl() });

    await client.connect();

    try {
      const outcome = await app.sendIn({ transaction: pgTransaction(client), database: "core" }, receipt, { orderId: 8 });

      assert.ok(!outcome.ok && outcome.error.kind === "transactionNotUsable", JSON.stringify(outcome));
      assert.equal(outcome.error.reason, "NO_OPEN_TRANSACTION");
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

      const outcome = await app.sendIn({ transaction: pgTransaction(client), database: "core" }, receipt, { orderId: 9 });

      assert.ok(!outcome.ok && outcome.error.kind === "transactionNotUsable", JSON.stringify(outcome));
      assert.equal(outcome.error.reason, "FAILED_TRANSACTION");
    } finally {
      await client.query("ROLLBACK");
      await client.end();
    }
  });

  test("pg: a client closed in its transaction is STATEMENT_FAILED notADatabaseError with the driver's error, ABORTED, DRIVER_RULE", async () => {
    const client = new (await pg()).Client({ connectionString: testDatabaseUrl() });

    await client.connect();
    await client.query("BEGIN");
    await client.end();
    // pg keeps the status of its last ready message after end(), so the adapter sends the statement, and pg refuses it.
    assert.equal(client.getTransactionStatus(), "T");

    const outcome = await app.sendIn({ transaction: pgTransaction(client), database: "core" }, receipt, { orderId: 10 });

    assert.ok(!outcome.ok && outcome.error.kind === "statementFailed", JSON.stringify(outcome));
    assert.equal(outcome.error.code, "STATEMENT_FAILED");
    assert.deepEqual(outcome.error.sqlState, { kind: "notADatabaseError" });
    assert.equal(outcome.error.driverError.message, "Client was closed and is not queryable");
    assert.equal(outcome.error.transactionAfter, "ABORTED");
    assert.equal(outcome.error.retry, "DRIVER_RULE");
  });

  test("postgres.js: a transaction whose connection is destroyed is STATEMENT_FAILED connectionLost, ABORTED, WHOLE_TRANSACTION", async () => {
    const sql = (await postgres())(testDatabaseUrl(), { onnotice: () => undefined });
    const errors: TaskSendInError[] = [];
    let sent: Promise<void> = Promise.resolve();

    // The callback destroys the connection of its own transaction, so `sql.begin` fails: the test reads the error of
    // the send, not the result of `sql.begin`. `sql.begin` can reject as soon as the connection closes, before the
    // send settles, so the test waits for the send itself.
    await sql
      .begin(async (transactionSql) => {
        await sql.end({ timeout: 0 });

        sent = app
          .sendIn({ transaction: postgresTransaction(transactionSql), database: "core" }, receipt, { orderId: 15 })
          .then((outcome) => {
            assert.ok(!outcome.ok, "a send on a destroyed connection fails");
            errors.push(outcome.error);
          });
        await sent;
      })
      .catch((cause: unknown) => cause);
    await sent;

    const [error] = errors;

    assert.ok(error !== undefined && error.kind === "statementFailed", JSON.stringify(errors));
    assert.deepEqual(error.sqlState, { kind: "connectionLost" });
    assert.ok(
      ["CONNECTION_DESTROYED", "CONNECTION_ENDED", "CONNECTION_CLOSED"].includes(String(Reflect.get(error.driverError, "code"))),
      error.driverError.message,
    );
    assert.equal(error.transactionAfter, "ABORTED");
    assert.equal(error.retry, "WHOLE_TRANSACTION");
  });

  test("postgres.js: the root sql is TRANSACTION_NOT_USABLE NO_OPEN_TRANSACTION, and no task row is written", async () => {
    const sql = (await postgres())(testDatabaseUrl(), { onnotice: () => undefined });
    const before = await probeRows();

    try {
      // SAFETY: the type of the adapter refuses the root `sql`; a JavaScript caller, a cast or an `any` passes it, as here.
      const root = sql as unknown as PostgresTransactionSql<PostgresParameter>;
      const outcome = await app.sendIn({ transaction: postgresTransaction(root), database: "core" }, receipt, { orderId: 14 });

      assert.ok(!outcome.ok && outcome.error.kind === "transactionNotUsable", JSON.stringify(outcome));
      assert.equal(outcome.error.reason, "NO_OPEN_TRANSACTION");
      assert.equal(outcome.error.transactionAfter, "UNCHANGED");
    } finally {
      await sql.end();
    }

    assert.equal(await probeRows(), before);
  });

  test("pg: a client with binary: true is TRANSACTION_NOT_USABLE RESULT_NOT_TEXT, and the caller rolls back", async () => {
    const client = new (await pg()).Client({ connectionString: testDatabaseUrl(), binary: true });

    await client.connect();

    try {
      await client.query("BEGIN");

      const outcome = await app.sendIn({ transaction: pgTransaction(client), database: "core" }, receipt, { orderId: 11 });

      assert.ok(!outcome.ok && outcome.error.kind === "transactionNotUsable", JSON.stringify(outcome));
      assert.equal(outcome.error.reason, "RESULT_NOT_TEXT");
      assert.equal(outcome.error.transactionAfter, "MAY_HAVE_WRITTEN");
    } finally {
      await client.query("ROLLBACK");
      await client.end();
    }
  });
});

describe("app.sendIn on a database that is not the app's horsies database", () => {
  let app: Horsies;
  let plain: FreshDatabase;
  let other: FreshDatabase;
  let otherApp: Horsies;

  before(async () => {
    app = sendInApp(testDatabaseUrl());
    plain = await createFreshDatabase();
    other = await createFreshDatabase();
    // A send of a second app installs the horsies schema, and so a second installation, in the database `other`.
    otherApp = sendInApp(other.url);
    assert.ok((await otherApp.send(receipt, { orderId: 0 })).ok);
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
        app.sendIn({ transaction, database: "core" }, receipt, { orderId: 12 }),
      );

      assert.ok(!outcome.ok && outcome.error.kind === "horsiesSchemaMissing", JSON.stringify(outcome));
      assert.equal(outcome.error.transactionAfter, "ABORTED");
    });

    test(`${driver.name}: another installation is TRANSACTION_ON_OTHER_DATABASE, and nothing is written`, async () => {
      const outcome = await driver.run(other.url, "commit", async (transaction) =>
        app.sendIn({ transaction, database: "core" }, receipt, { orderId: 13 }),
      );

      assert.ok(!outcome.ok && outcome.error.kind === "transactionOnOtherDatabase", JSON.stringify(outcome));
      assert.equal(outcome.error.found.kind, "recorded");
      assert.equal(outcome.error.transactionAfter, "USABLE_NOTHING_WRITTEN");
    });
  }
});

/** The stored installation id of the database that `client` is connected to, as text. */
async function storedInstallation(client: PgTestClient): Promise<string> {
  const result = await client.query({ text: "SELECT installation_id::text FROM horsies_installation", rowMode: "array" });
  const id = result.rows[0]?.[0];

  assert.ok(id !== undefined && id !== null, "the database holds an installation id");

  return id;
}

/**
 * Reset the installation id of the database at `url` from another connection, and commit at once (the autocommit of
 * the connection). Gives the new id.
 */
async function resetInstallation(url: string): Promise<string> {
  const client = new (await pg()).Client({ connectionString: url });

  await client.connect();

  try {
    const current = await storedInstallation(client);

    const reset = await client.query({
      text: `SELECT outcome, installation_id::text FROM horsies_reset_installation('${current}'::uuid)`,
      rowMode: "array",
    });

    assert.equal(reset.rows[0]?.[0], "RESET");

    const fresh = reset.rows[0]?.[1];

    assert.ok(fresh !== undefined && fresh !== null, "the reset gives the new id");

    return fresh;
  } finally {
    await client.end();
  }
}

/** The count of the task rows of the probe task in the database at `url`, as text. */
async function taskRowsOn(url: string): Promise<string | null | undefined> {
  const client = new (await pg()).Client({ connectionString: url });

  await client.connect();

  try {
    const result = await client.query({
      text: `SELECT count(*)::text FROM horsies_tasks WHERE task_name = '${receipt.name}'`,
      rowMode: "array",
    });

    return result.rows[0]?.[0];
  } finally {
    await client.end();
  }
}

/** A transaction that runs `beforeSecondQuery` when its second statement starts, then delegates every statement to `inner`. */
function withActionBeforeSecondQuery(inner: CallerTransaction, beforeSecondQuery: () => Promise<void>): CallerTransaction {
  let statements = 0;

  return {
    queryOne: async (statement) => {
      statements += 1;

      if (statements === 2) {
        await beforeSecondQuery();
      }

      return inner.queryOne(statement);
    },
  };
}

describe("app.sendIn after an installation reset", () => {
  let fresh: FreshDatabase;
  let app: Horsies;

  before(async () => {
    fresh = await createFreshDatabase();
    app = sendInApp(fresh.url);
    // The first send installs the horsies schema in the database `fresh`.
    assert.ok((await app.send(receipt, { orderId: 0 })).ok);
  });

  after(async () => {
    await closeApp(app);
    await fresh.drop();
  });

  for (const driver of DRIVERS) {
    test(`${driver.name}: a reset between two sends in one transaction: the second send is queued`, async () => {
      const rowsBefore = Number(await taskRowsOn(fresh.url));

      const sent = await driver.run(fresh.url, "commit", async (transaction) => {
        const first = await app.sendIn({ transaction, database: "core" }, receipt, { orderId: 30 });

        await resetInstallation(fresh.url);

        const second = await app.sendIn({ transaction, database: "core" }, receipt, { orderId: 31 });

        return { first, second };
      });

      const firstId = queued(sent.first);
      const secondId = queued(sent.second);

      for (const commandId of [firstId, secondId]) {
        const answer = await app.commandResult(commandId);

        assert.ok(answer.ok && answer.value.kind === "commandApplied", JSON.stringify(answer));
      }

      assert.equal(Number(await taskRowsOn(fresh.url)), rowsBefore + 2);
    });

    test(`${driver.name}: a second reset in the same call is TRANSACTION_ON_OTHER_DATABASE, and nothing is written`, async () => {
      // A committed send, so that the handle has read the installation id that the next reset replaces.
      queued(await driver.run(fresh.url, "commit", async (transaction) =>
        app.sendIn({ transaction, database: "core" }, receipt, { orderId: 32 }),
      ));

      await resetInstallation(fresh.url);

      const rowsBefore = Number(await taskRowsOn(fresh.url));
      let secondReset: string | undefined;

      const outcome = await driver.run(fresh.url, "commit", async (transaction) =>
        app.sendIn(
          {
            transaction: withActionBeforeSecondQuery(transaction, async () => {
              secondReset = await resetInstallation(fresh.url);
            }),
            database: "core",
          },
          receipt,
          { orderId: 33 },
        ),
      );

      assert.ok(secondReset !== undefined, "the second statement ran");
      assert.ok(!outcome.ok && outcome.error.kind === "transactionOnOtherDatabase", JSON.stringify(outcome));
      assert.deepEqual(outcome.error.found, { kind: "recorded", installationId: secondReset });
      assert.equal(outcome.error.transactionAfter, "USABLE_NOTHING_WRITTEN");
      assert.equal(Number(await taskRowsOn(fresh.url)), rowsBefore);
    });
  }
});

/**
 * The bound of the wake of a listener after the caller's commit: well under the poll of a listener that reads no notice
 * (the default `notifyPollIntervalMs`, 5 s).
 */
const WAKE_BOUND_MS = 1_000;

/** How long a test waits after a send of the app, so the drains that the writes of the app's handle started have ended. */
const WARM_UP_DRAINS_END_MS = 1_000;

/**
 * How long a test waits after the caller's rollback: the watch of the caller's commit reads at about 0, 1, 3 and 7 ms,
 * and the first read after the rollback ends it.
 */
const WATCH_END_WAIT_MS = 500;

/** The time between two reads of the notifications that a listener received. */
const LISTENER_READ_INTERVAL_MS = 10;

/** The owed rows of the database `url`, as text. */
async function owedRowsOn(url: string): Promise<string | null | undefined> {
  const client = new (await pg()).Client({ connectionString: url });

  await client.connect();

  try {
    const result = await client.query({ text: "SELECT count(*)::text FROM horsies_notice_outbox", rowMode: "array" });

    return result.rows[0]?.[0];
  } finally {
    await client.end();
  }
}

/** Owes one notice on the database `url` with a raw write, which starts no drain. */
async function oweOn(url: string): Promise<void> {
  const client = new (await pg()).Client({ connectionString: url });

  await client.connect();

  try {
    await client.query("SELECT horsies_owe_notice('send_in_marker', 'owed before the send')");
  } finally {
    await client.end();
  }
}

describe("app.sendIn and the notices of its task", () => {
  let fresh: FreshDatabase;
  let app: Horsies;

  before(async () => {
    fresh = await createFreshDatabase();
    app = sendInApp(fresh.url);
    // The first send installs the horsies schema in the database `fresh`.
    assert.ok((await app.send(receipt, { orderId: 0 })).ok);
  });

  after(async () => {
    await closeApp(app);
    await fresh.drop();
  });

  test("pg: a committed send wakes a listener of task_new well under the listener poll", async () => {
    const listener = new (await pg()).Client({ connectionString: fresh.url });
    const payloads: string[] = [];

    await listener.connect();

    try {
      listener.on("notification", (notification) => {
        payloads.push(notification.payload ?? "");
      });
      await listener.query("LISTEN task_new");

      const commandId = queued(await inPg(fresh.url, "commit", async (transaction) =>
        app.sendIn({ transaction, database: "core" }, receipt, { orderId: 40 }),
      ));

      const committed = performance.now();

      while (!payloads.includes(commandId.text) && performance.now() - committed < WAKE_BOUND_MS) {
        await delay(LISTENER_READ_INTERVAL_MS);
      }

      assert.ok(payloads.includes(commandId.text), `no task_new of ${commandId.text} within ${WAKE_BOUND_MS} ms of the commit`);
    } finally {
      await listener.end();
    }
  });

  test("pg: a rolled back send ends the watch of its commit with no drain", async () => {
    await delay(WARM_UP_DRAINS_END_MS);
    await oweOn(fresh.url);

    queued(await inPg(fresh.url, "rollback", async (transaction) =>
      app.sendIn({ transaction, database: "core" }, receipt, { orderId: 41 }),
    ));
    await delay(WATCH_END_WAIT_MS);

    assert.equal(await owedRowsOn(fresh.url), "1", "no drain ran after the rollback");
  });
});
