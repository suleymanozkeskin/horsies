---
title: Send in Your Transaction
summary: Send a task inside a transaction that the caller owns with app.sendIn, so the task commits or rolls back with the caller's own writes; declare the app database, read the command's answer with app.commandResult, and handle the closed catalog of TaskSendInError.
related: [rerun, ../tasks/sending-tasks, ../configuration/app-config, ../../operations/atomic-enqueue-and-topology, ../../operations/deployment-topology]
tags: [typescript, sendIn, AppTransaction, appDatabases, commandResult, parseCommandId, Queued, CommandResult, TaskSendInError, pg, postgres]
---

# Send in Your Transaction

A send in your transaction writes the task with one statement inside a transaction that your code owns. The task commits with your own writes, or rolls back with them. The call commits nothing, rolls back nothing and changes no setting.

| Call | What it does |
|------|--------------|
| `app.sendIn({ transaction, database: "core" }, contract, input, options?)` | Sends the task in `transaction`; returns `Queued` with the command id |
| `app.commandResult(commandId)` | Reads the answer of the command after your commit |
| `app.parseCommandId(contract, text)` | Gives the typed command id of a stored text |

The id of the command is the id of the task that the send creates. Before your commit, and after a rollback, the answer is `commandNotRecorded`.

The horsies tables must be in the database of your transaction: the app database is the horsies database itself (`AppDatabase.sameAsHorsiesDatabase()`). A transaction on a database without the horsies schema gets `horsiesSchemaMissing`; a transaction on another horsies database gets `transactionOnOtherDatabase`. The costs of this topology are on [Deployment Topology](/horsies/operations/deployment-topology/).

## Declare the App Database

`appDatabases` in the config of `Horsies.create` names each database whose transactions a send joins. A name is 1 to 63 bytes of `[a-z][a-z0-9_]*`, and an app declares at most 64; `Horsies.create` checks the names with the core's rule and refuses another set with `HRS-235` `CONFIG_INVALID_APP_DATABASES` at `appDatabases`. A value that `AppDatabase.sameAsHorsiesDatabase()` did not make is a `TypeError`. Left out, the app declares none, and every `app.sendIn` is refused with `appDatabaseNotDeclared`. The config writes the set as the core's `app_databases`, so the producer manifest of the app's handle, and of each worker child, carries it.

<!-- ts-check: alone -->
```ts
import { AppDatabase, defineTask, h, Horsies, OutageTolerance } from "horsies";

export const sendReceipt = defineTask({ name: "send_receipt", input: { orderId: h.int() }, output: h.null() });

export function buildApp(url: string): Horsies {
  const created = Horsies.create({
    database: { databaseUrl: { kind: "value", value: url } },
    databaseOutageTolerance: OutageTolerance.none(),
    idempotencyKeyHorizon: Temporal.Duration.from({ days: 3 }),
    appDatabases: { core: AppDatabase.sameAsHorsiesDatabase() },
    tasks: [sendReceipt],
  });

  if (!created.ok) {
    throw new Error(created.error.refusals.map((refusal) => refusal.message).join("; "));
  }

  return created.value;
}
```

`AppDatabase` is an opaque value: a later release adds a location as one more constructor, and no code matches on it.

The call checks `database` against the app's declared names. The handle that sends checks it a second time; in a worker child that handle is the child's producer handle, whose manifest carries the app's declared names.

## Send in a pg Transaction

<!-- ts-check: alone -->
```ts
import type { PoolClient } from "pg";
import { defineTask, h, type Horsies, type Queued, type TaskSendApplied, type TaskSendRefused } from "horsies";
import { pgTransaction } from "horsies/caller/pg";

const sendReceipt = defineTask({ name: "send_receipt", input: { orderId: h.int() }, output: h.null() });

type ReceiptQueued = Queued<TaskSendApplied<null, string>, TaskSendRefused>;

export async function placeOrder(app: Horsies, client: PoolClient, orderId: number): Promise<ReceiptQueued | undefined> {
  await client.query("BEGIN");

  try {
    await client.query("INSERT INTO orders (id) VALUES ($1)", [orderId]);

    const sent = await app.sendIn({ transaction: pgTransaction(client), database: "core" }, sendReceipt, { orderId });

    if (!sent.ok) {
      // A key conflict is known at the call; the transaction is usable, and the order is not placed.
      await client.query("ROLLBACK");
      console.error(sent.error.kind, sent.error.message);
      return undefined;
    }

    await client.query("COMMIT");
    return sent.value;
  } catch (cause) {
    await client.query("ROLLBACK");
    throw cause;
  }
}
```

| Entry | Adapter | Transaction |
|-------|---------|-------------|
| `horsies/caller/pg` | `pgTransaction(client)` | A `pg` `Client` or `PoolClient` on which you ran `BEGIN`. A `Pool` does not compile |
| `horsies/caller/postgres` | `postgresTransaction(sql)` | The transaction `sql` that `sql.begin` of `postgres` gives its callback. The root `sql` does not compile; passed at run time (from JavaScript or through a cast), it runs nothing and gives `transactionNotUsable` with `NO_OPEN_TRANSACTION` |

`app.rerunTaskIn` takes the same adapters. Both adapters send each parameter as text, read each cell as text, and give a driver failure with its SQLSTATE (`sqlState`, a `SqlStateOf`): an error with a text `severity` came from the server, and its `code` is the SQLSTATE. A SQLSTATE wins: after `pg_terminate_backend` the driver reports `57P01`. An error with no SQLSTATE after which the driver reports its connection gone is `connectionLost`; the server rolled your transaction back.

| Driver | `connectionLost` when the error has no SQLSTATE and |
|--------|------------------------------------------------------|
| `pg` | its `code` is `ECONNRESET` or `EPIPE`, its message starts with `Connection terminated`, or the client ended (`end()` ran, the connection ended, or a connection error made it not queryable) |
| `postgres.js` | its `code` is `CONNECTION_CLOSED`, `CONNECTION_ENDED`, `CONNECTION_DESTROYED`, `ECONNRESET` or `EPIPE` |

Any other error with no SQLSTATE is `notADatabaseError`. Another driver implements `CallerTransaction` (`queryOne`), as on [Rerun](/horsies/typescript/operations/rerun/).

## Send in a postgres.js Transaction

<!-- ts-check: alone -->
```ts
import type { Sql } from "postgres";
import { defineTask, h, type Horsies, type TaskSendInError } from "horsies";
import { postgresTransaction } from "horsies/caller/postgres";

const sendReceipt = defineTask({ name: "send_receipt", input: { orderId: h.int() }, output: h.null() });

/** A send error, thrown inside `sql.begin` so that postgres.js rolls the transaction back. */
class SendRolledBack extends Error {
  readonly failure: TaskSendInError;

  constructor(failure: TaskSendInError) {
    super(failure.message);
    this.failure = failure;
  }
}

export async function placeOrder(app: Horsies, sql: Sql, orderId: number): Promise<string> {
  return sql.begin(async (transaction) => {
    await transaction`INSERT INTO orders (id) VALUES (${orderId})`;

    const sent = await app.sendIn(
      { transaction: postgresTransaction(transaction), database: "core" },
      sendReceipt,
      { orderId },
      { idempotencyKey: `receipt-${orderId}` },
    );

    if (!sent.ok) {
      throw new SendRolledBack(sent.error);
    }

    return sent.value.commandId.text;
  });
}
```

The options are those of `app.send`: a delay, a deadline, an idempotency key, a retention.

## Read the Answer

<!-- ts-check: alone -->
```ts
import {
  type CommandId,
  type CommandReadError,
  defineTask,
  h,
  type Horsies,
  type Result,
  type TaskSendApplied,
  type TaskSendRefused,
} from "horsies";

const sendReceipt = defineTask({ name: "send_receipt", input: { orderId: h.int() }, output: h.null() });

function assertNever(value: never): never {
  throw new TypeError(`no case for ${String(value)}`);
}

export async function receiptAnswer(
  app: Horsies,
  commandId: CommandId<TaskSendApplied<null, string>, TaskSendRefused>,
): Promise<Result<string, CommandReadError>> {
  const read = await app.commandResult(commandId);

  if (!read.ok) {
    return read;
  }

  const answer = read.value;

  switch (answer.kind) {
    case "commandApplied":
      return { ok: true, value: `${answer.answer.kind}: task ${answer.answer.handle.taskId}` };
    case "commandRefused":
      return { ok: true, value: `refused: ${answer.refusal.kind}` };
    case "commandPending":
    case "commandNotRecorded":
      return { ok: true, value: answer.kind };
    default:
      return assertNever(answer);
  }
}

export function storedCommandId(app: Horsies, text: string): CommandId<TaskSendApplied<null, string>, TaskSendRefused> | undefined {
  const parsed = app.parseCommandId(sendReceipt, text);

  return parsed.ok ? parsed.value : undefined;
}
```

| `CommandResult` | Meaning |
|-----------------|---------|
| `commandApplied`, `answer.kind: "taskEnqueued"` | The send created the task; `answer.handle.taskId` is the command id |
| `commandApplied`, `answer.kind: "taskKeyReplayed"` | The idempotency key held a task with the same command; `answer.handle` reads that first task |
| `commandRefused`, `refusal.kind: "taskKeyConflict"` | The key holds another command's task (`holderTaskId`). The send wrote only this answer |
| `commandRefused`, `refusal.kind: "taskRetentionClassNotRegistered"` | Not given by a send in the horsies database: that send writes nothing for it and answers `commandNotRecorded` |
| `commandPending` | Not given by a send in the horsies database |
| `commandNotRecorded` | Your transaction has not committed, it rolled back, the send wrote nothing, or the answer is past its retention |

`commandNotRecorded` is final only after your session has ended on the server. After a lost reply to your `COMMIT`, `app.commandResult` tells whether the transaction committed.

`commandId.text` is the canonical UUID text. Store it with your rows, and read it back with `app.parseCommandId(contract, text)`, which refuses another text with `CommandIdInvalid`: `notAUuid`, `notCanonical`, or `notVersion7` (with `version`).

`CommandReadError`:

Each error has `code` (a `CommandReadErrorCode`), `message` (the core's text) and its retry rule. A read writes nothing, so a retry reads again.

| `kind` | `code` | When | Retry |
|--------|--------|------|-------|
| `handleConnectFailed` | `HANDLE_CONNECT_FAILED` | The app's handle could not be opened, or its closed pools could not be opened again | `retry`: `WHEN_CAUSE_CLEARS` or `NEVER`, by the cause |
| `readFailed` | `READ_FAILED` | The read failed | `retry`: `WHEN_CAUSE_CLEARS` or `NEVER`, by the cause |
| `answerUnreadable` | `ANSWER_UNREADABLE` | The stored answer does not decode | `retry`: `NEVER` |
| `seatRelayFull` | `SEAT_RELAY_FULL` | In a `SHARED_THREAD` body: the seat relay held its bound and sent nothing | `retryable: true` |

## Errors

`TaskSendInError` is told apart by `kind`. Every error has `code` and `message`: the errors of the send-in catalog have the code of their class (a `TaskSendInErrorCode`, the `kind` in upper snake case) and the core's text. Each error of the send-in catalog states your transaction after it (`transactionAfter`, the generated catalog `CallerTransactionAfter`) and its retry rule (`retry`, the generated catalog `SendInRetry`).

| `kind` | Cause | `transactionAfter` | `retry` |
|--------|-------|--------------------|---------|
| `suppressed`, `validationFailed`, `payloadTooLarge` | The errors of a plain send before any statement (`SEND_SUPPRESSED`, `VALIDATION_FAILED`, `PAYLOAD_TOO_LARGE`). A task that the app does not list is `validationFailed` | No statement ran: your transaction is as it was | `retryable: false` |
| `seatRelayFull` | In a `SHARED_THREAD` body: the seat relay held its bound and sent nothing (`SEAT_RELAY_FULL`). It comes only before the statement: a send that started holds its place of the relay until it ends | No statement ran: your transaction is as it was | `retryable: true` |
| `appDatabaseNotDeclared` | The app, or the handle that sends, does not declare `database`; `declared` lists the names | `UNCHANGED` | `NEVER` |
| `transactionNotUsable` | `reason`: `NO_OPEN_TRANSACTION` (run `BEGIN` first), `FAILED_TRANSACTION` (roll back), `NOT_CONNECTED`; `RESULT_NOT_TEXT` (a `pg` client with `binary: true`) | `UNCHANGED`; for `RESULT_NOT_TEXT` the statement ran: `MAY_HAVE_WRITTEN` | `NEVER` |
| `handleConnectFailed` | The app's handle could not be opened, install the schema, check the client family or read the installation id (also its second read after a statement found another id; that statement wrote nothing) | `UNCHANGED` | `WHEN_CAUSE_CLEARS` or `NEVER`, by the cause |
| `releaseLineNewer` | The database is at a release line (`stored`) above this build's (`ownLine`) | `USABLE_NOTHING_WRITTEN`; `ABORTED` when `seen.kind` is `missingFunction` | `NEVER` for this build |
| `releaseLineSuperseded` | An advance away from this build's line (`ownLine`) is migrating; `toLine` is the target line | `USABLE_NOTHING_WRITTEN`; `ABORTED` when `seen.kind` is `missingFunction` | `NEVER` for this build |
| `releaseLineNotYetAdvanced` | The database does not admit this build's line yet | `USABLE_NOTHING_WRITTEN` | `AFTER_LINE_SETTLES` |
| `releaseLineMigrationFailed` | An advance from a line below this build's line migrates, and the stored line records a migration of it that failed for good (`fromLine`, `toLine`, `ownLine`, `version`, `sqlstate`, `failure`, `failedAt`). The statement of the send returns the record with its refusal, in the caller's snapshot, so the call reads nothing more | `USABLE_NOTHING_WRITTEN` | `NEVER`: fix the cause, then run `horsies upgrade` with a build of `toLine` |
| `transactionOnOtherDatabase` | Your transaction runs on a horsies database of another installation (`found`) | `USABLE_NOTHING_WRITTEN` | `NEVER` |
| `refused`, `refusal.kind: "taskKeyConflict"` | The idempotency key holds another command's task. `commandId` names the refused command: after a commit, `app.commandResult(commandId)` reads the refusal | `USABLE_ANSWER_WRITTEN`: a commit records the refusal | `NEVER` |
| `refused`, `refusal.kind: "taskRetentionClassNotRegistered"` | The database has no class row for the send's retention | `USABLE_NOTHING_WRITTEN` | `IN_NEW_TRANSACTION`, once the class is registered |
| `horsiesSchemaMissing` | `42883` or `42P01`: no horsies schema, a schema older than this build, or a `search_path` that does not reach it | `ABORTED`: roll back | `NEVER` |
| `releaseLineNotRead` | `42883` or `42P01`, and the read of the stored line on the app's handle failed (`cause`) | `ABORTED` | `WHEN_CAUSE_CLEARS` or `NEVER`, by the cause |
| `statementFailed` | Any other driver error; `driverError` is the driver's error and `sqlState` its SQLSTATE | `ABORTED` | `WHOLE_TRANSACTION` for class `40` and `08`, for the server shutdown states `57P01`, `57P02` and `57P03`, for the answers of a server for its own state (`25006`, a server that takes no writes during a failover; `25P03`; `58030`), and for `connectionLost`; else `DRIVER_RULE`. After `25006`, close that connection before the retry (`pg`: `client.release(true)`): a pool keeps it, and the retry must reach the horsies primary. A transaction that you opened `READ ONLY`, or one on a replica, meets `25006` at every retry |
| `rowRefused` | The adapter returned a row that does not fit the statement | `MAY_HAVE_WRITTEN`: roll back | `NEVER` |

A `pg` client reports a failed transaction only after the server's next ready message: a send in that window gives `statementFailed` with `25P02` instead of `FAILED_TRANSACTION`. A `postgres.js` transaction `sql` proves an open transaction; a transaction that already failed gives `statementFailed` with `25P02`.

Retry means: run your whole transaction again. The send never sends again inside the call.

A throw from `app.sendIn` (a `CoreError` such as `CORE_STOPPED`, or a defect of the package) states no after-state: the statement may have run. Roll your transaction back.

## What the Statement Does

In order, and nothing is written before the first two checks pass:

1. The release-line fence. While the advance migrations away from this build's line run, the send is `releaseLineSuperseded`.
2. The installation id of the database against the id that the app's handle read.
3. The command id is new.
4. The retention class of the send is registered.
5. The send itself, as a plain send does it, with the command id as the task id.

Every answer is a returned row, never an SQL error, so a refusal leaves your transaction usable.

## Semantics

**Isolation.** Under `READ COMMITTED` the claim of a key reads committed state again, up to 3 rounds. Under `REPEATABLE READ` and `SERIALIZABLE`, a key that another transaction commits after your snapshot fails the statement with `40001` (`statementFailed`, retry `WHOLE_TRANSACTION`); the retry answers the key replay or the key conflict. Under `SERIALIZABLE`, `40001` can also come at your `COMMIT`, outside the call.

**Locks.** A keyed send that claims a new key holds that reservation until your transaction ends: another send of the key waits for your commit or rollback. A send that replays a key or is refused by it holds the found reservation `FOR KEY SHARE`: the end of the key's task and other sends of the key do not wait for it. Your own `lock_timeout` and `statement_timeout` bound the wait; horsies sets none in your transaction.

**Release line.** The fence holds `ACCESS SHARE` on `horsies_release_line` until your transaction ends. A release-line transition waits for your transaction, and while it waits, every writer of the fleet queues behind it. Keep transactions that send short.

**Time.** The due time of a delayed send counts from the statement, not from your commit. `goodUntil` is absolute. A worker claims the task only after your commit, so the queue wait of the task includes the rest of your transaction.

**Wake-up.** The insert of the task stores the wake-up of the workers in your transaction (`horsies_notice_outbox`); your transaction runs no `NOTIFY`. After the send, the app's handle reads the status of your transaction: when it reads your commit, it sends the wake-up, a few round trips after the commit. A rollback leaves no wake-up. The handle reads for at most 5 s after the send, and watches at most 1024 transactions at once. A commit that it does not read (for example a prepared transaction that waits for `COMMIT PREPARED`) gets its wake-up from the next drain of any horsies process: at most `notifyPollIntervalMs` later while a worker runs.

**Database role.** The statement runs as the role of your connection. That role needs the same privileges on the horsies functions and tables as the role of the app's own database URL. The insert of the task also needs `SELECT` and `INSERT` on `horsies_notice_outbox` and `horsies_notice_overflow`, and `USAGE` on the sequence `horsies_notice_outbox_id`.

**Installation id.** The app's handle reads the installation id of the horsies database once, and keeps it. After a reset of the installation id (the `installation reset` command of the Python or the Rust client, for a database restored from a dump of another one), the statement of the next send finds the new id and writes nothing. The handle then reads its own id again. When its database stores the id that the statement found, the handle keeps that id, and the send runs its statement once more in your transaction, on the new id. You do not restart the producers. The send ends with `transactionOnOtherDatabase` only when the handle's database stores another id (your transaction is on another database), or when a second reset comes between the two statements. When the second read fails, the send ends with `handleConnectFailed` (nothing written; `retry` tells whether the cause can clear).

**Answer rows.** A key replay and a key conflict each write one row of `horsies_command_answers`; a send that enqueued has the task row as its answer. An answer row expires after the retention period of the send's class, and the reaper deletes it. It never expires for the `forever` class.

**Task bodies.** A worker child builds the app again, so the handle of a task body declares the same app databases, and `app.commandResult` reads through the child's producer handle. In a `SHARED_THREAD` body the statement and its row cross the seat relay to the main thread of the child; your transaction object stays in the seat. Send a follow-up with an idempotency key made from the task's own id: after a crash between your commit and the end of the task, the retried body gets `taskKeyReplayed`, not a second follow-up.

**Retention classes.** The schema install of the app's handle registers the class of each period in `retention.retentionPeriods`. The statement reads the classes in its snapshot: under `REPEATABLE READ` and `SERIALIZABLE` that is your transaction's snapshot, so a class that the handle's first install registers after your snapshot is not seen, and the send is `refused` with `taskRetentionClassNotRegistered`. Install the schema on the app's handle at startup, before the first transaction that sends: `await app.installSchema()` (see [Install at Startup](/horsies/typescript/configuration/app-config/#install-at-startup)).

**The first send of a process.** Without the startup call, it installs the schema on the handle's own connections while your transaction stays open. If your transaction already holds locks on horsies tables, the install waits for them up to its own lock wait, then the send is `handleConnectFailed`. The startup call `await app.installSchema()` avoids it.

**Trace carrier.** The task stores the carrier of your active trace context, as a rerun does. The send opens no span.

## Things to Avoid

**Do not commit after an error whose `transactionAfter` is `ABORTED` or `MAY_HAVE_WRITTEN`.** Roll back, then run the transaction again by the retry rule.

**Do not run `sendIn` on a `pg.Pool`.** Each query of a pool can run on another connection, outside your transaction; the adapter's type refuses it.
