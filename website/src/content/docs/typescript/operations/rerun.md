---
title: Rerun
summary: Run a terminal task again as a new task with app.rerunTask in a transaction of the app, or with app.rerunTaskIn as a command in a transaction that the caller owns, through the pg or postgres.js adapter.
related: [../tasks/sending-tasks, ../monitoring/monitoring-queries, ../../monitoring/action-semantics, ../../configuration/retention-config]
tags: [typescript, rerun, rerunTaskIn, RerunCommand, RerunEnqueuePolicy, RerunOutcome, RerunApplied, RerunRefused, RerunInError, RerunCommandId, pg, postgres]
---

# Rerun

A rerun reads a terminal source task and, for an eligible source with a retained input, writes one new task with a new id and the lineage `RERUN`. Every outcome but `enqueued` writes nothing. Which tasks can be rerun, and what each outcome means, is on [Task rerun](/horsies/monitoring/action-semantics/#task-rerun).

| Call | Transaction | Returns |
|------|-------------|---------|
| `app.rerunTask(command, policy)` | A transaction of the app's handle, which the call commits | `Promise<Result<RerunOutcome, RerunError>>` |
| `app.rerunTaskIn({ transaction, database }, command, policy)` | A transaction that the caller owns. The rerun commits or rolls back with the caller's own writes; `app.commandResult` reads its answer after the commit | `Promise<Result<Queued<RerunApplied, RerunRefused>, RerunInError>>` |

Both calls check the command and the policy before any call to the database. A refusal is `INVALID_COMMAND` or `INVALID_POLICY`.

## Rerun in a Transaction of the App

```ts
import type { Horsies, RerunCommand, RerunEnqueuePolicy, TaskId } from "horsies";

function assertNever(value: never): never {
  throw new TypeError(`no case for ${String(value)}`);
}

const policy: RerunEnqueuePolicy = {
  retention: { kind: "period", days: 30 },
  retainRerunInput: "keep",
  reservationWindow: Temporal.Duration.from({ hours: 24 }),
};

export async function rerunFailed(app: Horsies, sourceTaskId: TaskId): Promise<TaskId | undefined> {
  const command: RerunCommand = { sourceTaskId, goodUntil: { kind: "none" }, idempotencyKey: `rerun-${sourceTaskId}` };
  const rerun = await app.rerunTask(command, policy);

  if (!rerun.ok) {
    console.error(rerun.error.code, rerun.error.message);
    return undefined;
  }

  const outcome = rerun.value;

  switch (outcome.kind) {
    case "enqueued":
      return outcome.newTaskId;
    case "keyReplay":
      return outcome.existingTaskId;
    case "sourceLive":
    case "sourceAbsent":
    case "sourceCorrupt":
    case "notEligible":
    case "inputUnavailable":
    case "inputCorrupt":
    case "keyConflict":
      console.warn(`no rerun of ${outcome.sourceTaskId}: ${outcome.kind}`);
      return undefined;
    default:
      return assertNever(outcome);
  }
}
```

The app's handle connects, checks the client family of the database and installs the schema once, as a send does. In a worker child the call goes through the child's own core handle.

`RerunError` is told apart by `kind` and `code`:

| `kind` | `code` | Members | When |
|--------|--------|---------|------|
| `connectFailed` | `CONNECT_FAILED` | `retryable`, `message`, `cause` | The handle could not connect, install the schema, or open its closed pools again. Nothing ran |
| `statementFailed` | `STATEMENT_FAILED` | `retryable`, `message`, `stateAfter`, `cause` | A statement failed. `stateAfter` is `"notCommitted"`, or `"unknown"` when the reply to `COMMIT` was lost: then the same keyed rerun sent again answers `keyReplay` if the first one committed |
| `familyCheckFailed` | `FAMILY_CHECK_FAILED` | `retryable`, `message`, `cause` | The check of the client family could not read the family row. Nothing was read or written |
| `invalidCommand`, `invalidPolicy` | `INVALID_COMMAND`, `INVALID_POLICY` | `retryable: false`, `message` | A field of the command or the policy breaks its rule. Nothing ran |
| `classNotRegistered` | `CLASS_NOT_REGISTERED` | `retryable: false`, `message`, `classKey` | The retention class of the new task has no class row. Nothing is written |
| `idempotencyKeyRefused` | `IDEMPOTENCY_KEY_REFUSED` | `retryable: false`, `message` | The idempotency key is empty or holds more than 255 UTF-8 bytes. Nothing is written |
| `validationFailed` | `VALIDATION_FAILED` | `retryable: false`, `message` | The id of the new task could not be minted. Nothing is written |
| `clientFamilyMismatch` | `CLIENT_FAMILY_MISMATCH` | `retryable: false`, `message`, `stored` | Another client installed the database, or it records none. Nothing is written |
| `unknownStoredFamily` | `UNKNOWN_STORED_FAMILY` | `retryable: false`, `message`, `stored` | The family row holds a value that is not a client family: corrupt stored data. Nothing is written |
| `retryCodeNotDeclared` | `RETRY_CODE_NOT_DECLARED` | `retryable: false`, `message`, `taskName`, `retryCode` | The stored retry list of the source names a custom code that the contract of `taskName` does not declare in `errorCodes`. Nothing is written. The same call meets it again until the contract declares the code |
| `taskNotRegistered` | `TASK_NOT_REGISTERED` | `retryable: false`, `message`, `taskName` | The stored retry list names a custom code, and the app does not list the contract of `taskName`. Nothing is written |
| `contractViolation` | `CONTRACT_VIOLATION` | `retryable: false`, `message` | A row or stored data broke the rerun's contract. Nothing committed; the same call meets it again |
| `seatRelayFull` | `SEAT_RELAY_FULL` | `retryable: true`, `message`, `cause` | A `SHARED_THREAD` body only: the seat relay holds its bound of waiting calls. Nothing ran |

## Rerun in the Caller's Transaction

`app.rerunTaskIn` is a command of the family of [Send in Your Transaction](/horsies/typescript/operations/send-in-your-transaction/): it takes an `AppTransaction` (`{ transaction, database }`, `database` the name of an `appDatabases` entry), runs two statements in your transaction, and answers `Queued`. Its command id is the id of the new task. `app.commandResult` reads the answer of the command after your commit.

Declare the app database first, as for `app.sendIn`:

<!-- ts-check: skip elided -- the app config entry, shown for reference -->
```ts
appDatabases: { core: AppDatabase.sameAsHorsiesDatabase() },
```

The adapters are the ones of `app.sendIn`:

| Entry | Adapter | Takes | Driver range |
|-------|---------|-------|--------------|
| `horsies/caller/pg` | `pgTransaction(client)` | A `pg.Client` or a `pg.PoolClient` on which the caller ran `BEGIN` | `pg` `>=8.23.1 <8.24.0` |
| `horsies/caller/postgres` | `postgresTransaction(sql)` | The transaction `sql` that `sql.begin` of `postgres.js` gives its callback | `postgres` `>=3.4.9 <3.5.0` |

### With pg

<!-- ts-check: alone -->
```ts
import type { PoolClient } from "pg";
import type {
  CommandReadError,
  CommandResult,
  Horsies,
  Queued,
  RerunApplied,
  RerunCommand,
  RerunEnqueuePolicy,
  RerunInError,
  RerunRefused,
  Result,
  TaskId,
} from "horsies";
import { pgTransaction } from "horsies/caller/pg";

const policy: RerunEnqueuePolicy = {
  retention: { kind: "period", days: 30 },
  retainRerunInput: "keep",
  reservationWindow: Temporal.Duration.from({ hours: 24 }),
};

type RerunFailure = { readonly kind: "rerun"; readonly error: RerunInError } | { readonly kind: "read"; readonly error: CommandReadError };

export async function rerunWithAudit(
  app: Horsies,
  client: PoolClient,
  sourceTaskId: TaskId,
): Promise<Result<CommandResult<RerunApplied, RerunRefused>, RerunFailure>> {
  const command: RerunCommand = { sourceTaskId, goodUntil: { kind: "none" } };

  let rerun: Result<Queued<RerunApplied, RerunRefused>, RerunInError>;

  await client.query("BEGIN");

  try {
    await client.query("INSERT INTO audit_log (action, task_id) VALUES ('rerun', $1)", [sourceTaskId]);
    rerun = await app.rerunTaskIn({ transaction: pgTransaction(client), database: "core" }, command, policy);
    await client.query(rerun.ok ? "COMMIT" : "ROLLBACK");
  } catch (cause) {
    await client.query("ROLLBACK");
    throw cause;
  }

  if (!rerun.ok) {
    return { ok: false, error: { kind: "rerun", error: rerun.error } };
  }

  const answer = await app.commandResult(rerun.value.commandId);

  return answer.ok ? answer : { ok: false, error: { kind: "read", error: answer.error } };
}
```

This example rolls back after a refusal. A refusal (`refused`) leaves your transaction usable: commit it to keep your own writes, and the commit records the refusal as the answer of the command.

### With postgres.js

<!-- ts-check: alone -->
```ts
import type { Sql } from "postgres";
import type { Horsies, RerunApplied, RerunCommand, RerunEnqueuePolicy, RerunInError, RerunRefused, Queued, Result, TaskId } from "horsies";
import { postgresTransaction } from "horsies/caller/postgres";

/** A rerun error, thrown inside `sql.begin` so that postgres.js rolls the transaction back. */
class RerunRolledBack extends Error {
  readonly failure: RerunInError;

  constructor(failure: RerunInError) {
    super(failure.message);
    this.failure = failure;
  }
}

const policy: RerunEnqueuePolicy = {
  retention: { kind: "period", days: 30 },
  retainRerunInput: "keep",
  reservationWindow: Temporal.Duration.from({ hours: 24 }),
};

export async function rerunWithAudit(
  app: Horsies,
  sql: Sql,
  sourceTaskId: TaskId,
): Promise<Result<Queued<RerunApplied, RerunRefused>, RerunInError>> {
  const command: RerunCommand = { sourceTaskId, goodUntil: { kind: "none" } };

  try {
    const queued = await sql.begin(async (transaction) => {
      await transaction`INSERT INTO audit_log (action, task_id) VALUES ('rerun', ${sourceTaskId})`;

      const rerun = await app.rerunTaskIn({ transaction: postgresTransaction(transaction), database: "core" }, command, policy);

      if (!rerun.ok) {
        throw new RerunRolledBack(rerun.error);
      }

      return rerun.value;
    });

    return { ok: true, value: queued };
  } catch (cause) {
    if (cause instanceof RerunRolledBack) {
      return { ok: false, error: cause.failure };
    }

    throw cause;
  }
}
```

- `sql.begin` commits when its callback returns. After an error, throw from the callback so that `sql.begin` rolls back.
- The root `sql` and a reserved `sql` fail the typecheck: each of their queries can run outside the caller's transaction.

### What the Statements Do

1. `horsies_rerun_in_read`: the write fence of the release line, the check that your transaction runs on the installation of the app's handle, then the read of the source. It writes nothing.
2. The core decides from its row: the new task of an eligible source (`horsies_rerun_in`), or the recorded refusal of the source (`horsies_rerun_in_refusal`). Each repeats the fence and the installation check.

Every answer of a statement is a row, so a refusal leaves your transaction usable. `app.rerunTaskIn` commits nothing, rolls back nothing and changes no setting. Your commit keeps the new task, or the recorded refusal; your rollback drops them. The new task stores the carrier of your active trace context; the call opens no span and never runs again inside the call.

In a `SHARED_THREAD` body the statements are built and their rows decided on the main thread of the child, through the seat relay; your transaction object stays in the body's isolate.

### Answers

`Queued<RerunApplied, RerunRefused>` holds `commandId`, a `RerunCommandId`. `app.commandResult(commandId)` reads, after your commit:

| Answer | Meaning |
|--------|---------|
| `commandApplied` with `answer.kind: "enqueued"` | The new task (`newTaskId`, the command id) is written, a rerun of `sourceTaskId` in the chain rooted at `rerunRootTaskId` |
| `commandApplied` with `answer.kind: "keyReplay"` | The idempotency key holds the first new task of the same rerun command, `existingTaskId`; this command created no task |
| `commandRefused` with `refusal` | The recorded refusal (below) |
| `commandNotRecorded` | Your transaction has not committed, it rolled back, the rerun wrote nothing (`retentionClassNotRegistered`), or the answer is past its retention |

A rerun whose statements ran in the horsies database is never `commandPending`. `app.parseRerunCommandId(text)` gives the `RerunCommandId` of a stored text. The command id of a rerun and the command id of a task send are distinct types; a value that no call and no parse of the package made is a `TypeError` at `app.commandResult`.

`RerunRefused`, told apart by `kind`. Every refusal names its source task (`sourceTaskId`), at the call and in the recorded answer. A `detail` is the core's text, at most 1,024 bytes.

| `kind` | Members | Meaning |
|--------|---------|---------|
| `"sourceLive"` | `sourceTaskId` | The source has not ended: its own lifecycle owns its retry |
| `"sourceAbsent"` | `sourceTaskId`, `reason` | No record has the id. `reason` is a `TaskAbsenceReason` |
| `"sourceCorrupt"` | `sourceTaskId`, `detail` | The source history row does not decode |
| `"notEligible"` | `sourceTaskId`, `reason` | `reason` is `"COMPLETED_SOURCE"` or `"NOT_A_PLAIN_TASK"` |
| `"inputUnavailable"` | `sourceTaskId`, `disposition` | The source stores no input; `disposition` is an `InputDisposition`: `OVER_BOUND`, `DECLINED_BY_POLICY` or `NEVER_ELIGIBLE` |
| `"inputCorrupt"` | `sourceTaskId`, `detail` | The stored input or its options fail their checks |
| `"keyConflict"` | `sourceTaskId`, `ownerTaskId` | The idempotency key holds another command, the source's own included |
| `"retentionClassNotRegistered"` | `sourceTaskId`, `classKey` | The database has no class row for the retention of the new task. Nothing is recorded |

### Errors

`RerunInError` is told apart by `kind`. Each error of the rerun-in catalog has the code of its class (a `RerunInErrorCode`, the `kind` in upper snake case), the core's text, your transaction after it (`transactionAfter`) and its retry rule (`retry`), as on [Send in Your Transaction](/horsies/typescript/operations/send-in-your-transaction/#errors).

| `kind` | Cause | `transactionAfter` | `retry` |
|--------|-------|--------------------|---------|
| `invalidCommand`, `invalidPolicy` | The command or the policy breaks a rule (`INVALID_COMMAND`, `INVALID_POLICY`, `retryable: false`) | No statement ran: your transaction is as it was | |
| `seatRelayFull` | In a `SHARED_THREAD` body: the seat relay held its bound and sent nothing. It comes only before the first statement | No statement ran | `retryable: true` |
| `appDatabaseNotDeclared` | The app, or the handle that reruns, does not declare `database` | `UNCHANGED` | `NEVER` |
| `transactionNotUsable` | `reason`: `NO_OPEN_TRANSACTION`, `FAILED_TRANSACTION`, `NOT_CONNECTED`, `RESULT_NOT_TEXT` | `UNCHANGED`; `MAY_HAVE_WRITTEN` for `RESULT_NOT_TEXT` | `NEVER` |
| `handleConnectFailed` | The app's handle could not be opened, install the schema, check the client family or read the installation id | `UNCHANGED` | `WHEN_CAUSE_CLEARS` or `NEVER`, by the cause |
| `validationFailed` | The command id could not be minted (`VALIDATION_FAILED` of the task send catalog, as for `app.sendIn`) | No statement ran | `retryable: false` |
| `releaseLineNewer`, `releaseLineSuperseded`, `releaseLineNotYetAdvanced`, `releaseLineMigrationFailed`, `transactionOnOtherDatabase` | As for `app.sendIn` | `USABLE_NOTHING_WRITTEN` (`ABORTED` for a missing function) | As for `app.sendIn` |
| `refused` | A refusal that the statements know; `commandId` names the command and `refusal` is a `RerunRefused` | `USABLE_ANSWER_WRITTEN`; `USABLE_NOTHING_WRITTEN` for `retentionClassNotRegistered` | `NEVER`; `WHEN_CAUSE_CLEARS` for `sourceLive`; `IN_NEW_TRANSACTION` for `retentionClassNotRegistered` |
| `clientFamilyMismatch`, `unknownStoredFamily` | Another client family installed the database, or the family row is corrupt | `USABLE_NOTHING_WRITTEN` | `NEVER` |
| `idempotencyKeyRefused` | The key is empty or longer than 255 UTF-8 bytes | `USABLE_NOTHING_WRITTEN` | `NEVER` |
| `retryCodeNotDeclared`, `taskNotRegistered` | The stored retry list of the source names a custom code that the app's contract does not declare, or a task that the app does not list | `USABLE_NOTHING_WRITTEN` | `NEVER` |
| `horsiesSchemaMissing`, `releaseLineNotRead`, `statementFailed` | As for `app.sendIn` | `ABORTED` | As for `app.sendIn` |
| `rowRefused` | A row does not fit its statement | `MAY_HAVE_WRITTEN`: roll back | `NEVER` |

A throw from `app.rerunTaskIn` (a `CoreError`, or a defect of the package) states no after-state: roll your transaction back.

### Another Driver

Give `app.rerunTaskIn` an object that implements `CallerTransaction`, as for `app.sendIn`:

<!-- ts-check: skip elided -- the library's interface, shown for reference -->
```ts
interface CallerTransaction {
  queryOne(statement: CallerStatement): Promise<Result<CallerRow, CallerQueryFailure>>;
}
```

- `queryOne` runs `statement.sql` with `statement.parameters` in the transaction and gives its one row. It never commits and never rolls back.
- `statement.sql` is positional (`$1`, `$2`, ...) with a cast on each parameter. Each parameter is PostgreSQL text input, or `null` for SQL `NULL`: send each one as text.
- `statement.columns` names each result column and its built-in type (`bool`, `int2`, `int4`, `int8`, `text`, `bytea`, `uuid`, `timestamptz`).
- The row is `{ cells }`: one cell per column, in column order, each the text that the server sends in text format, or `null`.
- `CallerQueryFailure` is `driverFailed` (with `driverError` and `sqlState`), `noOpenTransaction` (with `state`), `resultNotText` (with `column` and `format`), or `rowRefused` (with `detail`). A throw of `queryOne` counts as `driverFailed`.

**Install at startup.** The statement reads the retention classes in its snapshot. Install the schema on the app's handle at startup, before the first transaction that reruns: `await app.installSchema()` (see [Install at Startup](/horsies/typescript/configuration/app-config/#install-at-startup)). Under `REPEATABLE READ` and `SERIALIZABLE`, a class that the first install registers after your snapshot is not seen, and the rerun is `refused` with `retentionClassNotRegistered`.

## RerunCommand

| Member | Type | Meaning |
|--------|------|---------|
| `sourceTaskId` | `TaskId` | The terminal task to run again |
| `goodUntil` | `RerunDeadline` | `{ kind: "until", at }`: the `goodUntil` of the new task, an instant from 0001-01-01T00:00:00Z to 9999-12-31T23:59:59.999999Z, cut toward the past to the microsecond. `{ kind: "none" }`: no deadline |
| `idempotencyKey` | `string`, optional | The idempotency key of the rerun: a second rerun with the same key and the same command answers `keyReplay`. Left out: an unkeyed rerun. A text with a lone surrogate is `INVALID_COMMAND`. The key rules are on [Atomic Enqueue and Topology](/horsies/operations/atomic-enqueue-and-topology/#make-the-send-repeatable-with-an-idempotency-key) |

## RerunEnqueuePolicy

The new task does not take the policy of its source.

| Member | Type | Meaning |
|--------|------|---------|
| `retention` | `RerunRetention` | `{ kind: "period", days }` with whole days from 1 to 1,825, or `{ kind: "forever" }`. A period whose class has no class row gives `CLASS_NOT_REGISTERED` when the rerun runs. See [Retention Config](/horsies/configuration/retention-config/) |
| `retainRerunInput` | `"keep" \| "drop"` | `"keep"` keeps the input of the new task, so that it can be rerun in turn |
| `reservationWindow` | `Temporal.Duration` | How long the idempotency key holds the rerun: more than 0, at most 30 days, whole microseconds. Days and smaller units only: a year, a month or a week has no fixed length |

## RerunOutcome

`RerunOutcome` is a closed union, told apart by `kind`.

| `kind` | Members | Meaning |
|--------|---------|---------|
| `"enqueued"` | `newTaskId`, `sourceTaskId`, `rerunRootTaskId` | The new task is written. `rerunRootTaskId` is the first task of the rerun chain |
| `"keyReplay"` | `existingTaskId` | The idempotency key holds this rerun command already; the existing task answers |
| `"keyConflict"` | `sourceTaskId`, `ownerTaskId` | The idempotency key holds another command, the source's own included; `ownerTaskId` holds it |
| `"sourceLive"` | `sourceTaskId` | The source has not ended: its own lifecycle owns its retry |
| `"sourceAbsent"` | `sourceTaskId`, `reason` | No record has the id. `reason` is a `TaskAbsenceReason`: `PREDATES_RETAINED_HISTORY`, `WITHIN_RETAINED_HISTORY` or `NOT_CLASSIFIED` |
| `"sourceCorrupt"` | `sourceTaskId`, `detail` | The source history row does not decode; a repeat gives the same answer |
| `"notEligible"` | `sourceTaskId`, `reason` | `reason` is `"COMPLETED_SOURCE"` or `"NOT_A_PLAIN_TASK"` |
| `"inputUnavailable"` | `sourceTaskId`, `disposition` | The source stores no input; `disposition` is the stored reason, for example `DECLINED_BY_POLICY` |
| `"inputCorrupt"` | `sourceTaskId`, `detail` | The stored input or its options fail their checks |

## Things to Avoid

**Do not commit after an error whose `transactionAfter` is `MAY_HAVE_WRITTEN` or `ABORTED`.** Commit after `refused` only to keep your own writes and record the refusal.

**Do not run `app.rerunTaskIn` on a transaction of another database.** The statements check the installation and answer `transactionOnOtherDatabase`; a database with no horsies schema aborts your transaction.

**Do not pass a `pg.Pool`, the root `sql` or a reserved `sql`.** Their queries can run outside the caller's transaction; the typecheck refuses them.
