// The errors of a send in the caller's transaction (`TaskSendInError`) and of the read of a command's answer
// (`CommandReadError`), each told apart by `kind`, the core's variant name in camelCase, and by `code`, the core's code
// of its class (the generated catalogs `TaskSendInErrorCode` and `CommandReadErrorCode`). The core defines each
// variant, its code, its caller's transaction after it (`transactionAfter`) and its retry rule (`retry`) once
// (`core/src/core/task/send_in.rs`); the bridge gives them, and the package names the variants that it decides before
// any statement with the same rules.
//
// The types are written here by hand: the codegen writes no error types of a core enum that is generic over the
// caller's driver error (`TaskSendInError<E, I>`), issue #2777.

import type { CoreFailure } from "../_catalog/error_detail.ts";
import type {
  TaskSendPayloadTooLarge,
  TaskSendSuppressed,
  TaskSendValidationFailed,
} from "../_catalog/task_send_errors.ts";
import type { SqlStateOf } from "../caller/caller.ts";
import { taskIdFromCore } from "../contract/ids.ts";
import type {
  CommandRead,
  FoundInstallationRecord,
  LineAdvanceSeenRecord,
  ReleaseLineStageRecord,
  SendInErrorDetail,
  SendInErrorRecord,
  TaskSendRefusedRecord,
} from "../native/sends/send-in.ts";
import type { RerunCommandRead } from "../native/sends/rerun-in.ts";
import type { ReadForm } from "../read/handle.ts";
import { coreFailureOf } from "../send/catalog-value.ts";
import type { SeatRelayFull } from "../seats/relay-full.ts";
import { unreachable } from "../wire/unreachable.ts";
import { refusedCommandId } from "./command-id.ts";
import type { CommandId, TaskSendRefused } from "./types.ts";
import type { CallerTransactionAfter, SendInRetry, TransactionNotUsableReason } from "../_catalog/send_in.ts";
import { CommandReadErrorCode, TaskSendInErrorCode } from "../_catalog/send_in.ts";

export type {
  CallerTransactionAfter,
  CommandReadErrorCode,
  SendInRetry,
  TaskSendInErrorCode,
  TransactionNotUsableReason,
} from "../_catalog/send_in.ts";

/** A stored release line stage. */
export type LineStage =
  | { readonly kind: "notSettled" }
  | { readonly kind: "settled"; readonly line: number }
  | { readonly kind: "advanceRequested"; readonly from: number; readonly to: number }
  | { readonly kind: "migrating"; readonly from: number; readonly to: number };

/** How the send learned that the database moved past this build's line. */
export type LineAdvanceSeen =
  /** The write fence of the statement answered; the statement wrote nothing. */
  | { readonly kind: "fenceAnswered" }
  /** The statement met a missing function or table, and the stored line shows the advance. */
  | { readonly kind: "missingFunction"; readonly sqlState: string };

/** The installation that the statement found in the database of the caller's transaction. */
export type FoundInstallation =
  | { readonly kind: "recorded"; readonly installationId: string }
  | { readonly kind: "notRecorded" };

/**
 * The fields of every error of the send-in catalog (every `TaskSendInError` but the errors of a plain send and
 * `seatRelayFull`): the kind (the core's variant), the code of its class (`TaskSendInErrorCode`), the core's text, the
 * caller's transaction after it, and its retry rule (the generated catalogs `CallerTransactionAfter` and `SendInRetry`).
 */
export interface SendInErrorFields<K extends string, C extends TaskSendInErrorCode> {
  readonly kind: K;
  readonly code: C;
  readonly message: string;
  readonly transactionAfter: CallerTransactionAfter;
  readonly retry: SendInRetry;
}

/**
 * The app declares no app database `database`. No statement ran. The call checks the name against the app's config,
 * and the handle that sends (in a task child, the child's producer handle) checks it a second time.
 */
export interface TaskSendInAppDatabaseNotDeclared extends SendInErrorFields<"appDatabaseNotDeclared", typeof TaskSendInErrorCode.APP_DATABASE_NOT_DECLARED> {
  readonly database: string;
  /** The names that the app declares, in name order. */
  readonly declared: readonly string[];
}

/**
 * The caller's connection cannot hold the statement. The TypeScript adapters give `NO_OPEN_TRANSACTION`,
 * `FAILED_TRANSACTION`, `NOT_CONNECTED` and `RESULT_NOT_TEXT`. For `RESULT_NOT_TEXT` the statement ran
 * (`MAY_HAVE_WRITTEN`); for every other reason no statement ran.
 */
export interface TaskSendInTransactionNotUsable extends SendInErrorFields<"transactionNotUsable", typeof TaskSendInErrorCode.TRANSACTION_NOT_USABLE> {
  readonly database: string;
  readonly reason: TransactionNotUsableReason;
}

/** The app's own handle could not connect, install the schema, or read the installation id. No statement ran. */
export interface TaskSendInHandleConnectFailed extends SendInErrorFields<"handleConnectFailed", typeof TaskSendInErrorCode.HANDLE_CONNECT_FAILED> {
  readonly cause: CoreFailure;
}

/** The database admits a newer release line than this build's (`ownLine`). */
export interface TaskSendInReleaseLineNewer extends SendInErrorFields<"releaseLineNewer", typeof TaskSendInErrorCode.RELEASE_LINE_NEWER> {
  readonly stored: LineStage;
  readonly ownLine: number;
  readonly seen: LineAdvanceSeen;
}

/** An advance away from this build's line (`ownLine`) to `toLine` is migrating. The statement wrote nothing. */
export interface TaskSendInReleaseLineSuperseded extends SendInErrorFields<"releaseLineSuperseded", typeof TaskSendInErrorCode.RELEASE_LINE_SUPERSEDED> {
  readonly ownLine: number;
  readonly toLine: number;
  readonly seen: LineAdvanceSeen;
}

/** The database does not admit this build's line (`ownLine`) yet. The statement wrote nothing. */
export interface TaskSendInReleaseLineNotYetAdvanced extends SendInErrorFields<"releaseLineNotYetAdvanced", typeof TaskSendInErrorCode.RELEASE_LINE_NOT_YET_ADVANCED> {
  readonly stored: LineStage;
  readonly ownLine: number;
}

/**
 * An advance (`fromLine` to `toLine`) from a line below this build's line (`ownLine`) stopped: the stored line records a
 * migration of the advance (`version`) that failed for good, with the SQLSTATE `sqlstate`, the text `failure` and the
 * instant `failedAt`. No worker tries the advance again. The statement wrote nothing.
 */
export interface TaskSendInReleaseLineMigrationFailed extends SendInErrorFields<"releaseLineMigrationFailed", typeof TaskSendInErrorCode.RELEASE_LINE_MIGRATION_FAILED> {
  readonly fromLine: number;
  readonly toLine: number;
  readonly ownLine: number;
  readonly version: bigint;
  readonly sqlstate: string;
  readonly failure: string;
  readonly failedAt: string;
}

/** The statement ran on a horsies database of another installation than the app's handle. It wrote nothing. */
export interface TaskSendInTransactionOnOtherDatabase extends SendInErrorFields<"transactionOnOtherDatabase", typeof TaskSendInErrorCode.TRANSACTION_ON_OTHER_DATABASE> {
  readonly database: string;
  readonly expectedInstallationId: string;
  readonly found: FoundInstallation;
}

/**
 * The statement refused the send. A key conflict wrote only its answer (a commit records it); a retention class that is
 * not registered wrote nothing. The caller's transaction is usable.
 */
export interface TaskSendInRefused extends SendInErrorFields<"refused", typeof TaskSendInErrorCode.REFUSED> {
  /**
   * The id of the refused command, as the core's refusal names it: the id of the sent task. After a commit,
   * `app.commandResult(commandId)` reads a key conflict under it; a retention class that is not registered wrote
   * nothing, so the same command can be sent in a new transaction. `app.parseCommandId(contract, commandId.text)` gives
   * the id with the output type of the task.
   */
  readonly commandId: RefusedCommandId;
  readonly refusal: TaskSendRefused;
}

/**
 * The command id of a refused send. A recorded answer never changes, so the command is never applied: its applied
 * answer type is `never`.
 */
export type RefusedCommandId = CommandId<never, TaskSendRefused>;

/**
 * The database of the caller's transaction has no horsies schema, its schema is older than this build, or
 * `search_path` does not reach it (`sqlState` `42883` or `42P01`). The server aborted the caller's transaction.
 */
export interface TaskSendInHorsiesSchemaMissing extends SendInErrorFields<"horsiesSchemaMissing", typeof TaskSendInErrorCode.HORSIES_SCHEMA_MISSING> {
  readonly database: string;
  readonly sqlState: string;
}

/**
 * The statement met a missing function or table, and the read of the stored release line on the app's handle failed:
 * whether the database has no horsies schema or moved past this build's line is not known. The server aborted the
 * caller's transaction.
 */
export interface TaskSendInReleaseLineNotRead extends SendInErrorFields<"releaseLineNotRead", typeof TaskSendInErrorCode.RELEASE_LINE_NOT_READ> {
  readonly database: string;
  readonly sqlState: string;
  readonly cause: CoreFailure;
}

/** The caller's driver failed the statement. The caller's transaction is aborted, or its connection is gone. */
export interface TaskSendInStatementFailed extends SendInErrorFields<"statementFailed", typeof TaskSendInErrorCode.STATEMENT_FAILED> {
  readonly database: string;
  readonly sqlState: SqlStateOf;
  readonly driverError: Error;
}

/** The row does not fit the statement: a defect of the adapter that read it. The statement may have written. */
export interface TaskSendInRowRefused extends SendInErrorFields<"rowRefused", typeof TaskSendInErrorCode.ROW_REFUSED> {
  readonly database: string;
  readonly detail: string;
}

/**
 * Why a send in the caller's transaction did not give `Queued`. `SEND_SUPPRESSED`, `VALIDATION_FAILED` and
 * `PAYLOAD_TOO_LARGE` are the task send catalog's own errors: no statement ran, so the caller's transaction is as it
 * was. `SEAT_RELAY_FULL` comes in a `SHARED_THREAD` body only: the seat relay held its bound and sent nothing, before
 * the statement, so the caller's transaction is as it was. A throw of the call (a `CoreError`, a defect) states no
 * after-state: roll the caller's transaction back.
 */
export type TaskSendInError =
  | TaskSendSuppressed
  | TaskSendValidationFailed
  | TaskSendPayloadTooLarge
  | SeatRelayFull
  | TaskSendInAppDatabaseNotDeclared
  | TaskSendInTransactionNotUsable
  | TaskSendInHandleConnectFailed
  | TaskSendInReleaseLineNewer
  | TaskSendInReleaseLineSuperseded
  | TaskSendInReleaseLineNotYetAdvanced
  | TaskSendInReleaseLineMigrationFailed
  | TaskSendInTransactionOnOtherDatabase
  | TaskSendInRefused
  | TaskSendInHorsiesSchemaMissing
  | TaskSendInReleaseLineNotRead
  | TaskSendInStatementFailed
  | TaskSendInRowRefused;

/**
 * The fields of every error of the read catalog (every `CommandReadError` but `seatRelayFull`): the kind (the core's
 * variant), the code of its class (`CommandReadErrorCode`), the core's text, and its retry rule
 * (`CommandReadError::retry` of the core: `WHEN_CAUSE_CLEARS` when the cause may clear, else `NEVER`). A read writes
 * nothing, so a retry reads again.
 */
export interface CommandReadErrorFields<K extends string, C extends CommandReadErrorCode> {
  readonly kind: K;
  readonly code: C;
  readonly message: string;
  readonly retry: SendInRetry;
}

/** The app's handle could not connect. Nothing was read. */
export interface CommandReadHandleConnectFailed
  extends CommandReadErrorFields<"handleConnectFailed", typeof CommandReadErrorCode.HANDLE_CONNECT_FAILED> {
  readonly cause: CoreFailure;
}

/** The read failed. */
export interface CommandReadFailed extends CommandReadErrorFields<"readFailed", typeof CommandReadErrorCode.READ_FAILED> {
  readonly cause: CoreFailure;
}

/** The stored answer does not decode: a defect of the stored row or of the reader. */
export interface CommandAnswerUnreadable
  extends CommandReadErrorFields<"answerUnreadable", typeof CommandReadErrorCode.ANSWER_UNREADABLE> {
  readonly commandId: string;
  readonly detail: string;
}

/** Why the answer of a command could not be read, told apart by `kind`. `seatRelayFull` comes in a `SHARED_THREAD` body only. */
export type CommandReadError = CommandReadHandleConnectFailed | CommandReadFailed | CommandAnswerUnreadable | SeatRelayFull;

/** The app declares no app database `database`. Pure. */
export function appDatabaseNotDeclared(database: string, declared: readonly string[]): TaskSendInAppDatabaseNotDeclared {
  return Object.freeze({
    kind: "appDatabaseNotDeclared",
    code: TaskSendInErrorCode.APP_DATABASE_NOT_DECLARED,
    message: `the app declares no app database ${JSON.stringify(database)}; it declares ${JSON.stringify(declared)}`,
    transactionAfter: "UNCHANGED",
    retry: "NEVER",
    database,
    declared: Object.freeze([...declared]),
  });
}

/** The caller's connection cannot hold the statement, for `reason`, with the cause `detail`. Pure. */
export function transactionNotUsable(
  database: string,
  reason: TransactionNotUsableReason,
  detail: string,
): TaskSendInTransactionNotUsable {
  return Object.freeze({
    kind: "transactionNotUsable",
    code: TaskSendInErrorCode.TRANSACTION_NOT_USABLE,
    message: `the transaction of app database ${database} cannot hold the send: ${reason}: ${detail}`,
    transactionAfter: notUsableAfter(reason),
    retry: "NEVER",
    database,
    reason,
  });
}

/**
 * The caller's transaction after a connection that cannot hold the statement for `reason`: the core's `UNCHANGED`, but
 * after `RESULT_NOT_TEXT`, which the adapter sees after the statement ran: `MAY_HAVE_WRITTEN`. Pure.
 */
export function notUsableAfter(reason: TransactionNotUsableReason): CallerTransactionAfter {
  switch (reason) {
    case "RESULT_NOT_TEXT":
      return "MAY_HAVE_WRITTEN";
    case "NO_OPEN_TRANSACTION":
    case "FAILED_TRANSACTION":
    case "AUTOCOMMIT":
    case "AUTOCOMMIT_NOT_READABLE":
    case "NOT_CONNECTED":
    case "NOT_POSTGRESQL":
      return "UNCHANGED";
    default:
      return unreachable(reason, "transaction not usable reason");
  }
}

/**
 * The public error of a record of the bridge, for a send of a task of `readForm`. `driverError` is the error of the
 * caller's driver, if any. Pure.
 */
export function sendInErrorOf(
  record: SendInErrorRecord,
  driverError: Error | undefined,
  readForm: ReadForm,
): TaskSendInError {
  const fields = { message: record.message, transactionAfter: record.transactionAfter, retry: record.retry };

  return Object.freeze(detailError(record.error, { ...fields, code: record.code }, driverError, readForm));
}

/** The fields that each error of a record carries, with the core's code of its class. */
type RecordFields = {
  readonly code: TaskSendInErrorCode;
  readonly message: string;
  readonly transactionAfter: CallerTransactionAfter;
  readonly retry: SendInRetry;
};

/**
 * The fields of a record whose core code is `code`, the code of the class of its facts. The core gives one code per
 * class (`TaskSendInError::code`), so another code is a defect: `TypeError`. Pure.
 */
function coded<C extends TaskSendInErrorCode>(
  fields: RecordFields,
  code: C,
): { readonly code: C; readonly message: string; readonly transactionAfter: CallerTransactionAfter; readonly retry: SendInRetry } {
  if (fields.code !== code) {
    throw new TypeError(`sendIn: the core gave the code ${fields.code} for an error of the class ${code}`);
  }

  return { ...fields, code };
}

function detailError(
  detail: SendInErrorDetail,
  fields: RecordFields,
  driverError: Error | undefined,
  readForm: ReadForm,
): TaskSendInError {
  switch (detail.kind) {
    case "appDatabaseNotDeclared":
      return {
        kind: detail.kind,
        ...coded(fields, TaskSendInErrorCode.APP_DATABASE_NOT_DECLARED),
        database: detail.database,
        declared: Object.freeze([...detail.declared]),
      };
    case "handleConnectFailed":
      return { kind: detail.kind, ...coded(fields, TaskSendInErrorCode.HANDLE_CONNECT_FAILED), cause: coreFailureOf(detail.cause) };
    case "releaseLineNewer":
      return {
        kind: detail.kind,
        ...coded(fields, TaskSendInErrorCode.RELEASE_LINE_NEWER),
        stored: lineStage(detail.stored),
        ownLine: detail.ownLine,
        seen: lineAdvanceSeen(detail.seen),
      };
    case "releaseLineSuperseded":
      return {
        kind: detail.kind,
        ...coded(fields, TaskSendInErrorCode.RELEASE_LINE_SUPERSEDED),
        ownLine: detail.ownLine,
        toLine: detail.toLine,
        seen: lineAdvanceSeen(detail.seen),
      };
    case "releaseLineNotYetAdvanced":
      return { kind: detail.kind, ...coded(fields, TaskSendInErrorCode.RELEASE_LINE_NOT_YET_ADVANCED), stored: lineStage(detail.stored), ownLine: detail.ownLine };
    case "releaseLineMigrationFailed":
      return {
        kind: detail.kind,
        ...coded(fields, TaskSendInErrorCode.RELEASE_LINE_MIGRATION_FAILED),
        fromLine: detail.fromLine,
        toLine: detail.toLine,
        ownLine: detail.ownLine,
        version: detail.version,
        sqlstate: detail.sqlstate,
        failure: detail.failure,
        failedAt: detail.failedAt,
      };
    case "transactionOnOtherDatabase":
      return {
        kind: detail.kind,
        ...coded(fields, TaskSendInErrorCode.TRANSACTION_ON_OTHER_DATABASE),
        database: detail.database,
        expectedInstallationId: detail.expectedInstallationId,
        found: foundInstallation(detail.found),
      };
    case "refused":
      return {
        kind: detail.kind,
        ...coded(fields, TaskSendInErrorCode.REFUSED),
        commandId: refusedCommandId(detail.commandId, readForm),
        refusal: taskSendRefused(detail.refusal),
      };
    case "horsiesSchemaMissing":
      return { kind: detail.kind, ...coded(fields, TaskSendInErrorCode.HORSIES_SCHEMA_MISSING), database: detail.database, sqlState: detail.sqlState };
    case "releaseLineNotRead":
      return {
        kind: detail.kind,
        ...coded(fields, TaskSendInErrorCode.RELEASE_LINE_NOT_READ),
        database: detail.database,
        sqlState: detail.sqlState,
        cause: coreFailureOf(detail.cause),
      };
    case "statementFailed":
      return statementFailed(detail.database, detail.sqlState, fields, driverError);
    case "rowRefused":
      return { kind: detail.kind, ...coded(fields, TaskSendInErrorCode.ROW_REFUSED), database: detail.database, detail: detail.detail };
    default:
      return unreachable(detail, "send-in error detail");
  }
}

/**
 * The statement failure with the caller's driver error. The bridge gives it only for a driver failure, which carries
 * the error: a record of it without one is a defect of the package.
 */
function statementFailed(
  database: string,
  sqlState: SqlStateOf,
  fields: RecordFields,
  driverError: Error | undefined,
): TaskSendInStatementFailed {
  if (driverError === undefined) {
    throw new TypeError("sendIn: a statement failure comes from a driver failure, which carries the driver error");
  }

  return { kind: "statementFailed", ...coded(fields, TaskSendInErrorCode.STATEMENT_FAILED), database, sqlState, driverError };
}

/** The public refusal of a record. Pure. */
export function taskSendRefused(record: TaskSendRefusedRecord): TaskSendRefused {
  switch (record.kind) {
    case "taskKeyConflict":
      return Object.freeze({ kind: record.kind, holderTaskId: taskIdFromCore(record.holderTaskId, "sendIn") });
    case "taskRetentionClassNotRegistered":
      return Object.freeze({ kind: record.kind, classKey: record.classKey });
    default:
      return unreachable(record, "task send refusal");
  }
}

/** The public stage of a record. Pure. */
export function lineStage(record: ReleaseLineStageRecord): LineStage {
  return Object.freeze({ ...record });
}

/** How the command learned of the advance, as a public value. Pure. */
export function lineAdvanceSeen(record: LineAdvanceSeenRecord): LineAdvanceSeen {
  return Object.freeze({ ...record });
}

/** The found installation, as a public value. Pure. */
export function foundInstallation(record: FoundInstallationRecord): FoundInstallation {
  return Object.freeze({ ...record });
}

/** A failed read of a command's answer, of any command kind: the records share one shape. */
export type FailedCommandRead = Extract<CommandRead, { readonly kind: "failed" }> | Extract<RerunCommandRead, { readonly kind: "failed" }>;

/** The public error of a failed read record. Pure. */
export function commandReadErrorOf(read: FailedCommandRead): CommandReadError {
  const detail = read.error;

  switch (detail.kind) {
    case "handleConnectFailed":
      return Object.freeze({
        kind: detail.kind,
        ...readCoded(read, CommandReadErrorCode.HANDLE_CONNECT_FAILED),
        cause: coreFailureOf(detail.cause),
      });
    case "readFailed":
      return Object.freeze({
        kind: detail.kind,
        ...readCoded(read, CommandReadErrorCode.READ_FAILED),
        cause: coreFailureOf(detail.cause),
      });
    case "answerUnreadable":
      return Object.freeze({
        kind: detail.kind,
        ...readCoded(read, CommandReadErrorCode.ANSWER_UNREADABLE),
        commandId: detail.commandId,
        detail: detail.detail,
      });
    default:
      return unreachable(detail, "command read error");
  }
}

/**
 * The fields of a failed read whose core code is `code`, the code of the class of its facts. The core gives one code
 * per class (`CommandReadError::code`), so another code is a defect: `TypeError`. Pure.
 */
function readCoded<C extends CommandReadErrorCode>(
  read: FailedCommandRead,
  code: C,
): { readonly code: C; readonly message: string; readonly retry: SendInRetry } {
  if (read.code !== code) {
    throw new TypeError(`commandResult: the core gave the code ${read.code} for an error of the class ${code}`);
  }

  return { code, message: read.message, retry: read.retry };
}
