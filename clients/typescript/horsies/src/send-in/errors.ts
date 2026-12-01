// The errors of a send in the caller's transaction (`TaskSendInError`) and of the read of a command's answer
// (`CommandReadError`), each told apart by `kind`, the core's variant name in camelCase. The core defines each variant, its caller's transaction after it
// (`transactionAfter`) and its retry rule (`retry`) once (`core/src/core/task/send_in.rs`); the bridge gives them, and
// the package names the variants that it decides before any statement with the same rules.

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
import { coreFailureOf } from "../send/catalog-value.ts";
import type { SeatRelayFull } from "../seats/relay-full.ts";
import { unreachable } from "../wire/unreachable.ts";
import type { CommandId, TaskSendRefused } from "./types.ts";
import type { CallerTransactionAfter, SendInRetry, TransactionNotUsableReason } from "../_catalog/send_in.ts";

export type { CallerTransactionAfter, SendInRetry, TransactionNotUsableReason } from "../_catalog/send_in.ts";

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

/** Why the caller's connection cannot hold the statement: the reasons that the TypeScript adapters can show. */
export type TypeScriptNotUsableReason = Extract<
  TransactionNotUsableReason,
  "NO_OPEN_TRANSACTION" | "FAILED_TRANSACTION" | "NOT_CONNECTED" | "RESULT_NOT_TEXT"
>;

/**
 * The fields of every send-in error that the send-in catalog adds: the kind (the core's variant), the core's text, the
 * caller's transaction after it, and its retry rule (the generated catalogs `CallerTransactionAfter` and `SendInRetry`).
 */
export interface SendInErrorFields<K extends string> {
  readonly kind: K;
  readonly message: string;
  readonly transactionAfter: CallerTransactionAfter;
  readonly retry: SendInRetry;
}

/**
 * The app declares no app database `database`. No statement ran. The call checks the name against the app's config,
 * and the handle that sends (in a task child, the child's producer handle) checks it a second time.
 */
export interface TaskSendInAppDatabaseNotDeclared extends SendInErrorFields<"appDatabaseNotDeclared"> {
  readonly database: string;
  /** The names that the app declares, in name order. */
  readonly declared: readonly string[];
}

/**
 * The caller's connection cannot hold the statement. For `RESULT_NOT_TEXT` the statement ran (`mayHaveWritten`); for
 * every other reason no statement ran.
 */
export interface TaskSendInTransactionNotUsable extends SendInErrorFields<"transactionNotUsable"> {
  readonly database: string;
  readonly reason: TypeScriptNotUsableReason;
}

/** The app's own handle could not connect, install the schema, or read the installation id. No statement ran. */
export interface TaskSendInHandleConnectFailed extends SendInErrorFields<"handleConnectFailed"> {
  readonly cause: CoreFailure;
}

/** The database admits a newer release line than this build's (`own`). */
export interface TaskSendInReleaseLineAdvanced extends SendInErrorFields<"releaseLineAdvanced"> {
  readonly stored: LineStage;
  readonly own: number;
  readonly seen: LineAdvanceSeen;
}

/** The database does not admit this build's line (`own`) yet. The statement wrote nothing. */
export interface TaskSendInReleaseLineNotYetAdvanced extends SendInErrorFields<"releaseLineNotYetAdvanced"> {
  readonly stored: LineStage;
  readonly own: number;
}

/** The statement ran on a horsies database of another installation than the app's handle. It wrote nothing. */
export interface TaskSendInTransactionOnOtherDatabase extends SendInErrorFields<"transactionOnOtherDatabase"> {
  readonly database: string;
  readonly expectedInstallationId: string;
  readonly found: FoundInstallation;
}

/**
 * The statement refused the send. A key conflict wrote only its answer (a commit records it); a retention class that is
 * not registered wrote nothing. The caller's transaction is usable.
 */
export interface TaskSendInRefused extends SendInErrorFields<"refused"> {
  /**
   * The id of the refused command. After a commit, `app.commandResult(commandId)` reads a key conflict under it; a
   * retention class that is not registered wrote nothing, so the same command can be sent in a new transaction.
   * `app.parseCommandId(contract, commandId.text)` gives the id with the output type of the task.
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
export interface TaskSendInHorsiesSchemaMissing extends SendInErrorFields<"horsiesSchemaMissing"> {
  readonly database: string;
  readonly sqlState: string;
}

/**
 * The statement met a missing function or table, and the read of the stored release line on the app's handle failed:
 * whether the database has no horsies schema or moved past this build's line is not known. The server aborted the
 * caller's transaction.
 */
export interface TaskSendInReleaseLineNotRead extends SendInErrorFields<"releaseLineNotRead"> {
  readonly database: string;
  readonly sqlState: string;
  readonly cause: CoreFailure;
}

/** The caller's driver failed the statement. The caller's transaction is aborted, or its connection is gone. */
export interface TaskSendInStatementFailed extends SendInErrorFields<"statementFailed"> {
  readonly database: string;
  readonly sqlState: SqlStateOf;
  readonly driverError: Error;
}

/** The row does not fit the statement: a defect of the adapter that read it. The statement may have written. */
export interface TaskSendInRowRefused extends SendInErrorFields<"rowRefused"> {
  readonly database: string;
  readonly detail: string;
}

/**
 * Why a send in the caller's transaction did not give `Queued`. `SEND_SUPPRESSED`, `VALIDATION_FAILED` and
 * `PAYLOAD_TOO_LARGE` are the task send catalog's own errors: no statement ran, so the caller's transaction is as it
 * was. `SEAT_RELAY_FULL` comes in a `SHARED_THREAD` body only: the seat relay held its bound and sent nothing.
 */
export type TaskSendInError =
  | TaskSendSuppressed
  | TaskSendValidationFailed
  | TaskSendPayloadTooLarge
  | SeatRelayFull
  | TaskSendInAppDatabaseNotDeclared
  | TaskSendInTransactionNotUsable
  | TaskSendInHandleConnectFailed
  | TaskSendInReleaseLineAdvanced
  | TaskSendInReleaseLineNotYetAdvanced
  | TaskSendInTransactionOnOtherDatabase
  | TaskSendInRefused
  | TaskSendInHorsiesSchemaMissing
  | TaskSendInReleaseLineNotRead
  | TaskSendInStatementFailed
  | TaskSendInRowRefused;

/** The app's handle could not connect. Nothing was read. */
export interface CommandReadHandleConnectFailed {
  readonly kind: "handleConnectFailed";
  readonly retryable: boolean;
  readonly message: string;
  readonly cause: CoreFailure;
}

/** The read failed. */
export interface CommandReadFailed {
  readonly kind: "readFailed";
  readonly retryable: boolean;
  readonly message: string;
  readonly cause: CoreFailure;
}

/** The stored answer does not decode: a defect of the stored row or of the reader. */
export interface CommandAnswerUnreadable {
  readonly kind: "answerUnreadable";
  readonly retryable: false;
  readonly message: string;
  readonly commandId: string;
  readonly detail: string;
}

/** Why the answer of a command could not be read, told apart by `kind`. `seatRelayFull` comes in a `SHARED_THREAD` body only. */
export type CommandReadError = CommandReadHandleConnectFailed | CommandReadFailed | CommandAnswerUnreadable | SeatRelayFull;

/** The app declares no app database `database`. Pure. */
export function appDatabaseNotDeclared(database: string, declared: readonly string[]): TaskSendInAppDatabaseNotDeclared {
  return Object.freeze({
    kind: "appDatabaseNotDeclared",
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
  reason: TypeScriptNotUsableReason,
  detail: string,
): TaskSendInTransactionNotUsable {
  return Object.freeze({
    kind: "transactionNotUsable",
    message: `the transaction of app database ${database} cannot hold the send: ${reason}: ${detail}`,
    transactionAfter: reason === "RESULT_NOT_TEXT" ? "MAY_HAVE_WRITTEN" : "UNCHANGED",
    retry: "NEVER",
    database,
    reason,
  });
}

/**
 * The public error of a record of the bridge, for the send of `commandId`. `driverError` is the error of the caller's
 * driver, if any. Pure.
 */
export function sendInErrorOf(
  record: SendInErrorRecord,
  driverError: Error | undefined,
  commandId: RefusedCommandId,
): TaskSendInError {
  const fields = { message: record.message, transactionAfter: record.transactionAfter, retry: record.retry };

  return Object.freeze(detailError(record.error, fields, driverError, commandId));
}

/** The fields that each error of a record carries. */
type RecordFields = { readonly message: string; readonly transactionAfter: CallerTransactionAfter; readonly retry: SendInRetry };

function detailError(
  detail: SendInErrorDetail,
  fields: RecordFields,
  driverError: Error | undefined,
  commandId: RefusedCommandId,
): TaskSendInError {
  switch (detail.kind) {
    case "appDatabaseNotDeclared":
      return {
        kind: detail.kind,
        ...fields,
        database: detail.database,
        declared: Object.freeze([...detail.declared]),
      };
    case "handleConnectFailed":
      return { kind: detail.kind, ...fields, cause: coreFailureOf(detail.cause) };
    case "releaseLineAdvanced":
      return {
        kind: detail.kind,
        ...fields,
        stored: lineStage(detail.stored),
        own: detail.own,
        seen: lineAdvanceSeen(detail.seen),
      };
    case "releaseLineNotYetAdvanced":
      return { kind: detail.kind, ...fields, stored: lineStage(detail.stored), own: detail.own };
    case "transactionOnOtherDatabase":
      return {
        kind: detail.kind,
        ...fields,
        database: detail.database,
        expectedInstallationId: detail.expectedInstallationId,
        found: foundInstallation(detail.found),
      };
    case "refused":
      return { kind: detail.kind, ...fields, commandId, refusal: taskSendRefused(detail.refusal) };
    case "horsiesSchemaMissing":
      return { kind: detail.kind, ...fields, database: detail.database, sqlState: detail.sqlState };
    case "releaseLineNotRead":
      return {
        kind: detail.kind,
        ...fields,
        database: detail.database,
        sqlState: detail.sqlState,
        cause: coreFailureOf(detail.cause),
      };
    case "statementFailed":
      return statementFailed(detail.database, detail.sqlState, fields, driverError);
    case "rowRefused":
      return { kind: detail.kind, ...fields, database: detail.database, detail: detail.detail };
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

  return { kind: "statementFailed", ...fields, database, sqlState, driverError };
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

function lineStage(record: ReleaseLineStageRecord): LineStage {
  return Object.freeze({ ...record });
}

function lineAdvanceSeen(record: LineAdvanceSeenRecord): LineAdvanceSeen {
  return Object.freeze({ ...record });
}

function foundInstallation(record: FoundInstallationRecord): FoundInstallation {
  return Object.freeze({ ...record });
}

/** The public error of a failed read record. Pure. */
export function commandReadErrorOf(read: Extract<CommandRead, { readonly kind: "failed" }>): CommandReadError {
  const detail = read.error;

  switch (detail.kind) {
    case "handleConnectFailed":
      return Object.freeze({
        kind: detail.kind,
        retryable: read.retryable,
        message: read.message,
        cause: coreFailureOf(detail.cause),
      });
    case "readFailed":
      return Object.freeze({
        kind: detail.kind,
        retryable: read.retryable,
        message: read.message,
        cause: coreFailureOf(detail.cause),
      });
    case "answerUnreadable":
      return Object.freeze({
        kind: detail.kind,
        retryable: false,
        message: read.message,
        commandId: detail.commandId,
        detail: detail.detail,
      });
    default:
      return unreachable(detail, "command read error");
  }
}
