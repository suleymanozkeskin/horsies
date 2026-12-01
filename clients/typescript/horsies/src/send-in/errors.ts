// The errors of a send in the caller's transaction (`TaskSendInError`) and of the read of a command's answer
// (`CommandReadError`), each told apart by `kind`. The core defines each variant, its caller's transaction after it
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
import type { TaskSendRefused } from "./types.ts";

/** The codes of `TaskSendInError` that the send-in catalog adds to the task send catalog. */
export const TaskSendInErrorCode = {
  APP_DATABASE_NOT_DECLARED: "APP_DATABASE_NOT_DECLARED",
  TRANSACTION_NOT_USABLE: "TRANSACTION_NOT_USABLE",
  HANDLE_CONNECT_FAILED: "HANDLE_CONNECT_FAILED",
  RELEASE_LINE_ADVANCED: "RELEASE_LINE_ADVANCED",
  RELEASE_LINE_NOT_YET_ADVANCED: "RELEASE_LINE_NOT_YET_ADVANCED",
  TRANSACTION_ON_OTHER_DATABASE: "TRANSACTION_ON_OTHER_DATABASE",
  REFUSED: "REFUSED",
  HORSIES_SCHEMA_MISSING: "HORSIES_SCHEMA_MISSING",
  RELEASE_LINE_NOT_READ: "RELEASE_LINE_NOT_READ",
  STATEMENT_FAILED: "STATEMENT_FAILED",
  ROW_REFUSED: "ROW_REFUSED",
} as const;

export type TaskSendInErrorCode = (typeof TaskSendInErrorCode)[keyof typeof TaskSendInErrorCode];

/** The codes of `CommandReadError`. */
export const CommandReadErrorCode = {
  HANDLE_CONNECT_FAILED: "HANDLE_CONNECT_FAILED",
  READ_FAILED: "READ_FAILED",
  ANSWER_UNREADABLE: "ANSWER_UNREADABLE",
} as const;

export type CommandReadErrorCode = (typeof CommandReadErrorCode)[keyof typeof CommandReadErrorCode];

/** What the caller's transaction is after a send in it failed. */
export type CallerTransactionAfter =
  /** No statement ran: the transaction is as it was. */
  | "unchanged"
  /** The statement ran and wrote nothing; the transaction is usable. */
  | "usableNothingWritten"
  /** The statement wrote only the refused answer (a key conflict); the transaction is usable. */
  | "usableAnswerWritten"
  /** The server aborted the transaction, or its connection is gone: roll it back. */
  | "aborted"
  /** The statement may have written: roll the transaction back. */
  | "mayHaveWritten";

/** Whether a failed send can succeed when it is tried again. */
export type SendInRetry =
  /** The same send meets the same refusal. */
  | "never"
  /** A blocking form ran on an event loop thread; the async form can run. The TypeScript client has no blocking form. */
  | "useAsyncForm"
  /** The cause may clear; the same send can succeed later. */
  | "whenCauseClears"
  /** The send can succeed after the release line of the database settles. */
  | "afterLineSettles"
  /** The send can succeed in a new transaction once its retention class is registered. */
  | "inNewTransaction"
  /** Roll back and run the whole transaction again (SQLSTATE class `40` or `08`). */
  | "wholeTransaction"
  /** The retry rule of the caller's driver for the SQLSTATE. */
  | "driverRule";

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

/** Why the caller's connection cannot hold the statement. */
export type TransactionNotUsableReason = "NO_OPEN_TRANSACTION" | "FAILED_TRANSACTION" | "NOT_CONNECTED" | "RESULT_NOT_TEXT";

/** The fields of every send-in error that the send-in catalog adds. */
interface SendInErrorFields<K extends string, C extends TaskSendInErrorCode> {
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
export interface TaskSendInAppDatabaseNotDeclared
  extends SendInErrorFields<"appDatabaseNotDeclared", typeof TaskSendInErrorCode.APP_DATABASE_NOT_DECLARED> {
  readonly database: string;
  /** The names that the app declares, in name order. */
  readonly declared: readonly string[];
}

/**
 * The caller's connection cannot hold the statement. For `RESULT_NOT_TEXT` the statement ran (`mayHaveWritten`); for
 * every other reason no statement ran.
 */
export interface TaskSendInTransactionNotUsable
  extends SendInErrorFields<"transactionNotUsable", typeof TaskSendInErrorCode.TRANSACTION_NOT_USABLE> {
  readonly database: string;
  readonly reason: TransactionNotUsableReason;
}

/** The app's own handle could not connect, install the schema, or read the installation id. No statement ran. */
export interface TaskSendInHandleConnectFailed
  extends SendInErrorFields<"handleConnectFailed", typeof TaskSendInErrorCode.HANDLE_CONNECT_FAILED> {
  readonly cause: CoreFailure;
}

/** The database admits a newer release line than this build's (`own`). */
export interface TaskSendInReleaseLineAdvanced
  extends SendInErrorFields<"releaseLineAdvanced", typeof TaskSendInErrorCode.RELEASE_LINE_ADVANCED> {
  readonly stored: LineStage;
  readonly own: number;
  readonly seen: LineAdvanceSeen;
}

/** The database does not admit this build's line (`own`) yet. The statement wrote nothing. */
export interface TaskSendInReleaseLineNotYetAdvanced
  extends SendInErrorFields<"releaseLineNotYetAdvanced", typeof TaskSendInErrorCode.RELEASE_LINE_NOT_YET_ADVANCED> {
  readonly stored: LineStage;
  readonly own: number;
}

/** The statement ran on a horsies database of another installation than the app's handle. It wrote nothing. */
export interface TaskSendInTransactionOnOtherDatabase
  extends SendInErrorFields<"transactionOnOtherDatabase", typeof TaskSendInErrorCode.TRANSACTION_ON_OTHER_DATABASE> {
  readonly database: string;
  readonly expectedInstallationId: string;
  readonly found: FoundInstallation;
}

/**
 * The statement refused the send. A key conflict wrote only its answer (a commit records it); a retention class that is
 * not registered wrote nothing. The caller's transaction is usable.
 */
export interface TaskSendInRefused extends SendInErrorFields<"refused", typeof TaskSendInErrorCode.REFUSED> {
  readonly refusal: TaskSendRefused;
}

/**
 * The database of the caller's transaction has no horsies schema, its schema is older than this build, or
 * `search_path` does not reach it (`sqlState` `42883` or `42P01`). The server aborted the caller's transaction.
 */
export interface TaskSendInHorsiesSchemaMissing
  extends SendInErrorFields<"horsiesSchemaMissing", typeof TaskSendInErrorCode.HORSIES_SCHEMA_MISSING> {
  readonly database: string;
  readonly sqlState: string;
}

/**
 * The statement met a missing function or table, and the read of the stored release line on the app's handle failed:
 * whether the database has no horsies schema or moved past this build's line is not known. The server aborted the
 * caller's transaction.
 */
export interface TaskSendInReleaseLineNotRead
  extends SendInErrorFields<"releaseLineNotRead", typeof TaskSendInErrorCode.RELEASE_LINE_NOT_READ> {
  readonly database: string;
  readonly sqlState: string;
  readonly cause: CoreFailure;
}

/** The caller's driver failed the statement. The caller's transaction is aborted, or its connection is gone. */
export interface TaskSendInStatementFailed
  extends SendInErrorFields<"statementFailed", typeof TaskSendInErrorCode.STATEMENT_FAILED> {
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
  readonly code: typeof CommandReadErrorCode.HANDLE_CONNECT_FAILED;
  readonly retryable: boolean;
  readonly message: string;
  readonly cause: CoreFailure;
}

/** The read failed. */
export interface CommandReadFailed {
  readonly kind: "readFailed";
  readonly code: typeof CommandReadErrorCode.READ_FAILED;
  readonly retryable: boolean;
  readonly message: string;
  readonly cause: CoreFailure;
}

/** The stored answer does not decode: a defect of the stored row or of the reader. */
export interface CommandAnswerUnreadable {
  readonly kind: "answerUnreadable";
  readonly code: typeof CommandReadErrorCode.ANSWER_UNREADABLE;
  readonly retryable: false;
  readonly message: string;
  readonly commandId: string;
  readonly detail: string;
}

/** Why the answer of a command could not be read. `SEAT_RELAY_FULL` comes in a `SHARED_THREAD` body only. */
export type CommandReadError = CommandReadHandleConnectFailed | CommandReadFailed | CommandAnswerUnreadable | SeatRelayFull;

/** The app declares no app database `database`. Pure. */
export function appDatabaseNotDeclared(database: string, declared: readonly string[]): TaskSendInAppDatabaseNotDeclared {
  return Object.freeze({
    kind: "appDatabaseNotDeclared",
    code: TaskSendInErrorCode.APP_DATABASE_NOT_DECLARED,
    message: `the app declares no app database ${JSON.stringify(database)}; it declares ${JSON.stringify(declared)}`,
    transactionAfter: "unchanged",
    retry: "never",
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
    transactionAfter: reason === "RESULT_NOT_TEXT" ? "mayHaveWritten" : "unchanged",
    retry: "never",
    database,
    reason,
  });
}

/** The public error of a record of the bridge. `driverError` is the error of the caller's driver, if any. Pure. */
export function sendInErrorOf(record: SendInErrorRecord, driverError: Error | undefined): TaskSendInError {
  const fields = { message: record.message, transactionAfter: record.transactionAfter, retry: record.retry };

  return Object.freeze(detailError(record.error, fields, driverError));
}

/** The fields that each error of a record carries. */
type RecordFields = { readonly message: string; readonly transactionAfter: CallerTransactionAfter; readonly retry: SendInRetry };

function detailError(detail: SendInErrorDetail, fields: RecordFields, driverError: Error | undefined): TaskSendInError {
  const code = TaskSendInErrorCode;

  switch (detail.kind) {
    case "appDatabaseNotDeclared":
      return {
        kind: detail.kind,
        code: code.APP_DATABASE_NOT_DECLARED,
        ...fields,
        database: detail.database,
        declared: Object.freeze([...detail.declared]),
      };
    case "handleConnectFailed":
      return { kind: detail.kind, code: code.HANDLE_CONNECT_FAILED, ...fields, cause: coreFailureOf(detail.cause) };
    case "releaseLineAdvanced":
      return {
        kind: detail.kind,
        code: code.RELEASE_LINE_ADVANCED,
        ...fields,
        stored: lineStage(detail.stored),
        own: detail.own,
        seen: lineAdvanceSeen(detail.seen),
      };
    case "releaseLineNotYetAdvanced":
      return { kind: detail.kind, code: code.RELEASE_LINE_NOT_YET_ADVANCED, ...fields, stored: lineStage(detail.stored), own: detail.own };
    case "transactionOnOtherDatabase":
      return {
        kind: detail.kind,
        code: code.TRANSACTION_ON_OTHER_DATABASE,
        ...fields,
        database: detail.database,
        expectedInstallationId: detail.expectedInstallationId,
        found: foundInstallation(detail.found),
      };
    case "refused":
      return { kind: detail.kind, code: code.REFUSED, ...fields, refusal: taskSendRefused(detail.refusal) };
    case "horsiesSchemaMissing":
      return { kind: detail.kind, code: code.HORSIES_SCHEMA_MISSING, ...fields, database: detail.database, sqlState: detail.sqlState };
    case "releaseLineNotRead":
      return {
        kind: detail.kind,
        code: code.RELEASE_LINE_NOT_READ,
        ...fields,
        database: detail.database,
        sqlState: detail.sqlState,
        cause: coreFailureOf(detail.cause),
      };
    case "statementFailed":
      return statementFailed(detail.database, detail.sqlState, fields, driverError);
    case "rowRefused":
      return { kind: detail.kind, code: code.ROW_REFUSED, ...fields, database: detail.database, detail: detail.detail };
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

  return { kind: "statementFailed", code: TaskSendInErrorCode.STATEMENT_FAILED, ...fields, database, sqlState, driverError };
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
        code: CommandReadErrorCode.HANDLE_CONNECT_FAILED,
        retryable: read.retryable,
        message: read.message,
        cause: coreFailureOf(detail.cause),
      });
    case "readFailed":
      return Object.freeze({
        kind: detail.kind,
        code: CommandReadErrorCode.READ_FAILED,
        retryable: read.retryable,
        message: read.message,
        cause: coreFailureOf(detail.cause),
      });
    case "answerUnreadable":
      return Object.freeze({
        kind: detail.kind,
        code: CommandReadErrorCode.ANSWER_UNREADABLE,
        retryable: false,
        message: read.message,
        commandId: detail.commandId,
        detail: detail.detail,
      });
    default:
      return unreachable(detail, "command read error");
  }
}
