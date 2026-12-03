// The errors of a rerun in the caller's transaction (`RerunInError`), each told apart by `kind`, the core's variant
// name in camelCase, and by `code`, the core's code of its class (the generated catalog `RerunInErrorCode`). The core
// defines each variant, its code, its caller's transaction after it (`transactionAfter`) and its retry rule (`retry`)
// once (`core/src/core/history/rerun/rerun_in.rs`); the bridge gives them, and the package names the variants that it
// decides before any core call with the same rules. The variants that a send in the caller's transaction also has keep
// its kinds, its codes and its fields.
//
// The types are written here by hand: the codegen writes no error types of a core enum that is generic over the
// caller's driver error (`RerunInError<E, I>`), issue #2777.

import type { CoreFailure } from "../_catalog/error_detail.ts";
import type { CallerTransactionAfter, SendInRetry, TransactionNotUsableReason } from "../_catalog/send_in.ts";
import { RerunInErrorCode } from "../_catalog/send_in.ts";
import type { SqlStateOf } from "../caller/caller.ts";
import { taskIdFromCore } from "../contract/ids.ts";
import type { RerunAppliedRecord, RerunInErrorDetail, RerunInErrorRecord, RerunRefusedRecord } from "../native/sends/rerun-in.ts";
import type { TaskSendValidationFailed } from "../_catalog/task_send_errors.ts";
import type { SeatRelayFull } from "../seats/relay-full.ts";
import { coreFailureOf } from "../send/catalog-value.ts";
import { refusedRerunCommandId } from "../send-in/command-id.ts";
import { type FoundInstallation, foundInstallation, type LineAdvanceSeen, lineAdvanceSeen, type LineStage, lineStage, notUsableAfter } from "../send-in/errors.ts";
import type { CommandId } from "../send-in/types.ts";
import { unreachable } from "../wire/unreachable.ts";
import type { RerunInvalidCommand, RerunInvalidPolicy, RerunStoredFamily } from "./errors.ts";
import type { RerunApplied, RerunRefused } from "./types.ts";

export type { RerunInErrorCode } from "../_catalog/send_in.ts";

/**
 * The fields of every error of the rerun-in catalog: the kind (the core's variant), the code of its class
 * (`RerunInErrorCode`), the core's text, the caller's transaction after it, and its retry rule (the generated catalogs
 * `CallerTransactionAfter` and `SendInRetry`).
 */
export interface RerunInErrorFields<K extends string, C extends RerunInErrorCode> {
  readonly kind: K;
  readonly code: C;
  readonly message: string;
  readonly transactionAfter: CallerTransactionAfter;
  readonly retry: SendInRetry;
}

/**
 * The app declares no app database `database`. No statement ran. The call checks the name against the app's config,
 * and the handle that reruns (in a task child, the child's producer handle) checks it a second time.
 */
export interface RerunInAppDatabaseNotDeclared
  extends RerunInErrorFields<"appDatabaseNotDeclared", typeof RerunInErrorCode.APP_DATABASE_NOT_DECLARED> {
  readonly database: string;
  /** The names that the app declares, in name order. */
  readonly declared: readonly string[];
}

/**
 * The caller's connection cannot hold a statement of the rerun. The TypeScript adapters give `NO_OPEN_TRANSACTION`,
 * `FAILED_TRANSACTION`, `NOT_CONNECTED` and `RESULT_NOT_TEXT`. For `RESULT_NOT_TEXT` the statement ran
 * (`MAY_HAVE_WRITTEN`); for every other reason the statement did not run.
 */
export interface RerunInTransactionNotUsable
  extends RerunInErrorFields<"transactionNotUsable", typeof RerunInErrorCode.TRANSACTION_NOT_USABLE> {
  readonly database: string;
  readonly reason: TransactionNotUsableReason;
}

/** The app's own handle could not connect, install the schema, or read the installation id. No statement ran. */
export interface RerunInHandleConnectFailed
  extends RerunInErrorFields<"handleConnectFailed", typeof RerunInErrorCode.HANDLE_CONNECT_FAILED> {
  readonly cause: CoreFailure;
}

/** The database admits a newer release line than this build's (`ownLine`). */
export interface RerunInReleaseLineNewer
  extends RerunInErrorFields<"releaseLineNewer", typeof RerunInErrorCode.RELEASE_LINE_NEWER> {
  readonly stored: LineStage;
  readonly ownLine: number;
  readonly seen: LineAdvanceSeen;
}

/** An advance away from this build's line (`ownLine`) to `toLine` is migrating. The statements wrote nothing. */
export interface RerunInReleaseLineSuperseded
  extends RerunInErrorFields<"releaseLineSuperseded", typeof RerunInErrorCode.RELEASE_LINE_SUPERSEDED> {
  readonly ownLine: number;
  readonly toLine: number;
  readonly seen: LineAdvanceSeen;
}

/** The database does not admit this build's line (`ownLine`) yet. The statements wrote nothing. */
export interface RerunInReleaseLineNotYetAdvanced
  extends RerunInErrorFields<"releaseLineNotYetAdvanced", typeof RerunInErrorCode.RELEASE_LINE_NOT_YET_ADVANCED> {
  readonly stored: LineStage;
  readonly ownLine: number;
}

/**
 * An advance (`fromLine` to `toLine`) from a line below this build's line (`ownLine`) stopped: the stored line records a
 * migration of the advance (`version`) that failed for good, with the SQLSTATE `sqlstate`, the text `failure` and the
 * instant `failedAt`. No worker tries the advance again. The statements wrote nothing.
 */
export interface RerunInReleaseLineMigrationFailed
  extends RerunInErrorFields<"releaseLineMigrationFailed", typeof RerunInErrorCode.RELEASE_LINE_MIGRATION_FAILED> {
  readonly fromLine: number;
  readonly toLine: number;
  readonly ownLine: number;
  readonly version: bigint;
  readonly sqlstate: string;
  readonly failure: string;
  readonly failedAt: string;
}

/** The statements ran on a horsies database of another installation than the app's handle. They wrote nothing. */
export interface RerunInTransactionOnOtherDatabase
  extends RerunInErrorFields<"transactionOnOtherDatabase", typeof RerunInErrorCode.TRANSACTION_ON_OTHER_DATABASE> {
  readonly database: string;
  readonly expectedInstallationId: string;
  readonly found: FoundInstallation;
}

/**
 * The command id of a refused rerun. A recorded answer never changes, so the command is never applied: its applied
 * answer type is `never`.
 */
export type RefusedRerunCommandId = CommandId<never, RerunRefused>;

/**
 * The statements refused the rerun. Every refusal but `retentionClassNotRegistered` wrote only its answer (a commit
 * records it); an unregistered class wrote nothing. The caller's transaction is usable.
 */
export interface RerunInRefused extends RerunInErrorFields<"refused", typeof RerunInErrorCode.REFUSED> {
  /**
   * The id of the refused command, the id that the new task would have had. After a commit, `app.commandResult(commandId)`
   * reads the same refusal; an unregistered class wrote nothing, so it reads `commandNotRecorded`.
   */
  readonly commandId: RefusedRerunCommandId;
  readonly refusal: RerunRefused;
}

/** Another client family installed the database, or it records none. The rerun wrote nothing. */
export interface RerunInClientFamilyMismatch
  extends RerunInErrorFields<"clientFamilyMismatch", typeof RerunInErrorCode.CLIENT_FAMILY_MISMATCH> {
  readonly stored: RerunStoredFamily;
}

/** The family row holds a value that is not a client family: corrupt stored data. The rerun wrote nothing. */
export interface RerunInUnknownStoredFamily
  extends RerunInErrorFields<"unknownStoredFamily", typeof RerunInErrorCode.UNKNOWN_STORED_FAMILY> {
  readonly stored: string;
}

/** The idempotency key of the rerun is not valid: empty, or more than 255 UTF-8 bytes. The rerun wrote nothing. */
export type RerunInIdempotencyKeyRefused = RerunInErrorFields<"idempotencyKeyRefused", typeof RerunInErrorCode.IDEMPOTENCY_KEY_REFUSED>;

/**
 * The stored retry list of the source names the custom code `retryCode`, and the app's contract for the task
 * `taskName` does not declare it. The rerun wrote nothing; the same call meets it again until the contract declares the
 * code in `errorCodes`.
 */
export interface RerunInRetryCodeNotDeclared
  extends RerunInErrorFields<"retryCodeNotDeclared", typeof RerunInErrorCode.RETRY_CODE_NOT_DECLARED> {
  readonly taskName: string;
  readonly retryCode: string;
}

/**
 * The stored retry list of the source names a custom code, and the app does not list the task `taskName`. The rerun
 * wrote nothing; the same call meets it again until the app lists the task's contract.
 */
export interface RerunInTaskNotRegistered
  extends RerunInErrorFields<"taskNotRegistered", typeof RerunInErrorCode.TASK_NOT_REGISTERED> {
  readonly taskName: string;
}

/**
 * The database of the caller's transaction has no horsies schema, its schema is older than this build, or
 * `search_path` does not reach it (`sqlState` `42883` or `42P01`). The server aborted the caller's transaction.
 */
export interface RerunInHorsiesSchemaMissing
  extends RerunInErrorFields<"horsiesSchemaMissing", typeof RerunInErrorCode.HORSIES_SCHEMA_MISSING> {
  readonly database: string;
  readonly sqlState: string;
}

/**
 * A statement met a missing function or table, and the read of the stored release line on the app's handle failed.
 * The server aborted the caller's transaction.
 */
export interface RerunInReleaseLineNotRead
  extends RerunInErrorFields<"releaseLineNotRead", typeof RerunInErrorCode.RELEASE_LINE_NOT_READ> {
  readonly database: string;
  readonly sqlState: string;
  readonly cause: CoreFailure;
}

/** The caller's driver failed a statement. The caller's transaction is aborted, or its connection is gone. */
export interface RerunInStatementFailed
  extends RerunInErrorFields<"statementFailed", typeof RerunInErrorCode.STATEMENT_FAILED> {
  readonly database: string;
  readonly sqlState: SqlStateOf;
  readonly driverError: Error;
}

/** A row does not fit its statement: a defect of the adapter that read it. The statement may have written. */
export interface RerunInRowRefused extends RerunInErrorFields<"rowRefused", typeof RerunInErrorCode.ROW_REFUSED> {
  readonly database: string;
  readonly detail: string;
}

/**
 * Why a rerun in the caller's transaction did not give `Queued`. `INVALID_COMMAND` and `INVALID_POLICY` are the rerun
 * catalog's own errors; `VALIDATION_FAILED` is the task send catalog's error of a command id that could not be minted,
 * the same class as a send's; `SEAT_RELAY_FULL` comes in a `SHARED_THREAD` body only. Each comes before any statement,
 * so the caller's transaction is as it was. A throw of the call (a `CoreError`, a defect) states no after-state: roll the
 * caller's transaction back.
 */
export type RerunInError =
  | RerunInvalidCommand
  | RerunInvalidPolicy
  | TaskSendValidationFailed
  | SeatRelayFull
  | RerunInAppDatabaseNotDeclared
  | RerunInTransactionNotUsable
  | RerunInHandleConnectFailed
  | RerunInReleaseLineNewer
  | RerunInReleaseLineSuperseded
  | RerunInReleaseLineNotYetAdvanced
  | RerunInReleaseLineMigrationFailed
  | RerunInTransactionOnOtherDatabase
  | RerunInRefused
  | RerunInClientFamilyMismatch
  | RerunInUnknownStoredFamily
  | RerunInIdempotencyKeyRefused
  | RerunInRetryCodeNotDeclared
  | RerunInTaskNotRegistered
  | RerunInHorsiesSchemaMissing
  | RerunInReleaseLineNotRead
  | RerunInStatementFailed
  | RerunInRowRefused;

/** The app declares no app database `database`. Pure. */
export function rerunAppDatabaseNotDeclared(database: string, declared: readonly string[]): RerunInAppDatabaseNotDeclared {
  return Object.freeze({
    kind: "appDatabaseNotDeclared",
    code: RerunInErrorCode.APP_DATABASE_NOT_DECLARED,
    message: `the app declares no app database ${JSON.stringify(database)}; it declares ${JSON.stringify(declared)}`,
    transactionAfter: "UNCHANGED",
    retry: "NEVER",
    database,
    declared: Object.freeze([...declared]),
  });
}

/** The caller's connection cannot hold a statement of the rerun, for `reason`, with the cause `detail`. Pure. */
export function rerunTransactionNotUsable(
  database: string,
  reason: TransactionNotUsableReason,
  detail: string,
): RerunInTransactionNotUsable {
  return Object.freeze({
    kind: "transactionNotUsable",
    code: RerunInErrorCode.TRANSACTION_NOT_USABLE,
    message: `the transaction of app database ${database} cannot hold the rerun: ${reason}: ${detail}`,
    transactionAfter: notUsableAfter(reason),
    retry: "NEVER",
    database,
    reason,
  });
}

/** The row did not fit the statement in the adapter: the statement may have written. Pure. */
export function rerunRowRefused(database: string, detail: string): RerunInRowRefused {
  return Object.freeze({
    kind: "rowRefused",
    code: RerunInErrorCode.ROW_REFUSED,
    message: `a rerun statement on app database ${database} returned a row it does not define: ${detail}`,
    transactionAfter: "MAY_HAVE_WRITTEN",
    retry: "NEVER",
    database,
    detail,
  });
}

/** The fields that each error of a record carries, with the core's code of its class. */
type RecordFields = {
  readonly code: RerunInErrorCode;
  readonly message: string;
  readonly transactionAfter: CallerTransactionAfter;
  readonly retry: SendInRetry;
};

/**
 * The fields of a record whose core code is `code`, the code of the class of its facts. The core gives one code per
 * class (`RerunInError::code`), so another code is a defect: `TypeError`. Pure.
 */
function coded<C extends RerunInErrorCode>(fields: RecordFields, code: C): RecordFields & { readonly code: C } {
  if (fields.code !== code) {
    throw new TypeError(`rerunTaskIn: the core gave the code ${fields.code} for an error of the class ${code}`);
  }

  return { ...fields, code };
}

/** The public error of a record of the bridge. `driverError` is the error of the caller's driver, if any. Pure. */
export function rerunInErrorOf(record: RerunInErrorRecord, driverError: Error | undefined): RerunInError {
  const fields: RecordFields = {
    code: record.code,
    message: record.message,
    transactionAfter: record.transactionAfter,
    retry: record.retry,
  };

  const detail = record.error;

  switch (detail.kind) {
    case "appDatabaseNotDeclared":
    case "handleConnectFailed":
    case "refused":
    case "clientFamilyMismatch":
    case "unknownStoredFamily":
    case "idempotencyKeyRefused":
    case "retryCodeNotDeclared":
    case "taskNotRegistered":
      return Object.freeze(callError(detail, fields));
    case "releaseLineNewer":
    case "releaseLineSuperseded":
    case "releaseLineNotYetAdvanced":
    case "releaseLineMigrationFailed":
    case "transactionOnOtherDatabase":
    case "horsiesSchemaMissing":
    case "releaseLineNotRead":
    case "statementFailed":
    case "rowRefused":
      return Object.freeze(statementError(detail, fields, driverError));
    default:
      return unreachable(detail, "rerun-in error detail");
  }
}

/** The details that the prepare, the decision on the row and the refusals give. */
type CallDetail = Extract<
  RerunInErrorDetail,
  {
    readonly kind:
      | "appDatabaseNotDeclared"
      | "handleConnectFailed"
      | "refused"
      | "clientFamilyMismatch"
      | "unknownStoredFamily"
      | "idempotencyKeyRefused"
      | "retryCodeNotDeclared"
      | "taskNotRegistered";
  }
>;

/** The details that a statement's answer or a driver failure gives. */
type StatementDetail = Exclude<RerunInErrorDetail, CallDetail>;

/** The public error of a call detail. Pure. */
function callError(detail: CallDetail, fields: RecordFields): RerunInError {
  switch (detail.kind) {
    case "appDatabaseNotDeclared":
      return {
        kind: detail.kind,
        ...coded(fields, RerunInErrorCode.APP_DATABASE_NOT_DECLARED),
        database: detail.database,
        declared: Object.freeze([...detail.declared]),
      };
    case "handleConnectFailed":
      return { kind: detail.kind, ...coded(fields, RerunInErrorCode.HANDLE_CONNECT_FAILED), cause: coreFailureOf(detail.cause) };
    case "refused":
      return {
        kind: detail.kind,
        ...coded(fields, RerunInErrorCode.REFUSED),
        commandId: refusedRerunCommandId(detail.commandId),
        refusal: rerunRefused(detail.refusal),
      };
    case "clientFamilyMismatch":
      return { kind: detail.kind, ...coded(fields, RerunInErrorCode.CLIENT_FAMILY_MISMATCH), stored: Object.freeze({ ...detail.stored }) };
    case "unknownStoredFamily":
      return { kind: detail.kind, ...coded(fields, RerunInErrorCode.UNKNOWN_STORED_FAMILY), stored: detail.stored };
    case "idempotencyKeyRefused":
      return { kind: detail.kind, ...coded(fields, RerunInErrorCode.IDEMPOTENCY_KEY_REFUSED) };
    case "retryCodeNotDeclared":
      return {
        kind: detail.kind,
        ...coded(fields, RerunInErrorCode.RETRY_CODE_NOT_DECLARED),
        taskName: detail.taskName,
        retryCode: detail.retryCode,
      };
    case "taskNotRegistered":
      return { kind: detail.kind, ...coded(fields, RerunInErrorCode.TASK_NOT_REGISTERED), taskName: detail.taskName };
    default:
      return unreachable(detail, "rerun-in call detail");
  }
}

/** The public error of a statement detail, with the caller's driver error of a driver failure. Pure. */
function statementError(detail: StatementDetail, fields: RecordFields, driverError: Error | undefined): RerunInError {
  switch (detail.kind) {
    case "releaseLineNewer":
      return {
        kind: detail.kind,
        ...coded(fields, RerunInErrorCode.RELEASE_LINE_NEWER),
        stored: lineStage(detail.stored),
        ownLine: detail.ownLine,
        seen: lineAdvanceSeen(detail.seen),
      };
    case "releaseLineSuperseded":
      return {
        kind: detail.kind,
        ...coded(fields, RerunInErrorCode.RELEASE_LINE_SUPERSEDED),
        ownLine: detail.ownLine,
        toLine: detail.toLine,
        seen: lineAdvanceSeen(detail.seen),
      };
    case "releaseLineNotYetAdvanced":
      return { kind: detail.kind, ...coded(fields, RerunInErrorCode.RELEASE_LINE_NOT_YET_ADVANCED), stored: lineStage(detail.stored), ownLine: detail.ownLine };
    case "releaseLineMigrationFailed":
      return {
        kind: detail.kind,
        ...coded(fields, RerunInErrorCode.RELEASE_LINE_MIGRATION_FAILED),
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
        ...coded(fields, RerunInErrorCode.TRANSACTION_ON_OTHER_DATABASE),
        database: detail.database,
        expectedInstallationId: detail.expectedInstallationId,
        found: foundInstallation(detail.found),
      };
    case "horsiesSchemaMissing":
      return { kind: detail.kind, ...coded(fields, RerunInErrorCode.HORSIES_SCHEMA_MISSING), database: detail.database, sqlState: detail.sqlState };
    case "releaseLineNotRead":
      return {
        kind: detail.kind,
        ...coded(fields, RerunInErrorCode.RELEASE_LINE_NOT_READ),
        database: detail.database,
        sqlState: detail.sqlState,
        cause: coreFailureOf(detail.cause),
      };
    case "statementFailed":
      return statementFailed(detail.database, detail.sqlState, fields, driverError);
    case "rowRefused":
      return { kind: detail.kind, ...coded(fields, RerunInErrorCode.ROW_REFUSED), database: detail.database, detail: detail.detail };
    default:
      return unreachable(detail, "rerun-in statement detail");
  }
}

/**
 * The statement failure with the caller's driver error. The bridge gives it only for a driver failure, which carries
 * the error: a record of it without one is a defect of the package.
 */
function statementFailed(database: string, sqlState: SqlStateOf, fields: RecordFields, driverError: Error | undefined): RerunInStatementFailed {
  if (driverError === undefined) {
    throw new TypeError("rerunTaskIn: a statement failure comes from a driver failure, which carries the driver error");
  }

  return { kind: "statementFailed", ...coded(fields, RerunInErrorCode.STATEMENT_FAILED), database, sqlState, driverError };
}

/** The public refusal of a record: the same fields, each id as a `TaskId`. Pure. */
export function rerunRefused(record: RerunRefusedRecord): RerunRefused {
  const sourceTaskId = taskIdFromCore(record.sourceTaskId, "rerunTaskIn");

  switch (record.kind) {
    case "sourceLive":
      return Object.freeze({ kind: record.kind, sourceTaskId });
    case "sourceAbsent":
      return Object.freeze({ kind: record.kind, sourceTaskId, reason: record.reason });
    case "sourceCorrupt":
      return Object.freeze({ kind: record.kind, sourceTaskId, detail: record.detail });
    case "notEligible":
      return Object.freeze({ kind: record.kind, sourceTaskId, reason: record.reason });
    case "inputUnavailable":
      return Object.freeze({ kind: record.kind, sourceTaskId, disposition: record.disposition });
    case "inputCorrupt":
      return Object.freeze({ kind: record.kind, sourceTaskId, detail: record.detail });
    case "keyConflict":
      return Object.freeze({ kind: record.kind, sourceTaskId, ownerTaskId: taskIdFromCore(record.ownerTaskId, "rerunTaskIn") });
    case "retentionClassNotRegistered":
      return Object.freeze({ kind: record.kind, sourceTaskId, classKey: record.classKey });
    default:
      return unreachable(record, "rerun refusal");
  }
}

/** The public applied answer of a record: the same fields, each id as a `TaskId`. Pure. */
export function rerunApplied(record: RerunAppliedRecord): RerunApplied {
  const id = (text: string) => taskIdFromCore(text, "commandResult");

  switch (record.kind) {
    case "enqueued":
      return Object.freeze({
        kind: "enqueued",
        newTaskId: id(record.newTaskId),
        sourceTaskId: id(record.sourceTaskId),
        rerunRootTaskId: id(record.rerunRootTaskId),
      });
    case "keyReplayed":
      return Object.freeze({ kind: "keyReplay", existingTaskId: id(record.existingTaskId) });
    default:
      return unreachable(record, "rerun applied answer");
  }
}
