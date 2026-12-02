// The functions of the addon for a send in a transaction that the caller owns and for the read of a command's answer,
// their records, and the wrappers through the call wrapper. Hand-kept declarations of
// `bridge/src/sends/send_in.rs`.
//
// - `prepareSendIn`: the app database as the sending handle declares it, the core's checks of the send, the installation id of the app's handle (the handle installs the
//   schema once by its schema mode, as for a send), and the statement. Starts the core of the process at the first call.
// - `sendInAnswer`: the answer of the statement's row, from the same request, trace and installation id. Does no I/O.
// - `sendInFailure`: the error of a driver failure of the statement by its SQLSTATE; a missing function or table reads
//   the stored release line on the app's handle.
// - `sendInRecheck`: after the statement found another installation id, the handle's second read of its own database's
//   id. On a reset it gives the statement of the same send on the id that the handle keeps now.
// - `sendInLineRecord`: after the statement was refused as `RELEASE_LINE_NOT_YET_ADVANCED`, the read of the failure
//   record of the advance. Reads only.
// - `commandResult`: the answer of a task send by its command id. Reads only.
// - `checkAppDatabases`: the core's rule of the app database names of an app config. Pure: starts nothing.

import { requireAddon } from "../call/addon.ts";
import type { NativeEnvelope } from "../call/envelope.ts";
import { nativeValue, nativeValueAsync } from "../call/envelope.ts";
import type { CallerRowArg, CallerStatementRecord } from "../facades/rerun.ts";
import type { CoreHandle } from "../handle/core-handle.ts";
import type { NativeCoreHandle } from "../handle/addon.ts";
import type { CauseRecord, RawCatalogError, TraceArgument } from "../values/records.ts";
import type { CoreRefusal, EnqueueRequest } from "./addon.ts";
import type {
  CallerTransactionAfter,
  CommandReadErrorCode,
  SendInRetry,
  TaskSendInErrorCode,
} from "../../_catalog/send_in.ts";

/** What the caller's transaction is after a send in it failed: the generated catalog. */
export type TransactionAfterName = CallerTransactionAfter;

/** Whether a failed send can succeed when it is tried again: the generated catalog. */
export type SendInRetryName = SendInRetry;

/** The code of the class of a failed send in the caller's transaction: the generated catalog. */
export type TaskSendInErrorCodeName = TaskSendInErrorCode;

/** The code of the class of a failed read of a command's answer: the generated catalog. */
export type CommandReadErrorCodeName = CommandReadErrorCode;

/** A stored release line stage. */
export type ReleaseLineStageRecord =
  | { readonly kind: "notSettled" }
  | { readonly kind: "settled"; readonly line: number }
  | { readonly kind: "advanceRequested"; readonly from: number; readonly to: number }
  | { readonly kind: "migrating"; readonly from: number; readonly to: number };

/** How the send learned that the database moved past this build's line. */
export type LineAdvanceSeenRecord =
  | { readonly kind: "fenceAnswered" }
  | { readonly kind: "missingFunction"; readonly sqlState: string };

/** The installation that the statement found. */
export type FoundInstallationRecord =
  | { readonly kind: "recorded"; readonly installationId: string }
  | { readonly kind: "notRecorded" };

/** The SQLSTATE of a driver error. */
export type SqlStateRecord =
  | { readonly kind: "database"; readonly code: string }
  | { readonly kind: "databaseCodeAbsent" }
  | { readonly kind: "databaseCodeMalformed" }
  | { readonly kind: "connectionLost" }
  | { readonly kind: "notADatabaseError" };

/** The refused answer of a task send. */
export type TaskSendRefusedRecord =
  | { readonly kind: "taskKeyConflict"; readonly holderTaskId: string }
  | { readonly kind: "taskRetentionClassNotRegistered"; readonly classKey: string };

/** The applied answer of a task send. */
export type TaskSendAppliedRecord =
  | { readonly kind: "taskEnqueued"; readonly taskId: string }
  | { readonly kind: "taskKeyReplayed"; readonly taskId: string };

/** The facts of a send error that the core decides, from the statement on. */
export type SendInErrorDetail =
  | { readonly kind: "appDatabaseNotDeclared"; readonly database: string; readonly declared: string[] }
  | { readonly kind: "handleConnectFailed"; readonly cause: CauseRecord }
  | {
      readonly kind: "releaseLineNewer";
      readonly stored: ReleaseLineStageRecord;
      readonly ownLine: number;
      readonly seen: LineAdvanceSeenRecord;
    }
  | {
      readonly kind: "releaseLineSuperseded";
      readonly ownLine: number;
      readonly toLine: number;
      readonly seen: LineAdvanceSeenRecord;
    }
  | { readonly kind: "releaseLineNotYetAdvanced"; readonly stored: ReleaseLineStageRecord; readonly ownLine: number }
  /** The stored line records a migration of the advance that failed for good. `failedAt` is the core's text of a UTC instant. */
  | {
      readonly kind: "releaseLineMigrationFailed";
      readonly fromLine: number;
      readonly toLine: number;
      readonly ownLine: number;
      readonly version: bigint;
      readonly sqlstate: string;
      readonly failure: string;
      readonly failedAt: string;
    }
  | {
      readonly kind: "transactionOnOtherDatabase";
      readonly database: string;
      readonly expectedInstallationId: string;
      readonly found: FoundInstallationRecord;
    }
  /** The statement refused the command `commandId`, the canonical text of the core's id of the refused command. */
  | { readonly kind: "refused"; readonly commandId: string; readonly refusal: TaskSendRefusedRecord }
  | { readonly kind: "horsiesSchemaMissing"; readonly database: string; readonly sqlState: string }
  | { readonly kind: "releaseLineNotRead"; readonly database: string; readonly sqlState: string; readonly cause: CauseRecord }
  | { readonly kind: "statementFailed"; readonly database: string; readonly sqlState: SqlStateRecord }
  | { readonly kind: "rowRefused"; readonly database: string; readonly detail: string };

/**
 * One send error that the core decides: the code of its class, its text, the caller's transaction after it, its retry
 * rule, its facts.
 */
export interface SendInErrorRecord {
  readonly code: TaskSendInErrorCodeName;
  readonly message: string;
  readonly transactionAfter: TransactionAfterName;
  readonly retry: SendInRetryName;
  readonly error: SendInErrorDetail;
}

/** What the prepare of a send gives. */
export type SendInPreparation =
  | { readonly kind: "prepared"; readonly statement: CallerStatementRecord; readonly installationId: string }
  | { readonly kind: "refused"; readonly error: RawCatalogError }
  | { readonly kind: "failed"; readonly error: SendInErrorRecord };

/** The answer of the statement's row. */
export type SendInAnswerRecord =
  | { readonly kind: "queued"; readonly commandId: string }
  | { readonly kind: "failed"; readonly error: SendInErrorRecord };

/** What the app's handle answers after the statement found another installation id. */
export type SendInRecheckRecord =
  /** The handle's database holds the found id: run `statement` once more in the caller's transaction. */
  | { readonly kind: "sendAgain"; readonly statement: CallerStatementRecord; readonly installationId: string }
  /** The handle's database does not hold the found id: the refusal of the first statement stands. */
  | { readonly kind: "refusalStands" }
  /** The second read of the handle's id failed (`HANDLE_CONNECT_FAILED`); the first statement wrote nothing. */
  | { readonly kind: "failed"; readonly error: SendInErrorRecord };

/** What the failure record of the advance adds to a refusal as `RELEASE_LINE_NOT_YET_ADVANCED`. */
export type SendInLineRecord =
  /** No failed migration is recorded, or the read failed: the refusal as `RELEASE_LINE_NOT_YET_ADVANCED` stands. */
  | { readonly kind: "refusalStands" }
  /** The stored line records a migration of the advance that failed for good (`RELEASE_LINE_MIGRATION_FAILED`). */
  | { readonly kind: "failed"; readonly error: SendInErrorRecord };

/** The answer of a command, as the database records it. */
export type CommandResultRecord =
  | { readonly kind: "commandApplied"; readonly answer: TaskSendAppliedRecord }
  | { readonly kind: "commandRefused"; readonly refusal: TaskSendRefusedRecord }
  | { readonly kind: "commandPending" }
  | { readonly kind: "commandNotRecorded" };

/** Why the answer of a command could not be read. */
export type CommandReadErrorDetail =
  | { readonly kind: "handleConnectFailed"; readonly cause: CauseRecord }
  | { readonly kind: "readFailed"; readonly cause: CauseRecord }
  | { readonly kind: "answerUnreadable"; readonly commandId: string; readonly detail: string };

/** The read of one command's answer. */
export type CommandRead =
  | { readonly kind: "read"; readonly result: CommandResultRecord }
  | {
      readonly kind: "failed";
      readonly code: CommandReadErrorCodeName;
      readonly message: string;
      /** The core's `CommandReadError::retry`: `WHEN_CAUSE_CLEARS` or `NEVER`. */
      readonly retry: SendInRetryName;
      readonly error: CommandReadErrorDetail;
    };

/** The core's check of the app database names of an app config. */
export type AppDatabasesCheck =
  | { readonly kind: "accepted" }
  /** The refusal with the core's code of the rule (`CONFIG_INVALID_APP_DATABASES`). */
  | { readonly kind: "refused"; readonly refusal: CoreRefusal };

/** The send-in functions of the addon. */
export interface SendInAddon {
  prepareSendIn(
    handle: NativeCoreHandle,
    request: EnqueueRequest,
    trace: TraceArgument,
    database: string,
  ): Promise<NativeEnvelope<SendInPreparation>>;
  sendInAnswer(
    handle: NativeCoreHandle,
    request: EnqueueRequest,
    trace: TraceArgument,
    installationId: string,
    database: string,
    row: CallerRowArg,
  ): NativeEnvelope<SendInAnswerRecord>;
  sendInFailure(handle: NativeCoreHandle, database: string, sqlState: SqlStateRecord): Promise<NativeEnvelope<SendInErrorRecord>>;
  sendInRecheck(
    handle: NativeCoreHandle,
    request: EnqueueRequest,
    trace: TraceArgument,
    found: FoundInstallationRecord,
    database: string,
  ): Promise<NativeEnvelope<SendInRecheckRecord>>;
  sendInLineRecord(handle: NativeCoreHandle, stored: ReleaseLineStageRecord): Promise<NativeEnvelope<SendInLineRecord>>;
  commandResult(handle: NativeCoreHandle, commandId: string): Promise<NativeEnvelope<CommandRead>>;
  checkAppDatabases(names: string[]): NativeEnvelope<AppDatabasesCheck>;
}

/** The send-in functions of the loaded addon. */
export function sendInAddon(): SendInAddon {
  // SAFETY: the addon registers these functions with these signatures; the declaration test of this area compares this
  // interface with the declarations that the native build writes.
  return requireAddon() as SendInAddon;
}

/**
 * The prepare of one send in the caller's transaction on the app database `database` of `handle`: the handle that
 * sends checks the name a second time. Writes: the schema install of the handle under `MIGRATE_AND_VALIDATE`, on the
 * handle's own connections.
 */
export async function prepareSendIn(
  handle: CoreHandle,
  request: EnqueueRequest,
  trace: TraceArgument,
  database: string,
): Promise<SendInPreparation> {
  return nativeValueAsync("prepareSendIn", () => sendInAddon().prepareSendIn(handle.native, request, trace, database));
}

/** The answer of the statement's row, from the same request, trace and installation id. Pure. */
export function sendInAnswer(
  handle: CoreHandle,
  request: EnqueueRequest,
  trace: TraceArgument,
  installationId: string,
  database: string,
  row: CallerRowArg,
): SendInAnswerRecord {
  return nativeValue("sendInAnswer", () =>
    sendInAddon().sendInAnswer(handle.native, request, trace, installationId, database, row),
  );
}

/** The error of a driver failure of the statement. A missing function or table reads the stored line. */
export async function sendInFailure(handle: CoreHandle, database: string, sqlState: SqlStateRecord): Promise<SendInErrorRecord> {
  return nativeValueAsync("sendInFailure", () => sendInAddon().sendInFailure(handle.native, database, sqlState));
}

/**
 * The recheck of the installation id of the app's handle, after the statement of `request` found `found`. Reads the
 * handle's own database once. When it holds `found`, the handle keeps it from now on.
 */
export async function sendInRecheck(
  handle: CoreHandle,
  request: EnqueueRequest,
  trace: TraceArgument,
  found: FoundInstallationRecord,
  database: string,
): Promise<SendInRecheckRecord> {
  return nativeValueAsync("sendInRecheck", () => sendInAddon().sendInRecheck(handle.native, request, trace, found, database));
}

/**
 * The failure record of the advance, after the statement was refused as `RELEASE_LINE_NOT_YET_ADVANCED` at the stage
 * `stored`. Reads the app's handle once, only when `stored` migrates from a line below this build's line. Reads only.
 */
export async function sendInLineRecord(handle: CoreHandle, stored: ReleaseLineStageRecord): Promise<SendInLineRecord> {
  return nativeValueAsync("sendInLineRecord", () => sendInAddon().sendInLineRecord(handle.native, stored));
}

/** The answer of the task send `commandId`. Reads only. */
export async function commandResult(handle: CoreHandle, commandId: string): Promise<CommandRead> {
  return nativeValueAsync("commandResult", () => sendInAddon().commandResult(handle.native, commandId));
}

/** The core's check of the app database names `names`, in the order of the config. Pure: starts nothing. */
export function checkAppDatabases(names: readonly string[]): AppDatabasesCheck {
  return nativeValue("checkAppDatabases", () => sendInAddon().checkAppDatabases([...names]));
}
