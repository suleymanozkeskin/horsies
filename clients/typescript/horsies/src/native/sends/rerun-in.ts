// The functions of the addon for a rerun in a transaction that the caller owns and for the read of a rerun command's
// answer, their records, and the wrappers through the call wrapper. Hand-kept declarations of
// `bridge/src/sends/rerun_in.rs`.
//
// - `prepareRerunIn`: the app database as the handle declares it, the mint of the command id (the id of the new task; a
//   failed mint is the send's `VALIDATION_FAILED`),
//   the installation id of the app's handle (the handle installs the schema once by its schema mode), the send instant,
//   and the first statement. Starts the core of the process at the first call.
// - `decideRerunIn`: the second statement, decided from the row of the first, or the error that ends the rerun. Does
//   no I/O.
// - `rerunInAnswer`: the answer of the row of the second statement. Does no I/O.
// - `rerunInFailure`: the error of a driver failure of either statement by its SQLSTATE; a missing function or table
//   reads the stored release line on the app's handle.
// - `rerunInLineRecord`: after a statement was refused as `RELEASE_LINE_NOT_YET_ADVANCED`, the read of the failure
//   record of the advance. Reads only.
// - `rerunCommandResult`: the answer of a rerun command by its command id. Reads only.
//
// `decideRerunIn` and `rerunInAnswer` take the same values as the prepare and its facts each time, and build the
// statements again: no call holds state for the next, so a seat isolate relays each one as plain data.

import type { InputDisposition, RerunInErrorCode } from "../../_catalog/send_in.ts";
import { requireAddon } from "../call/addon.ts";
import type { NativeEnvelope } from "../call/envelope.ts";
import { nativeValue, nativeValueAsync } from "../call/envelope.ts";
import type {
  AbsenceReasonName,
  CallerRowArg,
  CallerStatementRecord,
  NotEligibleName,
  RegisteredTaskCodesArg,
  RerunCommandArg,
  RerunPolicyArg,
  StoredFamilyRecord,
} from "../facades/rerun.ts";
import type { CoreHandle } from "../handle/core-handle.ts";
import type { NativeCoreHandle } from "../handle/addon.ts";
import type { CauseRecord, RawCatalogError, TraceArgument } from "../values/records.ts";
import type {
  CommandReadErrorCodeName,
  CommandReadErrorDetail,
  FoundInstallationRecord,
  LineAdvanceSeenRecord,
  ReleaseLineStageRecord,
  SendInRetryName,
  SqlStateRecord,
  TransactionAfterName,
} from "./send-in.ts";

/** The code of the class of a failed rerun in the caller's transaction: the generated catalog. */
export type RerunInErrorCodeName = RerunInErrorCode;

/**
 * The facts of one rerun that the prepare fixed: the command id (the id of the new task, canonical UUIDv7 text), the
 * installation id of the app's handle, and the send instant of the new task in epoch microseconds.
 */
export interface RerunInFacts {
  readonly commandId: string;
  readonly installationId: string;
  readonly sentAtMicros: bigint;
}

/**
 * The refused answer of a rerun, with its source task. Task ids are lower-case hyphenated text; a `detail` is the core's
 * bounded text (`RefusalDetail`).
 */
export type RerunRefusedRecord =
  | { readonly kind: "sourceLive"; readonly sourceTaskId: string }
  | { readonly kind: "sourceAbsent"; readonly sourceTaskId: string; readonly reason: AbsenceReasonName }
  | { readonly kind: "sourceCorrupt"; readonly sourceTaskId: string; readonly detail: string }
  | { readonly kind: "notEligible"; readonly sourceTaskId: string; readonly reason: NotEligibleName }
  | { readonly kind: "inputUnavailable"; readonly sourceTaskId: string; readonly disposition: InputDisposition }
  | { readonly kind: "inputCorrupt"; readonly sourceTaskId: string; readonly detail: string }
  | { readonly kind: "keyConflict"; readonly sourceTaskId: string; readonly ownerTaskId: string }
  | { readonly kind: "retentionClassNotRegistered"; readonly sourceTaskId: string; readonly classKey: string };

/** The applied answer of a rerun. */
export type RerunAppliedRecord =
  | { readonly kind: "enqueued"; readonly newTaskId: string; readonly sourceTaskId: string; readonly rerunRootTaskId: string }
  | { readonly kind: "keyReplayed"; readonly existingTaskId: string };

/** The facts of a rerun error that the core decides, from the prepare on. */
export type RerunInErrorDetail =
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
  /** The statements refused the command `commandId`, the canonical text of the id of the new task. */
  | { readonly kind: "refused"; readonly commandId: string; readonly refusal: RerunRefusedRecord }
  | { readonly kind: "clientFamilyMismatch"; readonly stored: StoredFamilyRecord }
  | { readonly kind: "unknownStoredFamily"; readonly stored: string }
  | { readonly kind: "idempotencyKeyRefused" }
  | { readonly kind: "retryCodeNotDeclared"; readonly taskName: string; readonly retryCode: string }
  | { readonly kind: "taskNotRegistered"; readonly taskName: string }
  | { readonly kind: "horsiesSchemaMissing"; readonly database: string; readonly sqlState: string }
  | { readonly kind: "releaseLineNotRead"; readonly database: string; readonly sqlState: string; readonly cause: CauseRecord }
  | { readonly kind: "statementFailed"; readonly database: string; readonly sqlState: SqlStateRecord }
  | { readonly kind: "rowRefused"; readonly database: string; readonly detail: string };

/** One rerun error that the core decides: the code of its class, its text, the transaction after it, its retry rule. */
export interface RerunInErrorRecord {
  readonly code: RerunInErrorCodeName;
  readonly message: string;
  readonly transactionAfter: TransactionAfterName;
  readonly retry: SendInRetryName;
  readonly error: RerunInErrorDetail;
}

/** What the prepare of a rerun gives. */
export type RerunInPreparation =
  | { readonly kind: "prepared"; readonly statement: CallerStatementRecord; readonly facts: RerunInFacts }
  /** The command id could not be minted: the class `VALIDATION_FAILED` of the task send catalog. */
  | { readonly kind: "refused"; readonly error: RawCatalogError }
  | { readonly kind: "failed"; readonly error: RerunInErrorRecord };

/** What the row of the first statement decides. */
export type RerunInDecision =
  | { readonly kind: "write"; readonly statement: CallerStatementRecord }
  | { readonly kind: "failed"; readonly error: RerunInErrorRecord };

/** The answer of the row of the second statement. */
export type RerunInAnswerRecord =
  | { readonly kind: "queued"; readonly commandId: string }
  | { readonly kind: "failed"; readonly error: RerunInErrorRecord };

/** What the failure record of the advance adds to a refusal as `RELEASE_LINE_NOT_YET_ADVANCED`. */
export type RerunInLineRecord =
  /** No failed migration is recorded, or the read failed: the refusal as `RELEASE_LINE_NOT_YET_ADVANCED` stands. */
  | { readonly kind: "refusalStands" }
  /** The stored line records a migration of the advance that failed for good (`RELEASE_LINE_MIGRATION_FAILED`). */
  | { readonly kind: "failed"; readonly error: RerunInErrorRecord };

/** The answer of a rerun command, as the database records it. */
export type RerunCommandResultRecord =
  | { readonly kind: "commandApplied"; readonly answer: RerunAppliedRecord }
  | { readonly kind: "commandRefused"; readonly refusal: RerunRefusedRecord }
  | { readonly kind: "commandPending" }
  | { readonly kind: "commandNotRecorded" };

/** The read of one rerun command's answer. */
export type RerunCommandRead =
  | { readonly kind: "read"; readonly result: RerunCommandResultRecord }
  | {
      readonly kind: "failed";
      readonly code: CommandReadErrorCodeName;
      readonly message: string;
      /** The core's `CommandReadError::retry`: `WHEN_CAUSE_CLEARS` or `NEVER`. */
      readonly retry: SendInRetryName;
      readonly error: CommandReadErrorDetail;
    };

/** The rerun-in functions of the addon. */
export interface RerunInAddon {
  prepareRerunIn(
    handle: NativeCoreHandle,
    command: RerunCommandArg,
    policy: RerunPolicyArg,
    database: string,
  ): Promise<NativeEnvelope<RerunInPreparation>>;
  decideRerunIn(
    command: RerunCommandArg,
    policy: RerunPolicyArg,
    trace: TraceArgument,
    codes: RegisteredTaskCodesArg,
    facts: RerunInFacts,
    database: string,
    readRow: CallerRowArg,
  ): NativeEnvelope<RerunInDecision>;
  rerunInAnswer(
    command: RerunCommandArg,
    policy: RerunPolicyArg,
    trace: TraceArgument,
    codes: RegisteredTaskCodesArg,
    facts: RerunInFacts,
    database: string,
    readRow: CallerRowArg,
    writeRow: CallerRowArg,
  ): NativeEnvelope<RerunInAnswerRecord>;
  rerunInFailure(handle: NativeCoreHandle, database: string, sqlState: SqlStateRecord): Promise<NativeEnvelope<RerunInErrorRecord>>;
  rerunInLineRecord(handle: NativeCoreHandle, stored: ReleaseLineStageRecord): Promise<NativeEnvelope<RerunInLineRecord>>;
  rerunCommandResult(handle: NativeCoreHandle, commandId: string): Promise<NativeEnvelope<RerunCommandRead>>;
}

/** The rerun-in functions of the loaded addon. */
export function rerunInAddon(): RerunInAddon {
  // SAFETY: the addon registers these functions with these signatures; the declaration test of this area compares this
  // interface with the declarations that the native build writes.
  return requireAddon() as RerunInAddon;
}

/** The values of one rerun that each call after the prepare takes again. */
export interface RerunInValues {
  readonly command: RerunCommandArg;
  readonly policy: RerunPolicyArg;
  readonly trace: TraceArgument;
  readonly codes: RegisteredTaskCodesArg;
  readonly facts: RerunInFacts;
  readonly database: string;
}

/**
 * The prepare of one rerun on the app database `database` of `handle`. Writes: the schema install of the handle under
 * `MIGRATE_AND_VALIDATE`, on the handle's own connections.
 */
export async function prepareRerunIn(
  handle: CoreHandle,
  command: RerunCommandArg,
  policy: RerunPolicyArg,
  database: string,
): Promise<RerunInPreparation> {
  return nativeValueAsync("prepareRerunIn", () => rerunInAddon().prepareRerunIn(handle.native, command, policy, database));
}

/** The second statement of the rerun of `values`, decided from `readRow`. Pure. */
export function decideRerunIn(values: RerunInValues, readRow: CallerRowArg): RerunInDecision {
  return nativeValue("decideRerunIn", () =>
    rerunInAddon().decideRerunIn(values.command, values.policy, values.trace, values.codes, values.facts, values.database, readRow),
  );
}

/** The answer of `writeRow`, the row of the second statement that `readRow` decided. Pure. */
export function rerunInAnswer(values: RerunInValues, readRow: CallerRowArg, writeRow: CallerRowArg): RerunInAnswerRecord {
  return nativeValue("rerunInAnswer", () =>
    rerunInAddon().rerunInAnswer(
      values.command,
      values.policy,
      values.trace,
      values.codes,
      values.facts,
      values.database,
      readRow,
      writeRow,
    ),
  );
}

/** The error of a driver failure of a statement of a rerun. A missing function or table reads the stored line. */
export async function rerunInFailure(handle: CoreHandle, database: string, sqlState: SqlStateRecord): Promise<RerunInErrorRecord> {
  return nativeValueAsync("rerunInFailure", () => rerunInAddon().rerunInFailure(handle.native, database, sqlState));
}

/**
 * The failure record of the advance, after a statement of the rerun was refused as `RELEASE_LINE_NOT_YET_ADVANCED` at
 * the stage `stored`. Reads the app's handle once, only when `stored` migrates from a line below this build's line.
 */
export async function rerunInLineRecord(handle: CoreHandle, stored: ReleaseLineStageRecord): Promise<RerunInLineRecord> {
  return nativeValueAsync("rerunInLineRecord", () => rerunInAddon().rerunInLineRecord(handle.native, stored));
}

/** The answer of the rerun command `commandId`. Reads only. */
export async function rerunCommandResult(handle: CoreHandle, commandId: string): Promise<RerunCommandRead> {
  return nativeValueAsync("rerunCommandResult", () => rerunInAddon().rerunCommandResult(handle.native, commandId));
}
