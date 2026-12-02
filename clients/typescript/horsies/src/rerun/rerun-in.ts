// The rerun of a retained terminal task in a transaction that the caller owns (`app.rerunTaskIn`), a command of the
// `_in` family.
//
// 1. The checks that need no core call: the command and the policy pass their rules, the app database is declared.
// 2. The core's prepare: the app database as the rerunning handle declares it, the mint of the command id (the id of
//    the new task; a failed mint is the send's `VALIDATION_FAILED`), the installation id of the app's handle, the send instant, and the first statement
//    (`horsies_rerun_in_read`: the write fence, the installation check, the source read).
// 3. The first statement in the caller's transaction, run by the caller's driver.
// 4. The core's decision on its row: the second statement (the new task of an eligible source, or the recorded
//    refusal of the source), or the error that ends the rerun.
// 5. The second statement in the caller's transaction.
// 6. The core's answer of its row, or of a driver failure of either statement.
// 7. When an error is `RELEASE_LINE_NOT_YET_ADVANCED`, the app's handle reads the failure record of the advance once
//    (`rerunInLineRecord`). A recorded migration of the advance that failed for good gives
//    `RELEASE_LINE_MIGRATION_FAILED`; else the first error stands.
//
// Nothing commits here. The call returns `Queued` when the rerun is recorded and not refused. A refusal that the
// statements know returns at the call as `refused`, with the command id; the caller's transaction stays usable, and
// every refusal but an unregistered retention class is recorded, so `app.commandResult` reads it after the commit. The
// new task stores the carrier of the caller's active trace context; the call opens no span and never resends.
//
// In a seat isolate the rerun starts on a place of the relay (`SendInCore.startRerun`) and ends it in every outcome, so
// the operations after the first statement never meet a full relay: `seatRelayFull` comes only before any statement.

import type { CallerQueryFailure, CallerTransaction } from "../caller/caller.ts";
import type { CallerRowArg, CallerStatementRecord, RegisteredTaskCodesArg } from "../native/facades/rerun.ts";
import type { RerunInErrorRecord, RerunInValues } from "../native/sends/rerun-in.ts";
import type { RawCatalogError, TraceArgument } from "../native/values/records.ts";
import type { TaskSendValidationFailed } from "../_catalog/task_send_errors.ts";
import { sendErrorOfRaw } from "../send/errors.ts";
import { type AppDatabases, lookupAppDatabase } from "../send-in/app-databases.ts";
import { rerunCommandId } from "../send-in/command-id.ts";
import type { RerunInOperations, RerunInRequest, SendInCore } from "../send-in/core.ts";
import { queryOne, stateDetail, stateReason } from "../send-in/send-in.ts";
import type { AppTransaction, Queued } from "../send-in/types.ts";
import { err, ok, type Result } from "../wire/result.ts";
import { unreachable } from "../wire/unreachable.ts";
import { callerRowArg } from "./convert.ts";
import { parseRerunRequest } from "./parse.ts";
import {
  rerunAppDatabaseNotDeclared,
  type RerunInError,
  rerunInErrorOf,
  rerunRowRefused,
  rerunTransactionNotUsable,
} from "./rerun-in-errors.ts";
import type { RerunApplied, RerunCommand, RerunEnqueuePolicy, RerunRefused } from "./types.ts";

/** What a rerun in the caller's transaction reads from its app. */
export interface RerunInContext {
  /** The app databases that the app declares. */
  readonly appDatabases: AppDatabases;
  /** The core operations of the commands in the caller's transaction in this thread. */
  readonly core: SendInCore;
  /** The trace carrier of the caller's active context, which the new task stores. */
  readonly activeCarrier: () => TraceArgument;
  /** The declared custom codes of the app's listed tasks: the core checks the stored retry list of the source. */
  readonly registeredCodes: () => RegisteredTaskCodesArg;
}

/** The answer of a rerun in the caller's transaction. */
export type RerunInOutcome = Result<Queued<RerunApplied, RerunRefused>, RerunInError>;

/** The values of one rerun that do not come from the core. */
type CallValues = {
  readonly request: RerunInRequest;
  readonly trace: TraceArgument;
  readonly codes: RegisteredTaskCodesArg;
};

/**
 * One rerun of `command` with `policy` in `transaction`. Effects: up to two statements in the caller's transaction;
 * the schema install of the app's handle once, on the handle's own connections.
 */
export async function rerunTaskIn(
  context: RerunInContext,
  transaction: AppTransaction,
  command: RerunCommand,
  policy: RerunEnqueuePolicy,
): Promise<RerunInOutcome> {
  const request = parseRerunRequest(command, policy);

  if (!request.ok) {
    return err(request.error);
  }

  const database = lookupAppDatabase(context.appDatabases, transaction.database);

  if (database.kind === "notDeclared") {
    return err(rerunAppDatabaseNotDeclared(transaction.database, database.declared));
  }

  const call: CallValues = {
    request: { command: request.value.command, policy: request.value.policy, database: transaction.database },
    trace: context.activeCarrier(),
    codes: context.registeredCodes(),
  };

  const rerun = await startedRerun(context.core, transaction.transaction, call);

  return rerun.ok ? ok(Object.freeze({ commandId: rerunCommandId(rerun.value) })) : rerun;
}

/**
 * One rerun on a started rerun of the core: the command id text that the core answered, or the rerun error. The
 * started rerun ends in every outcome, a throw too.
 */
async function startedRerun(
  core: SendInCore,
  transaction: CallerTransaction,
  call: CallValues,
): Promise<Result<string, RerunInError>> {
  const started = core.startRerun();

  switch (started.kind) {
    case "started":
      try {
        return await rerunPrepared(started.rerun, transaction, call);
      } finally {
        started.rerun.end();
      }

    case "seatRelayFull":
      return err(started.error);
    default:
      return unreachable(started, "rerun-in start");
  }
}

/** The prepare of the rerun, then its statements: the command id text that the core answered, or the rerun error. */
async function rerunPrepared(
  rerun: RerunInOperations,
  transaction: CallerTransaction,
  call: CallValues,
): Promise<Result<string, RerunInError>> {
  const prepared = await rerun.prepare(call.request);

  switch (prepared.kind) {
    case "prepared": {
      const values: RerunInValues = {
        command: call.request.command,
        policy: call.request.policy,
        trace: call.trace,
        codes: call.codes,
        facts: prepared.facts,
        database: call.request.database,
      };

      return sameCommand(await runRead(rerun, transaction, values, prepared.statement), prepared.facts.commandId);
    }

    case "refused":
      return err(mintRefused(prepared.error));
    case "failed":
      return err(rerunInErrorOf(prepared.error, undefined));
    case "seatRelayFull":
      return err(prepared.error);
    default:
      return unreachable(prepared, "rerun-in prepare");
  }
}

/**
 * The error of a command id that the core could not mint: the class `VALIDATION_FAILED` of the task send catalog, as a
 * send gives it. The core gives no other class here: another is a defect of the package, `TypeError`. Pure.
 */
function mintRefused(raw: RawCatalogError): TaskSendValidationFailed {
  const error = sendErrorOfRaw(raw);

  if (error.kind !== "validationFailed") {
    throw new TypeError(`rerunTaskIn: the prepare refused with ${error.code}, not VALIDATION_FAILED`);
  }

  return error;
}

/**
 * `outcome`, whose command id is the minted command `commandId`: an answer that names another command is a defect of
 * the core or of the package, `TypeError`.
 */
function sameCommand(outcome: Result<string, RerunInError>, commandId: string): Result<string, RerunInError> {
  if (outcome.ok) {
    sameCommandText(outcome.value, commandId);

    return outcome;
  }

  if (outcome.error.kind === "refused") {
    sameCommandText(outcome.error.commandId.text, commandId);
  }

  return outcome;
}

/** The command id `answered` of the core's answer is the minted command `commandId`: another id is a defect. */
function sameCommandText(answered: string, commandId: string): void {
  if (answered !== commandId) {
    throw new TypeError(`rerunTaskIn: the core answered the command ${answered}, not the minted command ${commandId}`);
  }
}

/** Run the first statement in `transaction` and give the core's decision on its row. */
async function runRead(
  rerun: RerunInOperations,
  transaction: CallerTransaction,
  values: RerunInValues,
  statement: CallerStatementRecord,
): Promise<Result<string, RerunInError>> {
  const row = await queryOne(transaction, statement);

  if (!row.ok) {
    return err(await failureOf(rerun, values.database, row.error));
  }

  const readRow = callerRowArg(row.value);
  const decision = await rerun.decide({ values, readRow });

  switch (decision.kind) {
    case "write":
      return runWrite(rerun, transaction, { values, readRow }, decision.statement);
    case "failed":
      return err(await errorWithLineRecord(rerun, decision.error, undefined));
    default:
      return unreachable(decision, "rerun-in decision");
  }
}

/** Run the second statement in `transaction` and give the core's answer of its row. */
async function runWrite(
  rerun: RerunInOperations,
  transaction: CallerTransaction,
  read: { readonly values: RerunInValues; readonly readRow: CallerRowArg },
  statement: CallerStatementRecord,
): Promise<Result<string, RerunInError>> {
  const row = await queryOne(transaction, statement);

  if (!row.ok) {
    return err(await failureOf(rerun, read.values.database, row.error));
  }

  const answer = await rerun.answer({ ...read, writeRow: callerRowArg(row.value) });

  switch (answer.kind) {
    case "queued":
      return ok(answer.commandId);
    case "failed":
      return err(await errorWithLineRecord(rerun, answer.error, undefined));
    default:
      return unreachable(answer, "rerun-in answer");
  }
}

/**
 * The rerun error of `record`. A `releaseLineNotYetAdvanced` record reads the failure record of the advance once: a
 * recorded failed migration gives `RELEASE_LINE_MIGRATION_FAILED`, else the error of `record` stands. Every other
 * record gives its error with no read. Effects: at most one read on the app's handle.
 */
async function errorWithLineRecord(
  rerun: RerunInOperations,
  record: RerunInErrorRecord,
  driverError: Error | undefined,
): Promise<RerunInError> {
  if (record.error.kind !== "releaseLineNotYetAdvanced") {
    return rerunInErrorOf(record, driverError);
  }

  const line = await rerun.lineRecord(record.error.stored);

  switch (line.kind) {
    case "refusalStands":
      return rerunInErrorOf(record, driverError);
    case "failed":
      return rerunInErrorOf(line.error, driverError);
    default:
      return unreachable(line, "rerun-in line record");
  }
}

/** The rerun error of a statement that gave no row. A driver failure goes to the core's classification. */
async function failureOf(rerun: RerunInOperations, database: string, failure: CallerQueryFailure): Promise<RerunInError> {
  switch (failure.kind) {
    case "driverFailed": {
      const failed = await rerun.failure(database, failure.sqlState);

      return errorWithLineRecord(rerun, failed.error, failure.driverError);
    }

    case "noOpenTransaction":
      return rerunTransactionNotUsable(database, stateReason(failure.state), stateDetail(failure.state));
    case "resultNotText":
      return rerunTransactionNotUsable(
        database,
        "RESULT_NOT_TEXT",
        `the driver gave the column ${failure.column} in ${failure.format} format; the rerun reads text format (a pg client with binary: true gives binary format); the statement ran: roll back`,
      );
    case "rowRefused":
      return rerunRowRefused(database, failure.detail);
    default:
      return unreachable(failure, "caller query failure");
  }
}
