// The send of a task in a transaction that the caller owns (`app.sendIn`), the read of a command's answer of either
// kind, a task send or a rerun (`app.commandResult`), and the typed command id of a stored text (`app.parseCommandId`).
//
// A send in the caller's transaction:
// 1. the checks of a plain send that need no connection: the contract is listed, sends are not suppressed, the app
//    database is declared, the options and the input pass their checks, the core prepares the facts (task id, options
//    text, retention, payload bound, priority);
// 2. the core's checks of the send and the installation id of the app's handle, and the statement (`prepareSendIn`);
// 3. one statement in the caller's transaction, run by the caller's driver; nothing commits here;
// 4. the core's answer of the row (`sendInAnswer`), or of the driver's failure (`sendInFailure`);
// 5. when the answer is `TRANSACTION_ON_OTHER_DATABASE`, the app's handle reads the id of its own database again
//    (`sendInRecheck`). When the handle's database holds the id that the statement found (an installation reset after
//    the handle read its id), the handle keeps that id and the call runs the same statement once more, on it, in the
//    same transaction; the answer of that second statement is final.
// 6. when an error is `RELEASE_LINE_NOT_YET_ADVANCED`, the app's handle reads the failure record of the advance once
//    (`sendInLineRecord`). A recorded migration of the advance that failed for good gives
//    `RELEASE_LINE_MIGRATION_FAILED`; else the first error stands.
//
// The call returns `Queued` when the command is recorded and not refused. A refusal that the statement knows (a key
// conflict, a retention class that is not registered) returns at the call as `refused`, with the core's id of the
// refused command; the caller's transaction stays usable. The new task stores the carrier of the caller's active trace
// context; the call opens no span. The call runs its statement a second time only after the handle's recheck found an
// installation reset; it never resends otherwise: a retry is the caller's retry of the whole transaction.
//
// In a seat isolate the send starts on a place of the relay (`SendInCore.start`) and ends it in every outcome, so the
// operations after the statement never meet a full relay: `seatRelayFull` comes only before the statement ran.

import type { TaskId } from "../contract/ids.ts";
import { taskIdFromCore } from "../contract/ids.ts";
import type { CallerConnectionState, CallerQueryFailure, CallerRow, CallerTransaction, SqlStateOf } from "../caller/caller.ts";
import { driverFailed, thrownSqlState } from "../caller/caller.ts";
import { contractRecord } from "../contract/definition.ts";
import type { CallerStatementRecord } from "../native/facades/rerun.ts";
import type { EnqueueRequest } from "../native/sends/addon.ts";
import type { CommandResultRecord, FoundInstallationRecord, SendInErrorRecord, SqlStateRecord } from "../native/sends/send-in.ts";
import type { RerunCommandResultRecord } from "../native/sends/rerun-in.ts";
import { rerunApplied, rerunRefused } from "../rerun/rerun-in-errors.ts";
import type { TraceArgument } from "../native/values/records.ts";
import type { CoreAccess } from "../app/core-access.ts";
import { type ReadForm, readFormOf, readFormOfCompiled, taskHandleOf } from "../read/handle.ts";
import { callerRowArg, callerStatement } from "../rerun/convert.ts";
import type { SendFailure } from "../send/errors.ts";
import type { TaskSendOptions } from "../send/options.ts";
import { notListed, preparedRequest, type SendContext, suppression } from "../send/send.ts";
import { sendErrorOfRaw } from "../send/errors.ts";
import { TaskSendInErrorCode } from "../_catalog/send_in.ts";
import { err, ok, type Result } from "../wire/result.ts";
import { unreachable } from "../wire/unreachable.ts";
import { type AppDatabases, lookupAppDatabase } from "./app-databases.ts";
import { type CommandIdInvalid, commandKindOf, parseTaskSendCommandId, taskSendCommandId } from "./command-id.ts";
import type { SendInCore, SendInOperations, SendInRow } from "./core.ts";
import {
  appDatabaseNotDeclared,
  type CommandReadError,
  commandReadErrorOf,
  sendInErrorOf,
  type TaskSendInError,
  taskSendRefused,
  transactionNotUsable,
  type TransactionNotUsableReason,
} from "./errors.ts";
import type { AppTransaction, CommandId, CommandResult, Queued, TaskSendApplied, TaskSendRefused } from "./types.ts";

/** What a send in the caller's transaction reads from its app. */
export interface SendInContext {
  /** The checks and the prepare of a plain send. */
  readonly send: SendContext;
  /** The app databases that the app declares. */
  readonly appDatabases: AppDatabases;
  /** The core operations of the send in this thread. */
  readonly core: SendInCore;
  /** The trace carrier of the caller's active context, which the new task stores. */
  readonly activeCarrier: () => TraceArgument;
}

/** The answer of a send in the caller's transaction. */
export type SendInOutcome<O, E extends string> = Result<Queued<TaskSendApplied<O, E>, TaskSendRefused>, TaskSendInError>;

/** One send of `input` to the task of `contract` in `transaction`. Effects: one statement in the caller's transaction. */
export async function sendTaskIn<O, E extends string>(
  context: SendInContext,
  transaction: AppTransaction,
  contract: object,
  input: object,
  options: TaskSendOptions,
): Promise<SendInOutcome<O, E>> {
  const taskName = contractRecord(contract).name;
  const listed = context.send.contracts.byContract(contract);

  if (listed.kind === "notListed") {
    return err(preparedRefusal(notListed(taskName)));
  }

  const suppressed = suppression(context.send);

  if (suppressed.kind === "suppressed") {
    return err(preparedRefusal(suppressed.error));
  }

  const database = lookupAppDatabase(context.appDatabases, transaction.database);

  if (database.kind === "notDeclared") {
    return err(appDatabaseNotDeclared(transaction.database, database.declared));
  }

  const request = await preparedRequest(context.send, listed.task, input, options);

  if (!request.ok) {
    return err(preparedRefusal(request.error));
  }

  const readForm = readFormOfCompiled(listed.task.compiled);
  const sent = await startedSend(context, transaction, request.value, readForm);

  if (!sent.ok) {
    return err(sent.error.kind === "refused" ? sameCommand(sent.error, request.value.taskId) : sent.error);
  }

  sameCommandText(sent.value, request.value.taskId);

  return ok(Object.freeze({ commandId: taskSendCommandId<O, E>(sent.value, readForm) }));
}

/** The refusal `refused`, whose command id the core gave: the sent command `taskId`, else a defect. Pure. */
function sameCommand<R extends { readonly commandId: { readonly text: string } }>(refused: R, taskId: string): R {
  sameCommandText(refused.commandId.text, taskId);

  return refused;
}

/** The command id `answered` of the core's answer is the sent command `taskId`: another id is a defect. */
function sameCommandText(answered: string, taskId: string): void {
  if (answered !== taskId) {
    throw new TypeError(`sendIn: the core answered the command ${answered}, not the sent command ${taskId}`);
  }
}

/**
 * One send of `request` in `transaction` on a started send of the core: the command id text that the core answered,
 * or the send error. The started send ends in every outcome, a throw too.
 */
async function startedSend(
  context: SendInContext,
  transaction: AppTransaction,
  request: EnqueueRequest,
  readForm: ReadForm,
): Promise<Result<string, TaskSendInError>> {
  const started = context.core.start();

  switch (started.kind) {
    case "started":
      try {
        return await sendPrepared(started.send, context.activeCarrier(), transaction, request, readForm);
      } finally {
        started.send.end();
      }

    case "seatRelayFull":
      return err(started.error);
    default:
      return unreachable(started, "send-in start");
  }
}

/** The request of one send in `transaction`: the command id text that the core answered, or the send error. */
async function sendPrepared(
  send: SendInOperations,
  trace: TraceArgument,
  transaction: AppTransaction,
  request: EnqueueRequest,
  readForm: ReadForm,
): Promise<Result<string, TaskSendInError>> {
  const prepared = await send.prepare(request, trace, transaction.database);

  switch (prepared.kind) {
    case "prepared":
      return runStatement(send, transaction, { request, trace, installationId: prepared.installationId, readForm }, prepared.statement);
    case "refused":
      return err(preparedRefusal(sendErrorOfRaw(prepared.error)));
    case "failed":
      return err(sendInErrorOf(prepared.error, undefined, readForm));
    case "seatRelayFull":
      return err(prepared.error);
    default:
      return unreachable(prepared, "send-in prepare");
  }
}

/** The facts that the answer of the statement's row is built from again, and the read form of the task. */
type PreparedStatement = {
  readonly request: EnqueueRequest;
  readonly trace: TraceArgument;
  readonly installationId: string;
  readonly readForm: ReadForm;
};

/** Run the statement in `transaction` and give the core's answer of its row or of its failure. */
async function runStatement(
  send: SendInOperations,
  transaction: AppTransaction,
  prepared: PreparedStatement,
  statement: CallerStatementRecord,
): Promise<Result<string, TaskSendInError>> {
  const row = await queryOne(transaction.transaction, statement);

  return row.ok
    ? answerOfRow(send, transaction, prepared, row.value)
    : failureOf(send, transaction.database, row.error, prepared.readForm);
}

/** The one row of `statement` from `transaction`. A throw of the transaction is the driver's failure. */
export async function queryOne(
  transaction: CallerTransaction,
  statement: CallerStatementRecord,
): Promise<Result<CallerRow, CallerQueryFailure>> {
  try {
    return await transaction.queryOne(callerStatement(statement));
  } catch (cause) {
    return err(driverFailed(cause, thrownSqlState));
  }
}

/** The core's answer of the row of the first statement. The answer `TRANSACTION_ON_OTHER_DATABASE` asks for a recheck. */
async function answerOfRow(
  send: SendInOperations,
  transaction: AppTransaction,
  prepared: PreparedStatement,
  row: CallerRow,
): Promise<Result<string, TaskSendInError>> {
  const answer = await send.answer(sendInRow(transaction.database, prepared, row));

  switch (answer.kind) {
    case "queued":
      return ok(answer.commandId);
    case "failed":
      return answer.error.error.kind === "transactionOnOtherDatabase"
        ? recheckedSend(send, transaction, prepared, answer.error, answer.error.error.found)
        : err(await errorWithLineRecord(send, answer.error, undefined, prepared.readForm));
    default:
      return unreachable(answer, "send-in answer");
  }
}

/** The facts that the core builds the answer of `row` from. Pure. */
function sendInRow(database: string, prepared: PreparedStatement, row: CallerRow): SendInRow {
  return {
    request: prepared.request,
    trace: prepared.trace,
    installationId: prepared.installationId,
    database,
    row: callerRowArg(row),
  };
}

/**
 * The send after the first statement found the installation `found` (the error `refusal`). The handle reads its own
 * database again: on a reset the same send runs once more; otherwise `refusal` stands. Effects: at most one more
 * statement in the caller's transaction.
 */
async function recheckedSend(
  send: SendInOperations,
  transaction: AppTransaction,
  prepared: PreparedStatement,
  refusal: SendInErrorRecord,
  found: FoundInstallationRecord,
): Promise<Result<string, TaskSendInError>> {
  const rechecked = await send.recheck({
    request: prepared.request,
    trace: prepared.trace,
    found,
    database: transaction.database,
  });

  switch (rechecked.kind) {
    case "sendAgain":
      return runSecondStatement(send, transaction, { ...prepared, installationId: rechecked.installationId }, rechecked.statement);
    case "refusalStands":
      return err(sendInErrorOf(refusal, undefined, prepared.readForm));
    case "failed":
      return err(sendInErrorOf(rechecked.error, undefined, prepared.readForm));
    default:
      return unreachable(rechecked, "send-in recheck");
  }
}

/** The same send on the installation that the handle keeps now. Its answer is final: no second recheck. */
async function runSecondStatement(
  send: SendInOperations,
  transaction: AppTransaction,
  prepared: PreparedStatement,
  statement: CallerStatementRecord,
): Promise<Result<string, TaskSendInError>> {
  const row = await queryOne(transaction.transaction, statement);

  if (!row.ok) {
    return failureOf(send, transaction.database, row.error, prepared.readForm);
  }

  const answer = await send.answer(sendInRow(transaction.database, prepared, row.value));

  switch (answer.kind) {
    case "queued":
      return ok(answer.commandId);
    case "failed":
      return err(await errorWithLineRecord(send, answer.error, undefined, prepared.readForm));
    default:
      return unreachable(answer, "send-in second answer");
  }
}

/** The send error of a statement that gave no row. */
async function failureOf(
  send: SendInOperations,
  database: string,
  failure: CallerQueryFailure,
  readForm: ReadForm,
): Promise<Result<string, TaskSendInError>> {
  switch (failure.kind) {
    case "driverFailed":
      return err(await driverFailure(send, database, failure.driverError, failure.sqlState, readForm));
    case "noOpenTransaction":
      return err(transactionNotUsable(database, stateReason(failure.state), stateDetail(failure.state)));
    case "resultNotText":
      return err(
        transactionNotUsable(
          database,
          "RESULT_NOT_TEXT",
          `the driver gave the column ${failure.column} in ${failure.format} format; the send reads text format (a pg client with binary: true gives binary format); the statement ran: roll back`,
        ),
      );
    case "rowRefused":
      return err(rowRefused(database, failure.detail));
    default:
      return unreachable(failure, "caller query failure");
  }
}

/** The core's error of a driver failure, with the driver's error. */
async function driverFailure(
  send: SendInOperations,
  database: string,
  driverError: Error,
  sqlState: SqlStateOf,
  readForm: ReadForm,
): Promise<TaskSendInError> {
  const failed = await send.failure(database, sqlStateRecord(sqlState));

  return errorWithLineRecord(send, failed.error, driverError, readForm);
}

/**
 * The send error of `record`. A `releaseLineNotYetAdvanced` record reads the failure record of the advance once: a
 * recorded failed migration gives `RELEASE_LINE_MIGRATION_FAILED`, else the error of `record` stands. Every other
 * record gives its error with no read. Effects: at most one read on the app's handle.
 */
async function errorWithLineRecord(
  send: SendInOperations,
  record: SendInErrorRecord,
  driverError: Error | undefined,
  readForm: ReadForm,
): Promise<TaskSendInError> {
  if (record.error.kind !== "releaseLineNotYetAdvanced") {
    return sendInErrorOf(record, driverError, readForm);
  }

  const line = await send.lineRecord(record.error.stored);

  switch (line.kind) {
    case "refusalStands":
      return sendInErrorOf(record, driverError, readForm);
    case "failed":
      return sendInErrorOf(line.error, driverError, readForm);
    default:
      return unreachable(line, "send-in line record");
  }
}

/** The record of a SQLSTATE. Pure. */
function sqlStateRecord(sqlState: SqlStateOf): SqlStateRecord {
  return sqlState;
}

/** The reason of a connection with no open transaction. Pure. */
export function stateReason(state: CallerConnectionState): TransactionNotUsableReason {
  switch (state.kind) {
    case "idle":
    case "unrecognized":
    case "notATransaction":
      return "NO_OPEN_TRANSACTION";
    case "failedTransaction":
      return "FAILED_TRANSACTION";
    case "notConnected":
      return "NOT_CONNECTED";
    default:
      return unreachable(state, "caller connection state");
  }
}

/** What the caller does about a connection in `state`. Pure. */
export function stateDetail(state: CallerConnectionState): string {
  switch (state.kind) {
    case "idle":
      return "the connection has no open transaction; run BEGIN first";
    case "failedTransaction":
      return "a statement of the transaction failed; roll it back";
    case "notConnected":
      return "the client is not connected";
    case "unrecognized":
      return `the driver gives the transaction status ${JSON.stringify(state.status)}, not an open transaction`;
    case "notATransaction":
      return "the value is a pool or a root handle, not one transaction (postgres.js: the root sql, not the transaction sql of sql.begin); its queries can run outside your transaction";
    default:
      return unreachable(state, "caller connection state");
  }
}

/** The row did not fit the statement in the adapter: the statement may have written. Pure. */
function rowRefused(database: string, detail: string): TaskSendInError {
  return Object.freeze({
    kind: "rowRefused",
    code: TaskSendInErrorCode.ROW_REFUSED,
    message: `the send statement on app database ${database} returned a row it does not define: ${detail}`,
    transactionAfter: "MAY_HAVE_WRITTEN",
    retry: "NEVER",
    database,
    detail,
  });
}

/**
 * The send-in error of a refusal of the checks of a plain send: `SEND_SUPPRESSED`, `VALIDATION_FAILED`,
 * `PAYLOAD_TOO_LARGE` or `SEAT_RELAY_FULL`. The prepare and the checks give no other class: another is a defect of the
 * package.
 */
function preparedRefusal(error: SendFailure): TaskSendInError {
  switch (error.kind) {
    case "suppressed":
    case "validationFailed":
    case "payloadTooLarge":
    case "seatRelayFull":
      return error;
    case "enqueueFailed":
    case "payloadMismatch":
    case "idempotencyKeyConflict":
    case "releaseLineNewer":
    case "releaseLineSuperseded":
    case "releaseLineNotYetAdvanced":
    case "releaseLineMigrationFailed":
      throw new TypeError(`sendIn: the checks of a send gave ${error.code}, which only an enqueue gives`);
    default:
      return unreachable(error, "send-in prepared refusal");
  }
}

/**
 * The answer of the command `commandId`, read by the kind of its command: a task send or a rerun. Effects: one read on
 * the app's handle.
 */
export async function readCommandResult<A, R>(
  core: SendInCore,
  access: CoreAccess,
  commandId: CommandId<A, R>,
): Promise<Result<CommandResult<A, R>, CommandReadError>> {
  const command = commandKindOf(commandId);

  switch (command.kind) {
    case "taskSend":
      return taskSendResult<A, R>(core, access, command.readForm, commandId.text);
    case "rerun":
      return rerunResult<A, R>(core, commandId.text);
    default:
      return unreachable(command, "command kind");
  }
}

/** The answer of the task send `commandId` of a task of `readForm`. */
async function taskSendResult<A, R>(
  core: SendInCore,
  access: CoreAccess,
  readForm: ReadForm,
  commandId: string,
): Promise<Result<CommandResult<A, R>, CommandReadError>> {
  const read = await core.commandResult(commandId);

  switch (read.kind) {
    case "read":
      return ok(commandResultOf<A, R>(read.result, (taskId) => taskHandleOf(access, readForm, taskId)));
    case "failed":
      return err(commandReadErrorOf(read));
    case "seatRelayFull":
      return err(read.error);
    default:
      return unreachable(read, "command read");
  }
}

/** The answer of the rerun `commandId`. */
async function rerunResult<A, R>(core: SendInCore, commandId: string): Promise<Result<CommandResult<A, R>, CommandReadError>> {
  const read = await core.rerunCommandResult(commandId);

  switch (read.kind) {
    case "read":
      return ok(rerunResultOf<A, R>(read.result));
    case "failed":
      return err(commandReadErrorOf(read));
    case "seatRelayFull":
      return err(read.error);
    default:
      return unreachable(read, "rerun command read");
  }
}

/**
 * The public answer of a record of a rerun command. The applied answer type `A` of a rerun command id is
 * `RerunApplied`, and its refused type `R` is `RerunRefused`: the command id carries both. Pure.
 */
function rerunResultOf<A, R>(record: RerunCommandResultRecord): CommandResult<A, R> {
  switch (record.kind) {
    case "commandApplied":
      // SAFETY: a rerun command id types `A` as `RerunApplied`.
      return Object.freeze({ kind: "commandApplied", answer: rerunApplied(record.answer) as A });
    case "commandRefused":
      // SAFETY: a rerun command id types `R` as `RerunRefused`.
      return Object.freeze({ kind: "commandRefused", refusal: rerunRefused(record.refusal) as R });
    case "commandPending":
      return Object.freeze({ kind: "commandPending" });
    case "commandNotRecorded":
      return Object.freeze({ kind: "commandNotRecorded" });
    default:
      return unreachable(record, "rerun command result");
  }
}

/**
 * The public answer of a record of a task-send command. `handle` gives the handle of a task of the command's contract.
 * The applied answer type `A` of a task-send command id is `TaskSendApplied` of its task, and its refused type `R` is
 * `TaskSendRefused`: the command id carries both. Pure.
 */
function commandResultOf<A, R>(record: CommandResultRecord, handle: (taskId: TaskId) => object): CommandResult<A, R> {
  const id = (text: string): TaskId => taskIdFromCore(text, "commandResult");

  switch (record.kind) {
    case "commandApplied":
      // SAFETY: a task-send command id types `A` as `TaskSendApplied` of its contract, whose handle `handle` builds.
      return Object.freeze({
        kind: "commandApplied",
        answer: Object.freeze({ kind: record.answer.kind, handle: handle(id(record.answer.taskId)) }) as A,
      });
    case "commandRefused":
      // SAFETY: a task-send command id types `R` as `TaskSendRefused`.
      return Object.freeze({ kind: "commandRefused", refusal: taskSendRefused(record.refusal) as R });
    case "commandPending":
      return Object.freeze({ kind: "commandPending" });
    case "commandNotRecorded":
      return Object.freeze({ kind: "commandNotRecorded" });
    default:
      return unreachable(record, "command result");
  }
}

/** The typed command id of a stored `text` of a send of `contract`. Pure. */
export function parseCommandIdOf<O, E extends string>(
  contract: object,
  text: string,
): Result<CommandId<TaskSendApplied<O, E>, TaskSendRefused>, CommandIdInvalid> {
  return parseTaskSendCommandId<O, E>(text, readFormOf(contract));
}
