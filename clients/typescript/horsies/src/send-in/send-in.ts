// The send of a task in a transaction that the caller owns (`app.sendIn`), the read of a command's answer
// (`app.commandResult`), and the typed command id of a stored text (`app.parseCommandId`).
//
// A send in the caller's transaction:
// 1. the checks of a plain send that need no connection: the contract is listed, sends are not suppressed, the app
//    database is declared, the options and the input pass their checks, the core prepares the facts (task id, options
//    text, retention, payload bound, priority);
// 2. the core's checks of the send and the installation id of the app's handle, and the statement (`prepareSendIn`);
// 3. one statement in the caller's transaction, run by the caller's driver; nothing commits here;
// 4. the core's answer of the row (`sendInAnswer`), or of the driver's failure (`sendInFailure`).
//
// The call returns `Queued` when the command is recorded and not refused. A refusal that the statement knows (a key
// conflict, a retention class that is not registered) returns at the call as `refused`; the caller's transaction stays
// usable. The new task stores the carrier of the caller's active trace context; the call opens no span. The call never
// resends: a retry is the caller's retry of the whole transaction.

import type { TaskId } from "../contract/ids.ts";
import { taskIdFromCore } from "../contract/ids.ts";
import type { CallerConnectionState, CallerQueryFailure, CallerRow, CallerTransaction, SqlStateOf } from "../caller/caller.ts";
import { driverFailed, driverSqlState } from "../caller/caller.ts";
import { contractRecord } from "../contract/definition.ts";
import type { CallerStatementRecord } from "../native/facades/rerun.ts";
import type { EnqueueRequest } from "../native/sends/addon.ts";
import type { CommandResultRecord, SqlStateRecord } from "../native/sends/send-in.ts";
import type { TraceArgument } from "../native/values/records.ts";
import type { CoreAccess } from "../app/core-access.ts";
import { readFormOf, readFormOfCompiled, taskHandleOf } from "../read/handle.ts";
import { callerRowArg, callerStatement } from "../rerun/convert.ts";
import type { SendFailure } from "../send/errors.ts";
import type { TaskSendOptions } from "../send/options.ts";
import { notListed, preparedRequest, type SendContext, suppression } from "../send/send.ts";
import { sendErrorOfRaw } from "../send/errors.ts";
import { err, ok, type Result } from "../wire/result.ts";
import { unreachable } from "../wire/unreachable.ts";
import { type AppDatabases, lookupAppDatabase } from "./app-databases.ts";
import {
  type CommandIdInvalid,
  parseTaskSendCommandId,
  readFormOfCommand,
  refusedCommandId,
  taskSendCommandId,
} from "./command-id.ts";
import type { SendInCore } from "./core.ts";
import {
  appDatabaseNotDeclared,
  type CommandReadError,
  commandReadErrorOf,
  sendInErrorOf,
  type RefusedCommandId,
  type TaskSendInError,
  taskSendRefused,
  transactionNotUsable,
  type TypeScriptNotUsableReason,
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
  const commandId = taskSendCommandId<O, E>(request.value.taskId, readForm);
  const sent = await sendPrepared(context, transaction, request.value, refusedCommandId(request.value.taskId, readForm));

  return sent.ok ? ok(Object.freeze({ commandId: sameCommand(commandId, sent.value) })) : sent;
}

/** The command id of the send, which the core's answer names: another id is a defect of the core or the package. */
function sameCommand<C extends { readonly text: string }>(commandId: C, answered: string): C {
  if (commandId.text !== answered) {
    throw new TypeError(`sendIn: the core answered the command ${answered}, not the sent command ${commandId.text}`);
  }

  return commandId;
}

/** The request of one send in `transaction`: the command id text that the core answered, or the send error. */
async function sendPrepared(
  context: SendInContext,
  transaction: AppTransaction,
  request: EnqueueRequest,
  commandId: RefusedCommandId,
): Promise<Result<string, TaskSendInError>> {
  const trace = context.activeCarrier();
  const prepared = await context.core.prepare(request, trace, transaction.database);

  switch (prepared.kind) {
    case "prepared":
      return runStatement(context, transaction, { request, trace, installationId: prepared.installationId, commandId }, prepared.statement);
    case "refused":
      return err(preparedRefusal(sendErrorOfRaw(prepared.error)));
    case "failed":
      return err(sendInErrorOf(prepared.error, undefined, commandId));
    case "seatRelayFull":
      return err(prepared.error);
    default:
      return unreachable(prepared, "send-in prepare");
  }
}

/** The facts that the answer of the statement's row is built from again. */
type PreparedStatement = {
  readonly request: EnqueueRequest;
  readonly trace: TraceArgument;
  readonly installationId: string;
  readonly commandId: RefusedCommandId;
};

/** Run the statement in `transaction` and give the core's answer of its row or of its failure. */
async function runStatement(
  context: SendInContext,
  transaction: AppTransaction,
  prepared: PreparedStatement,
  statement: CallerStatementRecord,
): Promise<Result<string, TaskSendInError>> {
  const row = await queryOne(transaction.transaction, statement);

  return row.ok
    ? answerOfRow(context, transaction.database, prepared, row.value)
    : failureOf(context, transaction.database, row.error, prepared.commandId);
}

/** The one row of `statement` from `transaction`. A throw of the transaction is the driver's failure. */
async function queryOne(
  transaction: CallerTransaction,
  statement: CallerStatementRecord,
): Promise<Result<CallerRow, CallerQueryFailure>> {
  try {
    return await transaction.queryOne(callerStatement(statement));
  } catch (cause) {
    return err(driverFailed(cause, driverSqlState));
  }
}

/** The core's answer of the row. */
async function answerOfRow(
  context: SendInContext,
  database: string,
  prepared: PreparedStatement,
  row: CallerRow,
): Promise<Result<string, TaskSendInError>> {
  const answer = await context.core.answer({
    request: prepared.request,
    trace: prepared.trace,
    installationId: prepared.installationId,
    database,
    row: callerRowArg(row),
  });

  switch (answer.kind) {
    case "queued":
      return ok(answer.commandId);
    case "failed":
      return err(sendInErrorOf(answer.error, undefined, prepared.commandId));
    case "seatRelayFull":
      return err(answer.error);
    default:
      return unreachable(answer, "send-in answer");
  }
}

/** The send error of a statement that gave no row. */
async function failureOf(
  context: SendInContext,
  database: string,
  failure: CallerQueryFailure,
  commandId: RefusedCommandId,
): Promise<Result<string, TaskSendInError>> {
  switch (failure.kind) {
    case "driverFailed":
      return err(await driverFailure(context, database, failure.driverError, failure.sqlState, commandId));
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
  context: SendInContext,
  database: string,
  driverError: Error,
  sqlState: SqlStateOf,
  commandId: RefusedCommandId,
): Promise<TaskSendInError> {
  const failed = await context.core.failure(database, sqlStateRecord(sqlState));

  switch (failed.kind) {
    case "failed":
      return sendInErrorOf(failed.error, driverError, commandId);
    case "seatRelayFull":
      return failed.error;
    default:
      return unreachable(failed, "send-in failure");
  }
}

/** The record of a SQLSTATE. Pure. */
function sqlStateRecord(sqlState: SqlStateOf): SqlStateRecord {
  return sqlState;
}

/** The reason of a connection with no open transaction. Pure. */
function stateReason(state: CallerConnectionState): Exclude<TypeScriptNotUsableReason, "RESULT_NOT_TEXT"> {
  switch (state.kind) {
    case "idle":
    case "unrecognized":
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
function stateDetail(state: CallerConnectionState): string {
  switch (state.kind) {
    case "idle":
      return "the connection has no open transaction; run BEGIN first";
    case "failedTransaction":
      return "a statement of the transaction failed; roll it back";
    case "notConnected":
      return "the client is not connected";
    case "unrecognized":
      return `the driver gives the transaction status ${JSON.stringify(state.status)}, not an open transaction`;
    default:
      return unreachable(state, "caller connection state");
  }
}

/** The row did not fit the statement in the adapter: the statement may have written. Pure. */
function rowRefused(database: string, detail: string): TaskSendInError {
  return Object.freeze({
    kind: "rowRefused",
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
      throw new TypeError(`sendIn: the checks of a send gave ${error.code}, which only an enqueue gives`);
    default:
      return unreachable(error, "send-in prepared refusal");
  }
}

/** The answer of the command `commandId`. Effects: one read on the app's handle. */
export async function readCommandResult<A, R>(
  core: SendInCore,
  access: CoreAccess,
  commandId: CommandId<A, R>,
): Promise<Result<CommandResult<A, R>, CommandReadError>> {
  const readForm = readFormOfCommand(commandId);
  const read = await core.commandResult(commandId.text);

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
