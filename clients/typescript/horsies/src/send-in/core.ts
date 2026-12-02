// The core operations of the commands of the `_in` family (a send and a rerun in the caller's transaction) and of the
// read of a command's answer, through the core access of this thread: the addon on a main thread, the seat relay in a
// seat isolate. Each value that crosses is plain data: the caller's transaction object stays in the thread of the call,
// and only its statements and their rows cross.
//
// - A send starts first (`start`), a rerun too (`startRerun`). In a seat isolate the relay admits it: at its bound of
//   admitted sends the start is `seatRelayFull`, and nothing was sent. The admitted command holds its place until it
//   ends (`end`).
// - In a seat isolate the prepare can answer `seatRelayFull`: the relay held its bound and sent nothing; no statement
//   ran. Every operation after the first statement (the answer of a row, the installation recheck, the decision on the
//   row of a rerun's first statement, the failure classification) goes on the place of the admitted command and never answers
//   `seatRelayFull`.
// - A core operation in a worker thread with no core throws `AddonOutsideMainThread`.
// - The area adds its entry to `SeatOperationMap` here (declaration merging); the seats package serves each operation
//   on the main thread with `serveSendInSeatOperation`.

import { threadId } from "node:worker_threads";

import type { CoreAccess, RelayAdmission, SeatRelay } from "../app/core-access.ts";
import type { CallerRowArg, RerunCommandArg, RerunPolicyArg } from "../native/facades/rerun.ts";
import type { CoreHandle } from "../native/handle/core-handle.ts";
import type { EnqueueRequest } from "../native/sends/addon.ts";
import {
  type CommandRead,
  type FoundInstallationRecord,
  commandResult,
  prepareSendIn,
  type SendInAnswerRecord,
  sendInAnswer,
  type SendInErrorRecord,
  sendInFailure,
  type SendInLineRecord,
  sendInLineRecord,
  type ReleaseLineStageRecord,
  type SendInPreparation,
  type SendInRecheckRecord,
  sendInRecheck,
  type SqlStateRecord,
} from "../native/sends/send-in.ts";
import {
  decideRerunIn,
  prepareRerunIn,
  rerunCommandResult,
  type RerunCommandRead,
  rerunInAnswer,
  type RerunInAnswerRecord,
  type RerunInDecision,
  type RerunInErrorRecord,
  rerunInFailure,
  type RerunInLineRecord,
  rerunInLineRecord,
  type RerunInPreparation,
  type RerunInValues,
} from "../native/sends/rerun-in.ts";
import type { TraceArgument } from "../native/values/records.ts";
import type { SeatRelayFullOutcome } from "../seats/relay-full.ts";
import { AddonOutsideMainThread, ClientDefect } from "../thrown-errors.ts";
import { unreachable } from "../wire/unreachable.ts";

/** The answer of the statement's row: the request it was built from, and the row. */
export interface SendInRow {
  readonly request: EnqueueRequest;
  readonly trace: TraceArgument;
  readonly installationId: string;
  readonly database: string;
  readonly row: CallerRowArg;
}

/** The recheck of the installation id after the statement of `request` found `found`. */
export interface SendInRecheckArgs {
  readonly request: EnqueueRequest;
  readonly trace: TraceArgument;
  readonly found: FoundInstallationRecord;
  readonly database: string;
}

/** The core's error of a driver failure of the statement. */
export type SendInFailureRead = { readonly kind: "failed"; readonly error: SendInErrorRecord };

/**
 * The operations of one started send in the caller's transaction. The send calls `end` once, after its last operation:
 * in a seat isolate its place of the relay is free again.
 */
export interface SendInOperations {
  prepare(request: EnqueueRequest, trace: TraceArgument, database: string): Promise<SendInPreparation | SeatRelayFullOutcome>;
  answer(row: SendInRow): Promise<SendInAnswerRecord>;
  recheck(row: SendInRecheckArgs): Promise<SendInRecheckRecord>;
  failure(database: string, sqlState: SqlStateRecord): Promise<SendInFailureRead>;
  lineRecord(stored: ReleaseLineStageRecord): Promise<SendInLineRecord>;
  end(): void;
}

/** The start of one send: its operations, or `seatRelayFull` (the relay of a seat isolate holds its bound of sends). */
export type SendInStart = { readonly kind: "started"; readonly send: SendInOperations } | SeatRelayFullOutcome;

/** The command, the policy and the app database of one rerun in the caller's transaction. */
export interface RerunInRequest {
  readonly command: RerunCommandArg;
  readonly policy: RerunPolicyArg;
  readonly database: string;
}

/** The row of a rerun's first statement, with the values of the rerun. */
export interface RerunInReadRow {
  readonly values: RerunInValues;
  readonly readRow: CallerRowArg;
}

/** The row of a rerun's second statement, with the values of the rerun and the row of its first statement. */
export interface RerunInWriteRow {
  readonly values: RerunInValues;
  readonly readRow: CallerRowArg;
  readonly writeRow: CallerRowArg;
}

/** The core's error of a driver failure of a statement of a rerun. */
export type RerunInFailureRead = { readonly kind: "failed"; readonly error: RerunInErrorRecord };

/**
 * The operations of one started rerun in the caller's transaction. The rerun calls `end` once, after its last
 * operation: in a seat isolate its place of the relay is free again.
 */
export interface RerunInOperations {
  prepare(request: RerunInRequest): Promise<RerunInPreparation | SeatRelayFullOutcome>;
  decide(row: RerunInReadRow): Promise<RerunInDecision>;
  answer(row: RerunInWriteRow): Promise<RerunInAnswerRecord>;
  failure(database: string, sqlState: SqlStateRecord): Promise<RerunInFailureRead>;
  lineRecord(stored: ReleaseLineStageRecord): Promise<RerunInLineRecord>;
  end(): void;
}

/** The start of one rerun: its operations, or `seatRelayFull` (the relay of a seat isolate holds its bound). */
export type RerunInStart = { readonly kind: "started"; readonly rerun: RerunInOperations } | SeatRelayFullOutcome;

/** The core operations of the commands in the caller's transaction, in the form of any thread. */
export interface SendInCore {
  start(): SendInStart;
  startRerun(): RerunInStart;
  commandResult(commandId: string): Promise<CommandRead | SeatRelayFullOutcome>;
  rerunCommandResult(commandId: string): Promise<RerunCommandRead | SeatRelayFullOutcome>;
}

/** The calls of the addon of a main thread: no relay, so none answers `seatRelayFull`. */
export interface SendInAddonCalls {
  prepare(request: EnqueueRequest, trace: TraceArgument, database: string): Promise<SendInPreparation>;
  answer(row: SendInRow): Promise<SendInAnswerRecord>;
  recheck(row: SendInRecheckArgs): Promise<SendInRecheckRecord>;
  failure(database: string, sqlState: SqlStateRecord): Promise<SendInFailureRead>;
  lineRecord(stored: ReleaseLineStageRecord): Promise<SendInLineRecord>;
  commandResult(commandId: string): Promise<CommandRead>;
  rerunPrepare(request: RerunInRequest): Promise<RerunInPreparation>;
  rerunDecide(row: RerunInReadRow): Promise<RerunInDecision>;
  rerunAnswer(row: RerunInWriteRow): Promise<RerunInAnswerRecord>;
  rerunFailure(database: string, sqlState: SqlStateRecord): Promise<RerunInFailureRead>;
  rerunLineRecord(stored: ReleaseLineStageRecord): Promise<RerunInLineRecord>;
  rerunCommandResult(commandId: string): Promise<RerunCommandRead>;
}

/** One operation that a seat isolate asks its child's main thread for. */
export type SendInSeatOperation =
  | { readonly kind: "prepare"; readonly request: EnqueueRequest; readonly trace: TraceArgument; readonly database: string }
  | { readonly kind: "answer"; readonly row: SendInRow }
  | { readonly kind: "recheck"; readonly row: SendInRecheckArgs }
  | { readonly kind: "failure"; readonly database: string; readonly sqlState: SqlStateRecord }
  | { readonly kind: "lineRecord"; readonly stored: ReleaseLineStageRecord }
  | { readonly kind: "commandResult"; readonly commandId: string }
  | { readonly kind: "rerunPrepare"; readonly request: RerunInRequest }
  | { readonly kind: "rerunDecide"; readonly row: RerunInReadRow }
  | { readonly kind: "rerunAnswer"; readonly row: RerunInWriteRow }
  | { readonly kind: "rerunFailure"; readonly database: string; readonly sqlState: SqlStateRecord }
  | { readonly kind: "rerunLineRecord"; readonly stored: ReleaseLineStageRecord }
  | { readonly kind: "rerunCommandResult"; readonly commandId: string };

/** The answer to a `SendInSeatOperation`, of the same `kind`. */
export type SendInSeatReply =
  | { readonly kind: "prepare"; readonly prepared: SendInPreparation }
  | { readonly kind: "answer"; readonly answer: SendInAnswerRecord }
  | { readonly kind: "recheck"; readonly rechecked: SendInRecheckRecord }
  | { readonly kind: "failure"; readonly failed: SendInFailureRead }
  | { readonly kind: "lineRecord"; readonly record: SendInLineRecord }
  | { readonly kind: "commandResult"; readonly read: CommandRead }
  | { readonly kind: "rerunPrepare"; readonly prepared: RerunInPreparation }
  | { readonly kind: "rerunDecide"; readonly decision: RerunInDecision }
  | { readonly kind: "rerunAnswer"; readonly answer: RerunInAnswerRecord }
  | { readonly kind: "rerunFailure"; readonly failed: RerunInFailureRead }
  | { readonly kind: "rerunLineRecord"; readonly record: RerunInLineRecord }
  | { readonly kind: "rerunCommandResult"; readonly read: RerunCommandRead };

declare module "../app/core-access.ts" {
  interface SeatOperationMap {
    readonly sendIn: { readonly operation: SendInSeatOperation; readonly reply: SendInSeatReply };
  }
}

/** The core operations of `core`. Starts nothing. */
export function sendInCoreOf(core: CoreAccess): SendInCore {
  switch (core.kind) {
    case "addon":
      return addonSendInCore(core.handle);
    case "seatRelay":
      return relayedSendInCore(core.relay);
    case "noCore":
      return noSendInCore();
    default:
      return unreachable(core, "sendInCoreOf");
  }
}

/** The operations on the addon of a main thread, with the app's core handle. */
export function addonSendInCore(handle: CoreHandle): SendInCore {
  return mainThreadSendInCore(addonSendInCalls(handle));
}

/** The calls of the addon with the app's core handle `handle`. */
export function addonSendInCalls(handle: CoreHandle): SendInAddonCalls {
  return Object.freeze({
    prepare: async (request: EnqueueRequest, trace: TraceArgument, database: string) =>
      prepareSendIn(handle, request, trace, database),
    answer: async (row: SendInRow) =>
      sendInAnswer(handle, row.request, row.trace, row.installationId, row.database, row.row),
    recheck: async (row: SendInRecheckArgs) => sendInRecheck(handle, row.request, row.trace, row.found, row.database),
    failure: async (database: string, sqlState: SqlStateRecord): Promise<SendInFailureRead> => ({
      kind: "failed",
      error: await sendInFailure(handle, database, sqlState),
    }),
    lineRecord: async (stored: ReleaseLineStageRecord) => sendInLineRecord(handle, stored),
    commandResult: async (commandId: string) => commandResult(handle, commandId),
    rerunPrepare: async (request: RerunInRequest) => prepareRerunIn(handle, request.command, request.policy, request.database),
    rerunDecide: async (row: RerunInReadRow) => decideRerunIn(row.values, row.readRow),
    rerunAnswer: async (row: RerunInWriteRow) => rerunInAnswer(row.values, row.readRow, row.writeRow),
    rerunFailure: async (database: string, sqlState: SqlStateRecord): Promise<RerunInFailureRead> => ({
      kind: "failed",
      error: await rerunInFailure(handle, database, sqlState),
    }),
    rerunLineRecord: async (stored: ReleaseLineStageRecord) => rerunInLineRecord(handle, stored),
    rerunCommandResult: async (commandId: string) => rerunCommandResult(handle, commandId),
  });
}

/** The operations of a main thread on `calls`: a send or a rerun starts at once, and its end frees nothing. */
export function mainThreadSendInCore(calls: SendInAddonCalls): SendInCore {
  const send: SendInOperations = Object.freeze({
    prepare: calls.prepare,
    answer: calls.answer,
    recheck: calls.recheck,
    failure: calls.failure,
    lineRecord: calls.lineRecord,
    end: () => undefined,
  });

  const rerun: RerunInOperations = Object.freeze({
    prepare: calls.rerunPrepare,
    decide: calls.rerunDecide,
    answer: calls.rerunAnswer,
    failure: calls.rerunFailure,
    lineRecord: calls.rerunLineRecord,
    end: () => undefined,
  });

  return Object.freeze({
    start: (): SendInStart => Object.freeze({ kind: "started", send }),
    startRerun: (): RerunInStart => Object.freeze({ kind: "started", rerun }),
    commandResult: calls.commandResult,
    rerunCommandResult: calls.rerunCommandResult,
  });
}

/** The operations of a worker thread with no core: each throws `AddonOutsideMainThread`. */
function noSendInCore(): SendInCore {
  const refuse = async (): Promise<never> => {
    throw new AddonOutsideMainThread({ threadId });
  };

  const noStart = (): never => {
    throw new AddonOutsideMainThread({ threadId });
  };

  return Object.freeze({
    start: noStart,
    startRerun: noStart,
    commandResult: refuse,
    rerunCommandResult: refuse,
  });
}

/** The operations of a seat isolate: each goes through the relay to its child's main thread. */
function relayedSendInCore(relay: SeatRelay): SendInCore {
  return Object.freeze({
    start: (): SendInStart => {
      const admitted = relay.admit();

      return admitted.kind === "admitted" ? Object.freeze({ kind: "started", send: admittedSend(relay, admitted.admission) }) : admitted;
    },
    startRerun: (): RerunInStart => {
      const admitted = relay.admit();

      return admitted.kind === "admitted" ? Object.freeze({ kind: "started", rerun: admittedRerun(relay, admitted.admission) }) : admitted;
    },
    commandResult: async (commandId: string) => {
      const reply = await ask(relay, { kind: "commandResult", commandId });

      return reply.kind === "commandResult" ? reply.read : relayFullOr(reply, "commandResult");
    },
    rerunCommandResult: async (commandId: string) => {
      const reply = await ask(relay, { kind: "rerunCommandResult", commandId });

      return reply.kind === "rerunCommandResult" ? reply.read : relayFullOr(reply, "rerunCommandResult");
    },
  });
}

/** The operations of the rerun that `admission` admitted: the prepare under the relay's bounds, the rest on its place. */
function admittedRerun(relay: SeatRelay, admission: RelayAdmission): RerunInOperations {
  return Object.freeze({
    prepare: async (request: RerunInRequest) => {
      const reply = await ask(relay, { kind: "rerunPrepare", request });

      return reply.kind === "rerunPrepare" ? reply.prepared : relayFullOr(reply, "rerunPrepare");
    },
    decide: async (row: RerunInReadRow) => {
      const reply = await admission.followUp("sendIn", { kind: "rerunDecide", row });

      return reply.kind === "rerunDecide" ? reply.decision : otherReply(reply, "rerunDecide");
    },
    answer: async (row: RerunInWriteRow) => {
      const reply = await admission.followUp("sendIn", { kind: "rerunAnswer", row });

      return reply.kind === "rerunAnswer" ? reply.answer : otherReply(reply, "rerunAnswer");
    },
    failure: async (database: string, sqlState: SqlStateRecord) => {
      const reply = await admission.followUp("sendIn", { kind: "rerunFailure", database, sqlState });

      return reply.kind === "rerunFailure" ? reply.failed : otherReply(reply, "rerunFailure");
    },
    lineRecord: async (stored: ReleaseLineStageRecord) => {
      const reply = await admission.followUp("sendIn", { kind: "rerunLineRecord", stored });

      return reply.kind === "rerunLineRecord" ? reply.record : otherReply(reply, "rerunLineRecord");
    },
    end: () => {
      admission.end();
    },
  });
}

/** The operations of the send that `admission` admitted: the prepare under the relay's bounds, the rest on its place. */
function admittedSend(relay: SeatRelay, admission: RelayAdmission): SendInOperations {
  return Object.freeze({
    prepare: async (request: EnqueueRequest, trace: TraceArgument, database: string) => {
      const reply = await ask(relay, { kind: "prepare", request, trace, database });

      return reply.kind === "prepare" ? reply.prepared : relayFullOr(reply, "prepare");
    },
    answer: async (row: SendInRow) => {
      const reply = await admission.followUp("sendIn", { kind: "answer", row });

      return reply.kind === "answer" ? reply.answer : otherReply(reply, "answer");
    },
    recheck: async (row: SendInRecheckArgs) => {
      const reply = await admission.followUp("sendIn", { kind: "recheck", row });

      return reply.kind === "recheck" ? reply.rechecked : otherReply(reply, "recheck");
    },
    failure: async (database: string, sqlState: SqlStateRecord) => {
      const reply = await admission.followUp("sendIn", { kind: "failure", database, sqlState });

      return reply.kind === "failure" ? reply.failed : otherReply(reply, "failure");
    },
    lineRecord: async (stored: ReleaseLineStageRecord) => {
      const reply = await admission.followUp("sendIn", { kind: "lineRecord", stored });

      return reply.kind === "lineRecord" ? reply.record : otherReply(reply, "lineRecord");
    },
    end: () => {
      admission.end();
    },
  });
}

/** Ask `relay` for `operation` under its bounds: the reply, or the relay's `seatRelayFull`. */
async function ask(relay: SeatRelay, operation: SendInSeatOperation): Promise<SendInSeatReply | SeatRelayFullOutcome> {
  const answer = await relay.request("sendIn", operation);

  return answer.kind === "reply" ? answer.reply : answer;
}

/** A reply of another kind than `asked`: a defect. */
function otherReply(reply: SendInSeatReply, asked: SendInSeatOperation["kind"]): never {
  throw new ClientDefect({ subject: "seat relay", rule: `the reply to ${asked} is ${reply.kind}` });
}

/** The relay's `seatRelayFull`, or the defect of a reply of another kind than `asked`. */
function relayFullOr(
  reply: SendInSeatReply | SeatRelayFullOutcome,
  asked: SendInSeatOperation["kind"],
): SeatRelayFullOutcome {
  if (reply.kind === "seatRelayFull") {
    return reply;
  }

  throw new ClientDefect({ subject: "seat relay", rule: `the reply to ${asked} is ${reply.kind}` });
}

/** Run one operation of a seat isolate on the main thread's addon `calls`. */
export async function serveSendInSeatOperation(calls: SendInAddonCalls, operation: SendInSeatOperation): Promise<SendInSeatReply> {
  switch (operation.kind) {
    case "prepare":
      return { kind: "prepare", prepared: await calls.prepare(operation.request, operation.trace, operation.database) };
    case "answer":
      return { kind: "answer", answer: await calls.answer(operation.row) };
    case "recheck":
      return { kind: "recheck", rechecked: await calls.recheck(operation.row) };
    case "failure":
      return { kind: "failure", failed: await calls.failure(operation.database, operation.sqlState) };
    case "lineRecord":
      return { kind: "lineRecord", record: await calls.lineRecord(operation.stored) };
    case "commandResult":
      return { kind: "commandResult", read: await calls.commandResult(operation.commandId) };
    case "rerunPrepare":
      return { kind: "rerunPrepare", prepared: await calls.rerunPrepare(operation.request) };
    case "rerunDecide":
      return { kind: "rerunDecide", decision: await calls.rerunDecide(operation.row) };
    case "rerunAnswer":
      return { kind: "rerunAnswer", answer: await calls.rerunAnswer(operation.row) };
    case "rerunFailure":
      return { kind: "rerunFailure", failed: await calls.rerunFailure(operation.database, operation.sqlState) };
    case "rerunLineRecord":
      return { kind: "rerunLineRecord", record: await calls.rerunLineRecord(operation.stored) };
    case "rerunCommandResult":
      return { kind: "rerunCommandResult", read: await calls.rerunCommandResult(operation.commandId) };
    default:
      return unreachable(operation, "serveSendInSeatOperation");
  }
}
