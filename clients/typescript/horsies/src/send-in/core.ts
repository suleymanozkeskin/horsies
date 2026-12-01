// The core operations of a send in the caller's transaction and of the read of a command's answer, through the core
// access of this thread: the addon on a main thread, the seat relay in a seat isolate. Each value that crosses is plain
// data: the caller's transaction object stays in the thread of the call, and only its statement and its row cross.
//
// - A send starts first (`start`). In a seat isolate the relay admits it: at its bound of admitted sends the start is
//   `seatRelayFull`, and nothing was sent. The admitted send holds its place until it ends (`end`).
// - In a seat isolate the prepare can answer `seatRelayFull`: the relay held its bound and sent nothing; no statement
//   ran. The answer of the row and the failure classification come after the statement: they go on the place of the
//   admitted send and never answer `seatRelayFull`.
// - A core operation in a worker thread with no core throws `AddonOutsideMainThread`.
// - The area adds its entry to `SeatOperationMap` here (declaration merging); the seats package serves each operation
//   on the main thread with `serveSendInSeatOperation`.

import { threadId } from "node:worker_threads";

import type { CoreAccess, RelayAdmission, SeatRelay } from "../app/core-access.ts";
import type { CallerRowArg } from "../native/facades/rerun.ts";
import type { CoreHandle } from "../native/handle/core-handle.ts";
import type { EnqueueRequest } from "../native/sends/addon.ts";
import {
  type CommandRead,
  commandResult,
  prepareSendIn,
  type SendInAnswerRecord,
  sendInAnswer,
  type SendInErrorRecord,
  sendInFailure,
  type SendInPreparation,
  type SqlStateRecord,
} from "../native/sends/send-in.ts";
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

/** The core's error of a driver failure of the statement. */
export type SendInFailureRead = { readonly kind: "failed"; readonly error: SendInErrorRecord };

/**
 * The operations of one started send in the caller's transaction. The send calls `end` once, after its last operation:
 * in a seat isolate its place of the relay is free again.
 */
export interface SendInOperations {
  prepare(request: EnqueueRequest, trace: TraceArgument, database: string): Promise<SendInPreparation | SeatRelayFullOutcome>;
  answer(row: SendInRow): Promise<SendInAnswerRecord>;
  failure(database: string, sqlState: SqlStateRecord): Promise<SendInFailureRead>;
  end(): void;
}

/** The start of one send: its operations, or `seatRelayFull` (the relay of a seat isolate holds its bound of sends). */
export type SendInStart = { readonly kind: "started"; readonly send: SendInOperations } | SeatRelayFullOutcome;

/** The core operations of a send in the caller's transaction, in the form of any thread. */
export interface SendInCore {
  start(): SendInStart;
  commandResult(commandId: string): Promise<CommandRead | SeatRelayFullOutcome>;
}

/** The calls of the addon of a main thread: no relay, so none answers `seatRelayFull`. */
export interface SendInAddonCalls {
  prepare(request: EnqueueRequest, trace: TraceArgument, database: string): Promise<SendInPreparation>;
  answer(row: SendInRow): Promise<SendInAnswerRecord>;
  failure(database: string, sqlState: SqlStateRecord): Promise<SendInFailureRead>;
  commandResult(commandId: string): Promise<CommandRead>;
}

/** One operation that a seat isolate asks its child's main thread for. */
export type SendInSeatOperation =
  | { readonly kind: "prepare"; readonly request: EnqueueRequest; readonly trace: TraceArgument; readonly database: string }
  | { readonly kind: "answer"; readonly row: SendInRow }
  | { readonly kind: "failure"; readonly database: string; readonly sqlState: SqlStateRecord }
  | { readonly kind: "commandResult"; readonly commandId: string };

/** The answer to a `SendInSeatOperation`, of the same `kind`. */
export type SendInSeatReply =
  | { readonly kind: "prepare"; readonly prepared: SendInPreparation }
  | { readonly kind: "answer"; readonly answer: SendInAnswerRecord }
  | { readonly kind: "failure"; readonly failed: SendInFailureRead }
  | { readonly kind: "commandResult"; readonly read: CommandRead };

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
    failure: async (database: string, sqlState: SqlStateRecord): Promise<SendInFailureRead> => ({
      kind: "failed",
      error: await sendInFailure(handle, database, sqlState),
    }),
    commandResult: async (commandId: string) => commandResult(handle, commandId),
  });
}

/** The operations of a main thread on `calls`: a send starts at once, and its end frees nothing. */
export function mainThreadSendInCore(calls: SendInAddonCalls): SendInCore {
  const send: SendInOperations = Object.freeze({
    prepare: calls.prepare,
    answer: calls.answer,
    failure: calls.failure,
    end: () => undefined,
  });

  return Object.freeze({
    start: (): SendInStart => Object.freeze({ kind: "started", send }),
    commandResult: calls.commandResult,
  });
}

/** The operations of a worker thread with no core: each throws `AddonOutsideMainThread`. */
function noSendInCore(): SendInCore {
  const refuse = async (): Promise<never> => {
    throw new AddonOutsideMainThread({ threadId });
  };

  return Object.freeze({
    start: (): SendInStart => {
      throw new AddonOutsideMainThread({ threadId });
    },
    commandResult: refuse,
  });
}

/** The operations of a seat isolate: each goes through the relay to its child's main thread. */
function relayedSendInCore(relay: SeatRelay): SendInCore {
  return Object.freeze({
    start: (): SendInStart => {
      const admitted = relay.admit();

      return admitted.kind === "admitted" ? Object.freeze({ kind: "started", send: admittedSend(relay, admitted.admission) }) : admitted;
    },
    commandResult: async (commandId: string) => {
      const reply = await ask(relay, { kind: "commandResult", commandId });

      return reply.kind === "commandResult" ? reply.read : relayFullOr(reply, "commandResult");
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
    failure: async (database: string, sqlState: SqlStateRecord) => {
      const reply = await admission.followUp("sendIn", { kind: "failure", database, sqlState });

      return reply.kind === "failure" ? reply.failed : otherReply(reply, "failure");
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
    case "failure":
      return { kind: "failure", failed: await calls.failure(operation.database, operation.sqlState) };
    case "commandResult":
      return { kind: "commandResult", read: await calls.commandResult(operation.commandId) };
    default:
      return unreachable(operation, "serveSendInSeatOperation");
  }
}
