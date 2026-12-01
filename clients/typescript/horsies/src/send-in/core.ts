// The core operations of a send in the caller's transaction and of the read of a command's answer, through the core
// access of this thread: the addon on a main thread, the seat relay in a seat isolate. Each value that crosses is plain
// data: the caller's transaction object stays in the thread of the call, and only its statement and its row cross.
//
// - In a seat isolate each operation can answer `seatRelayFull`: the relay held its bound and sent nothing.
// - A core operation in a worker thread with no core throws `AddonOutsideMainThread`.
// - The area adds its entry to `SeatOperationMap` here (declaration merging); the seats package serves each operation
//   on the main thread with `serveSendInSeatOperation`.

import { threadId } from "node:worker_threads";

import type { CoreAccess, SeatRelay } from "../app/core-access.ts";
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

/** The core operations of a send in the caller's transaction, in the form of any thread. */
export interface SendInCore {
  prepare(request: EnqueueRequest, trace: TraceArgument, database: string): Promise<SendInPreparation | SeatRelayFullOutcome>;
  answer(row: SendInRow): Promise<SendInAnswerRecord | SeatRelayFullOutcome>;
  failure(database: string, sqlState: SqlStateRecord): Promise<SendInFailureRead | SeatRelayFullOutcome>;
  commandResult(commandId: string): Promise<CommandRead | SeatRelayFullOutcome>;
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

/** The operations of a worker thread with no core: each throws `AddonOutsideMainThread`. */
function noSendInCore(): SendInCore {
  const refuse = async (): Promise<never> => {
    throw new AddonOutsideMainThread({ threadId });
  };

  return Object.freeze({ prepare: refuse, answer: refuse, failure: refuse, commandResult: refuse });
}

/** The operations of a seat isolate: each goes through the relay to its child's main thread. */
function relayedSendInCore(relay: SeatRelay): SendInCore {
  const ask = async (operation: SendInSeatOperation): Promise<SendInSeatReply | SeatRelayFullOutcome> => {
    const answer = await relay.request("sendIn", operation);

    return answer.kind === "reply" ? answer.reply : answer;
  };

  return Object.freeze({
    prepare: async (request: EnqueueRequest, trace: TraceArgument, database: string) => {
      const reply = await ask({ kind: "prepare", request, trace, database });

      return reply.kind === "prepare" ? reply.prepared : relayFullOr(reply, "prepare");
    },
    answer: async (row: SendInRow) => {
      const reply = await ask({ kind: "answer", row });

      return reply.kind === "answer" ? reply.answer : relayFullOr(reply, "answer");
    },
    failure: async (database: string, sqlState: SqlStateRecord) => {
      const reply = await ask({ kind: "failure", database, sqlState });

      return reply.kind === "failure" ? reply.failed : relayFullOr(reply, "failure");
    },
    commandResult: async (commandId: string) => {
      const reply = await ask({ kind: "commandResult", commandId });

      return reply.kind === "commandResult" ? reply.read : relayFullOr(reply, "commandResult");
    },
  });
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

/** Run one operation of a seat isolate on the main thread's `core`. */
export async function serveSendInSeatOperation(core: SendInCore, operation: SendInSeatOperation): Promise<SendInSeatReply> {
  switch (operation.kind) {
    case "prepare":
      return { kind: "prepare", prepared: mainThreadAnswer(await core.prepare(operation.request, operation.trace, operation.database)) };
    case "answer":
      return { kind: "answer", answer: mainThreadAnswer(await core.answer(operation.row)) };
    case "failure":
      return { kind: "failure", failed: mainThreadAnswer(await core.failure(operation.database, operation.sqlState)) };
    case "commandResult":
      return { kind: "commandResult", read: mainThreadAnswer(await core.commandResult(operation.commandId)) };
    default:
      return unreachable(operation, "serveSendInSeatOperation");
  }
}

/** The answer of the main thread's addon, which never answers `seatRelayFull`: such an answer is a defect. */
function mainThreadAnswer<T extends { readonly kind: string }>(answer: T | SeatRelayFullOutcome): T {
  if (answer.kind === "seatRelayFull") {
    throw new ClientDefect({ subject: "serveSendInSeatOperation", rule: "the main thread reaches the core through the addon" });
  }

  // SAFETY: the one other member of the union is `T`, checked on the line above by its `kind`.
  return answer as T;
}
