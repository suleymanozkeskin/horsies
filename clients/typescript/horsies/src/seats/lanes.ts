// How the relay of a seat isolate sends each operation, and the answer to an operation past a bound of the relay.
//
// - An operation that waits for I/O of the main thread (an enqueue, a task read, a workflow call, a facade call, the
//   prepare of a send in the caller's transaction) takes a place of the in-flight bound and of the waiting bound
//   (`opsWaiting`, the core's `MAX_RUN_WORK`).
// - The prepare of a plain send does no I/O: the main thread computes it at once. It goes at once and takes no place of
//   the in-flight bound, but the prepares that wait for their answer have their own bound of the same value
//   (`opsWaiting`).
// - A send or a rerun in the caller's transaction is admitted work: before its prepare goes, it takes a place of its own
//   bound of the same value (`opsWaiting`), and it keeps that place until the command ends. The answer of a row, the
//   recheck of the installation id after a row, the decision on the row of a rerun's first statement, and the
//   classification of a driver failure come after a
//   statement ran in the caller's transaction: they go at once, past every bound, on the place of their command. So a
//   full relay never answers after a statement.
// - A bound that is hit is an expected failure, and a full relay is one state: the operation is not sent, and no
//   statement ran in the caller's transaction, so nothing is read or written, and it may run again. Every operation
//   past a bound gets the one answer `SEAT_RELAY_FULL`, retryable, whose text names the bound and its value
//   (`relay-full.ts`).

import { unreachable } from "../wire/unreachable.ts";
import type { SeatRequest } from "./protocol.ts";
import { seatRelayFull, type SeatRelayFullOutcome } from "./relay-full.ts";

/**
 * How the relay sends one operation: at once (the main thread answers it with no I/O), under the I/O bounds, or on the
 * place of an admitted send (the follow-up of a statement that ran in the caller's transaction).
 */
export type OperationLane = "answeredAtOnce" | "waitsForIo" | "followsAdmission";

/** A bound of the relay: the operations that wait for I/O, the prepares, or the admitted sends. */
export type RelayBound = "operations" | "prepares" | "admittedSends";

/** The lane of `request`. Pure. */
export function operationLane(request: SeatRequest): OperationLane {
  const area = request.area;

  switch (area) {
    case "sends":
      return request.operation.kind === "prepareSend" ? "answeredAtOnce" : "waitsForIo";
    case "sendIn":
      return sendInLane(request.operation.kind);
    case "facades":
    case "workflows":
      return "waitsForIo";
    default:
      return unreachable(area, "operationLane");
  }
}

/** The lane of an operation of a send in the caller's transaction, by its kind. Pure. */
function sendInLane(kind: Extract<SeatRequest, { readonly area: "sendIn" }>["operation"]["kind"]): OperationLane {
  switch (kind) {
    case "prepare":
    case "commandResult":
    case "rerunPrepare":
    case "rerunCommandResult":
      return "waitsForIo";
    case "answer":
    case "recheck":
    case "failure":
    case "lineRecord":
    case "rerunDecide":
    case "rerunAnswer":
    case "rerunFailure":
    case "rerunLineRecord":
      return "followsAdmission";
    default:
      return unreachable(kind, "sendInLane");
  }
}

/** The answer of an operation past the bound `bound` of the relay, whose value is `value`: `SEAT_RELAY_FULL`. Pure. */
export function relayFullAnswer(bound: RelayBound, value: number): SeatRelayFullOutcome {
  return Object.freeze({ kind: "seatRelayFull", error: seatRelayFull(boundMessage(bound, value)) });
}

/**
 * The text of the answer past a bound: what the relay holds, the bound and its value (the core's `MAX_RUN_WORK`), and
 * that nothing was sent. Pure.
 */
function boundMessage(bound: RelayBound, value: number): string {
  return `the relay of this seat isolate holds ${String(value)} ${heldOf(bound)}, its bound (MAX_RUN_WORK = ${String(value)}); nothing was sent; retry`;
}

/** What the relay holds at `bound`. Pure. */
function heldOf(bound: RelayBound): string {
  switch (bound) {
    case "operations":
      return "operations that wait for the main thread of its child";
    case "prepares":
      return "prepares that wait for the main thread of its child";
    case "admittedSends":
      return "sends in a caller's transaction that have not ended";
    default:
      return unreachable(bound, "heldOf");
  }
}
