// The message protocol and the shared stop cell between the main thread of a `SHARED_THREAD` child and its
// worker-thread seats.
//
// The main thread sends a run with the task name, the stored input and the metadata envelope of the attempt; the seat
// answers its result. A core call of the body that needs the attempt's wire (sends, starts and the other app calls of
// `attempt.app`) goes to the main thread as a request and waits for its reply. The stop request of the attempt is read
// without a message: the main thread writes each change into the shared stop cell of the worker, and the seat reads
// that cell synchronously, also while its body blocks its thread.

import type { NativeEnvelope } from "../native/call/envelope.ts";
import type { NativeAttemptMeta, NativeTaskAnswer, NativeWireReply } from "./bridge.ts";
import { HorsiesDefect } from "./results.ts";
import { SEAT_PROTOCOL_VERSION } from "./seat_marker.ts";

/** One message of the main thread of a child to a seat worker. */
export type MainToSeat =
  | {
      readonly kind: "run";
      readonly protocol: typeof SEAT_PROTOCOL_VERSION;
      readonly jobId: number;
      readonly taskName: string;
      readonly input: Uint8Array;
      readonly metadata: NativeEnvelope<NativeAttemptMeta>;
    }
  | {
      readonly kind: "wireReply";
      readonly protocol: typeof SEAT_PROTOCOL_VERSION;
      readonly jobId: number;
      readonly id: number;
      readonly envelope: NativeEnvelope<NativeWireReply>;
    }
  | {
      readonly kind: "wireError";
      readonly protocol: typeof SEAT_PROTOCOL_VERSION;
      readonly jobId: number;
      readonly id: number;
      readonly message: string;
    };

/** One message of a seat worker to the main thread of its child. */
export type SeatToMain =
  | { readonly kind: "ready"; readonly protocol: typeof SEAT_PROTOCOL_VERSION; readonly seatIndex: number }
  | {
      readonly kind: "result";
      readonly protocol: typeof SEAT_PROTOCOL_VERSION;
      readonly jobId: number;
      readonly answer: NativeTaskAnswer;
    }
  | {
      readonly kind: "wire";
      readonly protocol: typeof SEAT_PROTOCOL_VERSION;
      readonly jobId: number;
      readonly id: number;
      readonly meta: Uint8Array;
      readonly values: Uint8Array;
    };

/** The text of a thrown value: `Name: message` for an `Error`, else its text. */
/** The exit code of a seat worker that ends itself after a defect of its own protocol code: a message outside the
 * protocol, a run on a busy seat, a result post that throws. The pool reads any end of a seat worker that holds a run as
 * the loss of the seat, so correctness does not depend on the value; it shows in the cause that the pool gives. Engine
 * tuning: a number apart from `1` (an uncaught error) and from the code that a body picks for itself. */
export const SEAT_WORKER_DEFECT_EXIT_CODE = 4;

export function seatFailureText(cause: unknown): string {
  return cause instanceof Error ? `${cause.name}: ${cause.message}` : String(cause);
}

function recordField(value: unknown, subject: string): Record<string, unknown> {
  if (typeof value !== "object" || value === null) {
    throw new HorsiesDefect(subject, `the message is not an object: ${JSON.stringify(value)}`);
  }

  // SAFETY: the value is a non-null object; its members are read as unknown and checked.
  return value as Record<string, unknown>;
}

function recordOf(record: Record<string, unknown>, field: string, subject: string): Record<string, unknown> {
  return recordField(record[field], `${subject}.${field}`);
}

function textOf(record: Record<string, unknown>, field: string, subject: string): string {
  const value = record[field];

  if (typeof value !== "string") {
    throw new HorsiesDefect(subject, `the field ${field} is not a string: ${JSON.stringify(value)}`);
  }

  return value;
}

function numberField(record: Record<string, unknown>, field: string, subject: string): number {
  const value = record[field];

  if (typeof value !== "number" || !Number.isSafeInteger(value) || value < 0) {
    throw new HorsiesDefect(subject, `the field ${field} is not a whole number from 0: ${JSON.stringify(value)}`);
  }

  return value;
}

function bytesField(record: Record<string, unknown>, field: string, subject: string): Uint8Array {
  const value = record[field];

  if (!(value instanceof Uint8Array)) {
    throw new HorsiesDefect(subject, `the field ${field} is not bytes`);
  }

  return value;
}

function checkProtocol(record: Record<string, unknown>, subject: string): void {
  if (record["protocol"] !== SEAT_PROTOCOL_VERSION) {
    throw new HorsiesDefect(subject, `the message has protocol ${JSON.stringify(record["protocol"])}, not ${String(SEAT_PROTOCOL_VERSION)}`);
  }
}

/** Parse one message from a seat worker. A message outside the protocol is a defect. */
export function parseSeatToMain(raw: unknown): SeatToMain {
  const subject = "seat worker message";
  const record = recordField(raw, subject);

  checkProtocol(record, subject);

  const kind = record["kind"];

  switch (kind) {
    case "ready":
      return { kind, protocol: SEAT_PROTOCOL_VERSION, seatIndex: numberField(record, "seatIndex", subject) };
    case "result": {
      const answer = recordOf(record, "answer", subject);

      // SAFETY: the answer is the object that the package of this process built for the native bridge.
      return {
        kind,
        protocol: SEAT_PROTOCOL_VERSION,
        jobId: numberField(record, "jobId", subject),
        answer: answer as unknown as NativeTaskAnswer,
      };
    }

    case "wire":
      return {
        kind,
        protocol: SEAT_PROTOCOL_VERSION,
        jobId: numberField(record, "jobId", subject),
        id: numberField(record, "id", subject),
        meta: bytesField(record, "meta", subject),
        values: bytesField(record, "values", subject),
      };
    default:
      throw new HorsiesDefect(subject, `the message kind ${JSON.stringify(kind)} is not known`);
  }
}

/** Parse one message from the main thread of the child. A message outside the protocol is a defect. */
export function parseMainToSeat(raw: unknown): MainToSeat {
  const subject = "seat main message";
  const record = recordField(raw, subject);

  checkProtocol(record, subject);

  const kind = record["kind"];

  switch (kind) {
    case "run": {
      const metadata = recordOf(record, "metadata", subject);

      // SAFETY: the metadata is the envelope that the package of this process read from the native attempt.
      return {
        kind,
        protocol: SEAT_PROTOCOL_VERSION,
        jobId: numberField(record, "jobId", subject),
        taskName: textOf(record, "taskName", subject),
        input: bytesField(record, "input", subject),
        metadata: metadata as unknown as NativeEnvelope<NativeAttemptMeta>,
      };
    }

    case "wireReply": {
      const envelope = recordOf(record, "envelope", subject);

      // SAFETY: the envelope is the reply that the native bridge returned to the main thread.
      return {
        kind,
        protocol: SEAT_PROTOCOL_VERSION,
        jobId: numberField(record, "jobId", subject),
        id: numberField(record, "id", subject),
        envelope: envelope as unknown as NativeEnvelope<NativeWireReply>,
      };
    }

    case "wireError":
      return {
        kind,
        protocol: SEAT_PROTOCOL_VERSION,
        jobId: numberField(record, "jobId", subject),
        id: numberField(record, "id", subject),
        message: textOf(record, "message", subject),
      };
    default:
      throw new HorsiesDefect(subject, `the message kind ${JSON.stringify(kind)} is not known`);
  }
}

/** The bytes of the shared stop cell: state, cause length, requested time and cause text. A text longer than the cell
 * is refused with a defect; it is never cut. */
export const STOP_CELL_BYTES = 144;
const STOP_CELL_LENGTH_OFFSET_BYTES = 4;
const STOP_CELL_TIME_OFFSET_BYTES = 8;
const STOP_CELL_CAUSE_OFFSET_BYTES = 16;
const STOP_CELL_CAUSE_MAX_BYTES = STOP_CELL_BYTES - STOP_CELL_CAUSE_OFFSET_BYTES;

const STOP_STATE_NONE = 0;
const STOP_STATE_REQUESTED = 1;
const STOP_STATE_DEFECT = 2;

const STOP_TEXT_ENCODER = new TextEncoder();
const STOP_TEXT_DECODER = new TextDecoder("utf-8");

/** The shared stop cell of one seat worker: written by the main thread, read synchronously by the worker. */
export interface SeatStopCell {
  readonly buffer: SharedArrayBuffer;
  readonly state: Int32Array;
  readonly length: Int32Array;
  readonly time: BigInt64Array;
  readonly text: Uint8Array;
}

/** A stop cell over `buffer`. A buffer too small for the cell is a defect. */
export function attachSeatStopCell(buffer: SharedArrayBuffer): SeatStopCell {
  if (buffer.byteLength < STOP_CELL_BYTES) {
    throw new HorsiesDefect("seatStopCell", `the shared stop cell has ${String(buffer.byteLength)} bytes, fewer than ${String(STOP_CELL_BYTES)}`);
  }

  return {
    buffer,
    state: new Int32Array(buffer, 0, 1),
    length: new Int32Array(buffer, STOP_CELL_LENGTH_OFFSET_BYTES, 1),
    time: new BigInt64Array(buffer, STOP_CELL_TIME_OFFSET_BYTES, 1),
    text: new Uint8Array(buffer, STOP_CELL_CAUSE_OFFSET_BYTES, STOP_CELL_CAUSE_MAX_BYTES),
  };
}

/** A new shared stop cell. */
export function newSeatStopCell(): SeatStopCell {
  return attachSeatStopCell(new SharedArrayBuffer(STOP_CELL_BYTES));
}

/** Clear the cell: no stop reached the attempt. */
export function clearSeatStopCell(cell: SeatStopCell): void {
  Atomics.store(cell.state, 0, STOP_STATE_NONE);
}

/** Writes `text` to the cell. A text longer than the cell is refused with a defect before the cell changes. */
function writeStopText(cell: SeatStopCell, text: string): void {
  const encoded = STOP_TEXT_ENCODER.encode(text);

  if (encoded.length > STOP_CELL_CAUSE_MAX_BYTES) {
    throw new HorsiesDefect(
      "seatStopCell",
      `the stop text has ${String(encoded.length)} bytes, more than ${String(STOP_CELL_CAUSE_MAX_BYTES)}`,
    );
  }

  Atomics.store(cell.length, 0, encoded.length);
  cell.text.set(encoded, 0);
}

/** Write the stop request of the attempt: its cause name and the core's time, in microseconds. A cause longer than
 * the cell is refused with a defect before the cell changes. */
export function writeSeatStopRequested(cell: SeatStopCell, cause: string, requestedAtUs: bigint): void {
  writeStopText(cell, cause);
  cell.time[0] = requestedAtUs;
  Atomics.store(cell.state, 0, STOP_STATE_REQUESTED);
}

/** Write that reading the stop request failed on the main thread, with the cause text. A message longer than the
 * cell is refused with a defect before the cell changes. */
export function writeSeatStopDefect(cell: SeatStopCell, message: string): void {
  writeStopText(cell, message);
  cell.time[0] = 0n;
  Atomics.store(cell.state, 0, STOP_STATE_DEFECT);
}

/** The stop cell as the seat reads it. */
export type SeatStopReading =
  | { readonly kind: "none" }
  | { readonly kind: "requested"; readonly cause: string; readonly requestedAtUs: bigint }
  | { readonly kind: "defect"; readonly message: string };

/** Read the stop cell synchronously. */
export function readSeatStopCell(cell: SeatStopCell): SeatStopReading {
  const state = Atomics.load(cell.state, 0);

  switch (state) {
    case STOP_STATE_NONE:
      return { kind: "none" };
    case STOP_STATE_REQUESTED: {
      const length = Atomics.load(cell.length, 0);

      return {
        kind: "requested",
        cause: STOP_TEXT_DECODER.decode(cell.text.subarray(0, length)),
        requestedAtUs: cell.time[0] ?? 0n,
      };
    }

    case STOP_STATE_DEFECT: {
      const length = Atomics.load(cell.length, 0);

      return { kind: "defect", message: STOP_TEXT_DECODER.decode(cell.text.subarray(0, length)) };
    }

    default:
      return { kind: "defect", message: `the shared stop cell has unknown state ${String(state)}` };
  }
}
