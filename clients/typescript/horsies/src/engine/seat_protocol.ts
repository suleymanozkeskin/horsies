// The message protocol and the shared stop cell between the main thread of a `SHARED_THREAD` child and its
// worker-thread seats.
//
// The main thread sends a run with the task name, the stored input and the metadata envelope of the attempt; the seat
// answers its result. When the body returned, the seat says so before it encodes the result, and the main thread answers
// what the core saw first: the return or a stop. A core call of the body that needs the attempt's wire (sends, starts and
// the other app calls of `attempt.app`) goes to the main thread as a request and waits for its reply. The stop request of
// the attempt is read without a message: the main thread writes each change into the shared stop cell of the worker, and
// the seat reads that cell synchronously, also while its body blocks its thread. The first stop of a run is a message too:
// it aborts the stop signal of the attempt when the body gives its thread back to the event loop.

import type { NativeEnvelope } from "../native/call/envelope.ts";
import type { NativeAttemptMeta, NativeEndPathAnswer, NativeTaskAnswer, NativeWireReply } from "./bridge.ts";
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
      /** The answer to `bodyReturned`: what the bridge gave, also when its call failed. */
      readonly kind: "endPath";
      readonly protocol: typeof SEAT_PROTOCOL_VERSION;
      readonly jobId: number;
      readonly envelope: NativeEnvelope<NativeEndPathAnswer>;
    }
  | {
      /** The first stop request of the run is in the stop cell. */
      readonly kind: "stopRequested";
      readonly protocol: typeof SEAT_PROTOCOL_VERSION;
      readonly jobId: number;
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
  | { readonly kind: "bodyReturned"; readonly protocol: typeof SEAT_PROTOCOL_VERSION; readonly jobId: number }
  /** One piece of the encode of the result is done: the main thread counts it for the core. No answer. */
  | { readonly kind: "endPathStep"; readonly protocol: typeof SEAT_PROTOCOL_VERSION; readonly jobId: number }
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

/** Collects unique owned full-buffer `ArrayBuffer`s safe to transfer via `postMessage` without detaching shared slabs
 * or empty singletons. */
function collectTransferBuffers(candidates: readonly (Uint8Array | null | undefined)[]): ArrayBuffer[] | undefined {
  let list: ArrayBuffer[] | undefined;

  for (let i = 0; i < candidates.length; i += 1) {
    const view = candidates[i];

    if (
      view === undefined ||
      view === null ||
      view.byteLength === 0 ||
      view.byteOffset !== 0 ||
      !(view.buffer instanceof ArrayBuffer) ||
      view.byteLength !== view.buffer.byteLength
    ) {
      continue;
    }

    if (list === undefined) {
      list = [view.buffer];
    } else if (!list.includes(view.buffer)) {
      list.push(view.buffer);
    }
  }

  return list;
}

/** The owned `ArrayBuffer`s of a `MainToSeat` message that can be transferred zero-copy to the seat worker. */
export function mainToSeatTransferList(message: MainToSeat): ArrayBuffer[] | undefined {
  switch (message.kind) {
    case "run":
      return collectTransferBuffers([message.input]);
    case "wireReply":
      return message.envelope.kind === "value"
        ? collectTransferBuffers([message.envelope.value.meta, message.envelope.value.values])
        : undefined;
    case "endPath":
    case "stopRequested":
    case "wireError":
      return undefined;
    default:
      return message satisfies never;
  }
}

/** The owned `ArrayBuffer`s of a `SeatToMain` message that can be transferred zero-copy to the main thread. */
export function seatToMainTransferList(message: SeatToMain): ArrayBuffer[] | undefined {
  switch (message.kind) {
    case "result":
      return collectTransferBuffers([message.answer.output, message.answer.errorData]);
    case "wire":
      return collectTransferBuffers([message.meta, message.values]);
    case "ready":
    case "bodyReturned":
    case "endPathStep":
      return undefined;
    default:
      return message satisfies never;
  }
}

/** The exit code of a seat worker that ends itself after a defect of its own protocol code: a message outside the
 * protocol, a run on a busy seat, a result post that throws. The pool reads any end of a seat worker that holds a run as
 * the loss of the seat, so correctness does not depend on the value; it shows in the cause that the pool gives. Engine
 * tuning: a number apart from `1` (an uncaught error) and from the code that a body picks for itself. */
export const SEAT_WORKER_DEFECT_EXIT_CODE = 4;

/** The text of a thrown value: `Name: message` for an `Error`, else its text. */
export function seatFailureText(cause: unknown): string {
  return cause instanceof Error ? `${cause.name}: ${cause.message}` : String(cause);
}

/** The kind of a member of a message, for the text of a defect. The member itself can hold a value of the program. */
function foundKind(value: unknown): string {
  return value === null ? "null" : typeof value;
}

function recordField(value: unknown, subject: string): Record<string, unknown> {
  if (typeof value !== "object" || value === null) {
    throw new HorsiesDefect(subject, `the message is not an object (found ${foundKind(value)})`);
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
    throw new HorsiesDefect(subject, `the field ${field} is not a string (found ${foundKind(value)})`);
  }

  return value;
}

function numberField(record: Record<string, unknown>, field: string, subject: string): number {
  const value = record[field];

  if (typeof value !== "number" || !Number.isSafeInteger(value) || value < 0) {
    throw new HorsiesDefect(subject, `the field ${field} is not a whole number from 0 (found ${foundKind(value)})`);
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
    case "bodyReturned":
    case "endPathStep":
      return { kind, protocol: SEAT_PROTOCOL_VERSION, jobId: numberField(record, "jobId", subject) };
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

    case "endPath": {
      const envelope = recordOf(record, "envelope", subject);

      // SAFETY: the envelope is the answer that the native bridge returned to the main thread.
      return {
        kind,
        protocol: SEAT_PROTOCOL_VERSION,
        jobId: numberField(record, "jobId", subject),
        envelope: envelope as NativeEnvelope<NativeEndPathAnswer>,
      };
    }

    case "stopRequested":
      return { kind, protocol: SEAT_PROTOCOL_VERSION, jobId: numberField(record, "jobId", subject) };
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

/** The most bytes of the text of a stop. A longer text is refused with a defect; it is never cut. */
const STOP_TEXT_MAX_BYTES = 128;

/** A stop cell holds two entries (a time and a text each) and one state word that names the entry in force. A stop
 * request can change while a body reads it: a cancel or a timeout replaces a worker drain. The writer fills the entry
 * that is not in force and then stores the state word, so a reader gets one of the two stops and never a mix. */
const STOP_CELL_ENTRIES = 2;
const STOP_CELL_TIMES_OFFSET_BYTES = 8;
const STOP_CELL_TEXTS_OFFSET_BYTES = STOP_CELL_TIMES_OFFSET_BYTES + STOP_CELL_ENTRIES * BigInt64Array.BYTES_PER_ELEMENT;

/** The bytes of the shared stop cell: the state word (padded to 8 bytes), the times, and the texts. */
export const STOP_CELL_BYTES: number = STOP_CELL_TEXTS_OFFSET_BYTES + STOP_CELL_ENTRIES * STOP_TEXT_MAX_BYTES;

const STOP_STATE_NONE = 0;
const STOP_STATE_REQUESTED = 1;
const STOP_STATE_DEFECT = 2;

/** The state word: the state in bits 0 and 1, the entry in force in bit 2, the bytes of its text from bit 3. */
const STOP_WORD_STATE_MASK = 0b11;
const STOP_WORD_ENTRY_SHIFT = 2;
const STOP_WORD_LENGTH_SHIFT = 3;

const STOP_TEXT_ENCODER = new TextEncoder();
const STOP_TEXT_DECODER = new TextDecoder("utf-8");

/** The shared stop cell of one seat worker: written by the main thread, read synchronously by the worker. */
export interface SeatStopCell {
  readonly buffer: SharedArrayBuffer;
  readonly word: Int32Array;
  readonly times: BigInt64Array;
  readonly texts: Uint8Array;
}

/** A stop cell over `buffer`. A buffer too small for the cell is a defect. */
export function attachSeatStopCell(buffer: SharedArrayBuffer): SeatStopCell {
  if (buffer.byteLength < STOP_CELL_BYTES) {
    throw new HorsiesDefect("seatStopCell", `the shared stop cell has ${String(buffer.byteLength)} bytes, fewer than ${String(STOP_CELL_BYTES)}`);
  }

  return {
    buffer,
    word: new Int32Array(buffer, 0, 1),
    times: new BigInt64Array(buffer, STOP_CELL_TIMES_OFFSET_BYTES, STOP_CELL_ENTRIES),
    texts: new Uint8Array(buffer, STOP_CELL_TEXTS_OFFSET_BYTES, STOP_CELL_ENTRIES * STOP_TEXT_MAX_BYTES),
  };
}

/** A new shared stop cell. */
export function newSeatStopCell(): SeatStopCell {
  return attachSeatStopCell(new SharedArrayBuffer(STOP_CELL_BYTES));
}

/** Clear the cell: no stop reached the attempt. */
export function clearSeatStopCell(cell: SeatStopCell): void {
  Atomics.store(cell.word, 0, STOP_STATE_NONE);
}

/** The entry that the state word `word` names. Pure. */
function stopEntryOf(word: number): number {
  return (word >> STOP_WORD_ENTRY_SHIFT) & 1;
}

/** Writes a stop with its text and time to the entry that is not in force, then puts it in force with one atomic store.
 * The stop in force already is not written again. One thread writes a cell. A text longer than an entry is refused with
 * a defect before the cell changes. */
function writeStop(cell: SeatStopCell, state: typeof STOP_STATE_REQUESTED | typeof STOP_STATE_DEFECT, text: string, time: bigint): void {
  const encoded = STOP_TEXT_ENCODER.encode(text);

  if (encoded.length > STOP_TEXT_MAX_BYTES) {
    throw new HorsiesDefect(
      "seatStopCell",
      `the stop text has ${String(encoded.length)} bytes, more than ${String(STOP_TEXT_MAX_BYTES)}`,
    );
  }

  const word = Atomics.load(cell.word, 0);
  const inForce = readStopWord(cell, word);

  if (inForce.state === state && inForce.text === text && inForce.time === time) {
    return;
  }

  const entry = 1 - stopEntryOf(word);

  cell.texts.set(encoded, entry * STOP_TEXT_MAX_BYTES);
  cell.times[entry] = time;
  Atomics.store(cell.word, 0, state | (entry << STOP_WORD_ENTRY_SHIFT) | (encoded.length << STOP_WORD_LENGTH_SHIFT));
}

/** The state, the text and the time that the state word `word` of `cell` names. */
function readStopWord(cell: SeatStopCell, word: number): { readonly state: number; readonly text: string; readonly time: bigint } {
  const entry = stopEntryOf(word);
  const start = entry * STOP_TEXT_MAX_BYTES;

  return {
    state: word & STOP_WORD_STATE_MASK,
    text: STOP_TEXT_DECODER.decode(cell.texts.slice(start, start + (word >> STOP_WORD_LENGTH_SHIFT))),
    time: cell.times[entry] ?? 0n,
  };
}

/** Write the stop request of the attempt: its cause name and the core's time, in microseconds. A cause longer than
 * the cell is refused with a defect before the cell changes. */
export function writeSeatStopRequested(cell: SeatStopCell, cause: string, requestedAtUs: bigint): void {
  writeStop(cell, STOP_STATE_REQUESTED, cause, requestedAtUs);
}

/** Write that reading the stop request failed on the main thread, with the cause text. A message longer than the
 * cell is refused with a defect before the cell changes. */
export function writeSeatStopDefect(cell: SeatStopCell, message: string): void {
  writeStop(cell, STOP_STATE_DEFECT, message, 0n);
}

/** The stop cell as the seat reads it. */
export type SeatStopReading =
  | { readonly kind: "none" }
  | { readonly kind: "requested"; readonly cause: string; readonly requestedAtUs: bigint }
  | { readonly kind: "defect"; readonly message: string };

/** Read the stop cell synchronously. */
export function readSeatStopCell(cell: SeatStopCell): SeatStopReading {
  const word = Atomics.load(cell.word, 0);
  const state = word & STOP_WORD_STATE_MASK;

  switch (state) {
    case STOP_STATE_NONE:
      return { kind: "none" };
    case STOP_STATE_REQUESTED: {
      const { text, time } = readStopWord(cell, word);

      return { kind: "requested", cause: text, requestedAtUs: time };
    }

    case STOP_STATE_DEFECT:
      return { kind: "defect", message: readStopWord(cell, word).text };
    default:
      return { kind: "defect", message: `the shared stop cell has unknown state ${String(state)}` };
  }
}
