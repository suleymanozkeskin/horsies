// The marker of a worker-thread seat of a `SHARED_THREAD` child: the main thread of the child starts each seat worker
// from the entry script of the child with `workerData = { horsiesSeat: { version, seatIndex, stopCell } }`.

import { isMainThread, workerData } from "node:worker_threads";

import { HorsiesDefect } from "./results.ts";

/** The `workerData` member that marks a worker-thread seat that horsies started. */
export const SEAT_MARKER_KEY = "horsiesSeat";

/** The version of the marker and of the message protocol between the child and its seat workers. */
export const SEAT_PROTOCOL_VERSION = 1 as const;

/** The facts that the main thread gives a seat worker at its start. `seatIndex` is from 0. */
export interface SeatMarker {
  readonly version: typeof SEAT_PROTOCOL_VERSION;
  readonly seatIndex: number;
  readonly stopCell: SharedArrayBuffer;
}

/** The seat marker of the `workerData` object `data`, or `undefined` for a thread that is not a seat worker. The value
 * shape is checked; a marker that is not well formed is a defect. Pure. */
export function seatMarkerOfWorkerData(data: unknown): SeatMarker | undefined {
  if (typeof data !== "object" || data === null || !(SEAT_MARKER_KEY in data)) {
    return undefined;
  }

  // SAFETY: the value is a non-null object and has the marker key; its members are read as unknown and checked.
  const raw = (data as Record<string, unknown>)[SEAT_MARKER_KEY];

  if (typeof raw !== "object" || raw === null) {
    throw new HorsiesDefect("seatMarker", "the seat marker of a worker thread is not an object");
  }

  // SAFETY: the marker is a non-null object; its members are read as unknown and checked.
  const marker = raw as Record<string, unknown>;
  const version = marker["version"];
  const seatIndex = marker["seatIndex"];
  const stopCell = marker["stopCell"];

  if (version !== SEAT_PROTOCOL_VERSION) {
    throw new HorsiesDefect("seatMarker", `the seat marker has version ${JSON.stringify(version)}, not ${String(SEAT_PROTOCOL_VERSION)}`);
  }

  if (typeof seatIndex !== "number" || !Number.isSafeInteger(seatIndex) || seatIndex < 0) {
    throw new HorsiesDefect("seatMarker", `the seat marker has invalid seat index ${JSON.stringify(seatIndex)}`);
  }

  if (!(stopCell instanceof SharedArrayBuffer)) {
    throw new HorsiesDefect("seatMarker", "the seat marker of a worker thread names no shared stop cell");
  }

  return { version: SEAT_PROTOCOL_VERSION, seatIndex, stopCell };
}

/** The seat marker of this worker thread, or `undefined` on the main thread or a worker thread that horsies did not
 * start as a seat. Effects: reads `workerData`. */
export function readSeatMarker(): SeatMarker | undefined {
  if (isMainThread) {
    return undefined;
  }

  return seatMarkerOfWorkerData(workerData);
}
