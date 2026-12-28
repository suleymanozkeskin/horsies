// The marker of a worker-thread seat of a SHARED_THREAD child and the load target that the child gives its seat
// workers. The parent starts each seat worker with `workerData = { perennialSeat: { version, seatIndex, stopCell },
// perennialSeatTarget: { kind, ... } }`.

import { isMainThread, workerData } from "node:worker_threads";

import { PerennialDefect } from "./results.ts";

/** The `workerData` member that marks a worker-thread seat that Perennial started. */
export const SEAT_MARKER_KEY = "perennialSeat";

/** The `workerData` member that names the user module or program that a seat worker thread loads again. */
export const SEAT_TARGET_KEY = "perennialSeatTarget";

/** The `workerData` member that holds the `process.argv` of the child that started the seat worker. */
export const SEAT_ARGV_KEY = "perennialSeatArgv";

/** The version of the marker and of the message protocol between the child and its seat workers. */
export const SEAT_PROTOCOL_VERSION = 1 as const;

/** The facts that the main thread gives a seat worker at its start. `seatIndex` is from 0. */
export interface SeatMarker {
  readonly version: typeof SEAT_PROTOCOL_VERSION;
  readonly seatIndex: number;
  readonly stopCell: SharedArrayBuffer;
}

/** What a seat worker thread loads again to serve its parent's app: the user module and the export name of its app
 * (the CLI entry), or the user program script that awaits `app.serve()` (the serve entries). The paths are absolute. */
export type SeatTarget =
  | { readonly kind: "MODULE_APP"; readonly modulePath: string; readonly appName: string }
  | { readonly kind: "PROGRAM_SCRIPT"; readonly scriptPath: string };

function nonEmptyText(record: Record<string, unknown>, field: string, subject: string): string {
  const value = record[field];

  if (typeof value !== "string" || value.length === 0) {
    throw new PerennialDefect(subject, `the ${field} is not a non-empty text: ${JSON.stringify(value)}`);
  }

  return value;
}

/** The seat target of the `workerData` object `data`, or `undefined` on a thread that Perennial did not start as a
 * seat worker. The value shape is checked; a target that is not well formed is a defect. Pure. */
export function seatTargetOfWorkerData(data: unknown): SeatTarget | undefined {
  if (typeof data !== "object" || data === null || !(SEAT_TARGET_KEY in data)) {
    return undefined;
  }

  // SAFETY: the value is a non-null object and has the target key; its members are read as unknown and checked.
  const raw = (data as Record<string, unknown>)[SEAT_TARGET_KEY];

  if (typeof raw !== "object" || raw === null) {
    throw new PerennialDefect("seatTarget", "the load target of a seat worker is not an object");
  }

  // SAFETY: the target is a non-null object; its members are read as unknown and checked.
  const record = raw as Record<string, unknown>;
  const kind = record["kind"];

  switch (kind) {
    case "MODULE_APP":
      return {
        kind,
        modulePath: nonEmptyText(record, "modulePath", "seatTarget"),
        appName: nonEmptyText(record, "appName", "seatTarget"),
      };
    case "PROGRAM_SCRIPT":
      return {
        kind,
        scriptPath: nonEmptyText(record, "scriptPath", "seatTarget"),
      };
    default:
      throw new PerennialDefect("seatTarget", `the load target has an unknown kind ${JSON.stringify(kind)}`);
  }
}

/** The `process.argv` that the child of the seat worker has, or `undefined` on a thread that Perennial did not start as a
 * seat worker. The user program and the user module read their arguments from it, so the seat worker gives it to them
 * as the child has it. The value shape is checked; an argument list that is not well formed is a defect. Pure. */
export function seatArgvOfWorkerData(data: unknown): readonly string[] | undefined {
  if (typeof data !== "object" || data === null || !(SEAT_ARGV_KEY in data)) {
    return undefined;
  }

  // SAFETY: the value is a non-null object and has the argument key; the member is read as unknown and checked.
  const raw = (data as Record<string, unknown>)[SEAT_ARGV_KEY];

  if (!Array.isArray(raw) || !raw.every((entry): entry is string => typeof entry === "string")) {
    throw new PerennialDefect("seatArgv", `the arguments of a seat worker are not a list of texts: ${JSON.stringify(raw)}`);
  }

  return [...raw];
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
    throw new PerennialDefect("seatMarker", "the seat marker of a worker thread is not an object");
  }

  // SAFETY: the marker is a non-null object; its members are read as unknown and checked.
  const marker = raw as Record<string, unknown>;
  const version = marker["version"];
  const seatIndex = marker["seatIndex"];
  const stopCell = marker["stopCell"];

  if (version !== SEAT_PROTOCOL_VERSION) {
    throw new PerennialDefect("seatMarker", `the seat marker has version ${JSON.stringify(version)}, not ${String(SEAT_PROTOCOL_VERSION)}`);
  }

  if (typeof seatIndex !== "number" || !Number.isSafeInteger(seatIndex) || seatIndex < 0) {
    throw new PerennialDefect("seatMarker", `the seat marker has invalid seat index ${JSON.stringify(seatIndex)}`);
  }

  if (!(stopCell instanceof SharedArrayBuffer)) {
    throw new PerennialDefect("seatMarker", "the seat marker of a worker thread names no shared stop cell");
  }

  return { version: SEAT_PROTOCOL_VERSION, seatIndex, stopCell };
}

/** The seat marker of this worker thread, or `undefined` on the main thread or a worker thread that Perennial did not
 * start as a seat. Effects: reads `workerData`. */
export function readSeatMarker(): SeatMarker | undefined {
  if (isMainThread) {
    return undefined;
  }

  return seatMarkerOfWorkerData(workerData);
}

/** The load target of this worker thread, or `undefined` on the main thread or a worker thread that Perennial did not
 * start as a seat. Effects: reads `workerData`. */
export function readSeatTarget(): SeatTarget | undefined {
  if (isMainThread) {
    return undefined;
  }

  return seatTargetOfWorkerData(workerData);
}

/** The `process.argv` of the child of this worker thread, or `undefined` on the main thread or a worker thread that
 * Perennial did not start as a seat. Effects: reads `workerData`. */
export function readSeatArgv(): readonly string[] | undefined {
  if (isMainThread) {
    return undefined;
  }

  return seatArgvOfWorkerData(workerData);
}
