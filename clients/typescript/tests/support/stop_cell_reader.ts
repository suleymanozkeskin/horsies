// The seat side of `seat_stop_cell_change.test.ts`, on a thread of its own: it reads each cell without a pause until the
// cell names the last cause, as a body in a tight loop does, and collects every text that it read.

import { parentPort, workerData } from "node:worker_threads";

import { attachSeatStopCell, readSeatStopCell } from "../../perennial/src/engine/seat_protocol.ts";

interface ReaderInput {
  readonly cells: readonly SharedArrayBuffer[];
  /** The number of the cell that this thread reads now. */
  readonly position: SharedArrayBuffer;
  readonly lastCause: string;
}

// SAFETY: the test starts this thread with a `ReaderInput`.
const { cells, position, lastCause } = workerData as ReaderInput;
const reads = new Map<string, number>();
const turn = new Int32Array(position);

for (const [index, buffer] of cells.entries()) {
  const cell = attachSeatStopCell(buffer);

  Atomics.store(turn, 0, index);
  Atomics.notify(turn, 0);

  for (let read = ""; read !== lastCause; ) {
    const reading = readSeatStopCell(cell);

    read = reading.kind === "requested" ? reading.cause : reading.kind;
    reads.set(read, (reads.get(read) ?? 0) + 1);
  }
}

parentPort?.postMessage([...reads.keys()].sort());
