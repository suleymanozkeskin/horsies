// The stop request of a thread seat changes at most once while a body reads it: a worker drain, then a cancel or the
// timeout. A body that reads in a tight loop sees the first cause or the second one, never a mix of the two texts.

import assert from "node:assert/strict";
import { test } from "node:test";
import { fileURLToPath } from "node:url";
import { Worker } from "node:worker_threads";

import { newSeatStopCell, writeSeatStopRequested } from "../../perennial/src/engine/seat_protocol.ts";

const READER = fileURLToPath(new URL("../support/stop_cell_reader.ts", import.meta.url));
const FIRST_CAUSE = "WORKER_DRAINING";
const LAST_CAUSE = "OPERATOR";
const CELLS = 4_000;

/** The longest wait for the reader to come to the next cell. */
const TURN_BOUND_MS = 10_000;

test("a body that reads its stop request while the cause changes reads one of the two causes", async () => {
  const cells = Array.from({ length: CELLS }, () => newSeatStopCell());
  const position = new SharedArrayBuffer(4);
  const turn = new Int32Array(position);

  Atomics.store(turn, 0, -1);

  const reader = new Worker(READER, { workerData: { cells: cells.map((cell) => cell.buffer), position, lastCause: LAST_CAUSE } });

  const read = new Promise<readonly string[]>((resolve, reject) => {
    reader.once("message", resolve);
    reader.once("error", reject);
  });

  for (const [index, cell] of cells.entries()) {
    while (Atomics.load(turn, 0) < index) {
      assert.notEqual(Atomics.wait(turn, 0, index - 1, TURN_BOUND_MS), "timed-out", `the reader did not come to cell ${String(index)}`);
    }

    writeSeatStopRequested(cell, FIRST_CAUSE, 1n);
    writeSeatStopRequested(cell, LAST_CAUSE, 2n);
  }

  const texts = await read;

  await reader.terminate();
  assert.deepEqual(texts.filter((text) => text !== "none" && text !== FIRST_CAUSE), [LAST_CAUSE]);
});
