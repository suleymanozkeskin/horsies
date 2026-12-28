// The pure helpers of the worker-thread seat: the seat marker of `workerData`, the child-to-seat message protocol and the
// shared stop cell.

import assert from "node:assert/strict";
import { describe, test } from "node:test";

import {
  SEAT_ARGV_KEY,
  seatArgvOfWorkerData,
  seatMarkerOfWorkerData,
  seatTargetOfWorkerData,
  SEAT_MARKER_KEY,
  SEAT_PROTOCOL_VERSION,
  SEAT_TARGET_KEY,
} from "../../perennial/src/engine/seat_marker.ts";
import {
  attachSeatStopCell,
  clearSeatStopCell,
  newSeatStopCell,
  parseMainToSeat,
  parseSeatToMain,
  readSeatStopCell,
  writeSeatStopDefect,
  writeSeatStopRequested,
} from "../../perennial/src/engine/seat_protocol.ts";
import { PerennialDefect } from "../../perennial/src/engine/results.ts";

describe("the seat marker of workerData", () => {
  test("is undefined without a marker and names the marker of a seat worker", () => {
    const stopCell = newSeatStopCell().buffer;

    assert.equal(seatMarkerOfWorkerData(null), undefined);
    assert.equal(seatMarkerOfWorkerData({ other: 1 }), undefined);
    assert.deepEqual(
      seatMarkerOfWorkerData({ [SEAT_MARKER_KEY]: { version: SEAT_PROTOCOL_VERSION, seatIndex: 2, stopCell } }),
      { version: SEAT_PROTOCOL_VERSION, seatIndex: 2, stopCell },
    );
  });

  test("rejects a marker of another version, a bad index and a non-shared cell", () => {
    const stopCell = newSeatStopCell().buffer;

    for (const marker of [
      { version: SEAT_PROTOCOL_VERSION + 1, seatIndex: 0, stopCell },
      { version: SEAT_PROTOCOL_VERSION, seatIndex: -1, stopCell },
      { version: SEAT_PROTOCOL_VERSION, seatIndex: 0, stopCell: new ArrayBuffer(4) },
    ]) {
      assert.throws(() => seatMarkerOfWorkerData({ [SEAT_MARKER_KEY]: marker }), PerennialDefect);
    }
  });
});

describe("the load target of workerData", () => {
  test("is undefined without a target and names a module app or a program script", () => {
    assert.equal(seatTargetOfWorkerData(null), undefined);
    assert.equal(seatTargetOfWorkerData({ other: 1 }), undefined);
    assert.deepEqual(
      seatTargetOfWorkerData({
        [SEAT_TARGET_KEY]: { kind: "MODULE_APP", modulePath: "/app/worker.ts", appName: "app" },
      }),
      { kind: "MODULE_APP", modulePath: "/app/worker.ts", appName: "app" },
    );
    assert.deepEqual(
      seatTargetOfWorkerData({
        [SEAT_TARGET_KEY]: { kind: "PROGRAM_SCRIPT", scriptPath: "/app/serve.ts" },
      }),
      { kind: "PROGRAM_SCRIPT", scriptPath: "/app/serve.ts" },
    );
  });

  test("rejects a target of an unknown kind and a missing text", () => {
    for (const target of [
      { kind: "OTHER" },
      { kind: "MODULE_APP", modulePath: "", appName: "app" },
      { kind: "MODULE_APP", modulePath: "/app/worker.ts", appName: "" },
      { kind: "PROGRAM_SCRIPT", scriptPath: "" },
      null,
    ]) {
      assert.throws(() => seatTargetOfWorkerData({ [SEAT_TARGET_KEY]: target }), PerennialDefect);
    }
  });
});

describe("the stop cell of a seat worker", () => {
  test("is clear, reads a requested cause and time, and reads a defect text", () => {
    const cell = newSeatStopCell();

    assert.deepEqual(readSeatStopCell(attachSeatStopCell(cell.buffer)), { kind: "none" });

    writeSeatStopRequested(cell, "TIMEOUT_PASSED", 123n);
    assert.deepEqual(readSeatStopCell(cell), { kind: "requested", cause: "TIMEOUT_PASSED", requestedAtUs: 123n });

    clearSeatStopCell(cell);
    assert.deepEqual(readSeatStopCell(cell), { kind: "none" });

    writeSeatStopDefect(cell, "the stop request failed");
    assert.deepEqual(readSeatStopCell(cell), { kind: "defect", message: "the stop request failed" });
  });

  test("carries a defect text of the whole cell and refuses a longer one instead of cutting it", () => {
    const cell = newSeatStopCell();
    const whole = "a".repeat(128);
    const longer = "the stop request failed: " + "b".repeat(200);

    writeSeatStopDefect(cell, whole);
    assert.deepEqual(readSeatStopCell(cell), { kind: "defect", message: whole });

    clearSeatStopCell(cell);
    assert.throws(
      () => writeSeatStopDefect(cell, longer),
      (error: Error) =>
        error instanceof PerennialDefect &&
        error.subject === "seatStopCell" &&
        error.cause.includes("more than 128"),
    );
    assert.deepEqual(readSeatStopCell(cell), { kind: "none" });

    assert.throws(
      () => writeSeatStopRequested(cell, "c".repeat(129), 123n),
      (error: Error) => error instanceof PerennialDefect && error.cause.includes("more than 128"),
    );
    assert.deepEqual(readSeatStopCell(cell), { kind: "none" });
  });

  test("refuses a shared buffer smaller than the stop cell", () => {
    assert.throws(() => attachSeatStopCell(new SharedArrayBuffer(8)), PerennialDefect);
  });
});

describe("the message protocol of a seat worker", () => {
  test("parses every main-to-seat message and refuses an unknown kind", () => {
    const run = parseMainToSeat({
      kind: "run",
      protocol: SEAT_PROTOCOL_VERSION,
      jobId: 1,
      taskName: "work",
      input: new Uint8Array([1]),
      metadata: { kind: "value", value: { taskRunId: "tr_1" } },
    });

    assert.equal(run.kind, "run");
    assert.equal(run.kind === "run" ? run.taskName : "", "work");

    const reply = parseMainToSeat({
      kind: "wireReply",
      protocol: SEAT_PROTOCOL_VERSION,
      jobId: 1,
      id: 2,
      envelope: { kind: "value", value: {} },
    });

    assert.equal(reply.kind, "wireReply");
    assert.equal(reply.kind === "wireReply" ? reply.jobId : -1, 1);

    const wireError = parseMainToSeat({
      kind: "wireError",
      protocol: SEAT_PROTOCOL_VERSION,
      jobId: 5,
      id: 2,
      message: "refused",
    });

    assert.equal(wireError.kind === "wireError" ? wireError.jobId : -1, 5);

    const endPath = { kind: "endPath", protocol: SEAT_PROTOCOL_VERSION, jobId: 6, envelope: { kind: "value", value: "ENTERED" } };

    assert.deepEqual(parseMainToSeat(endPath), endPath);

    const stopRequested = { kind: "stopRequested", protocol: SEAT_PROTOCOL_VERSION, jobId: 7 };

    assert.deepEqual(parseMainToSeat(stopRequested), stopRequested);
    assert.throws(
      () => parseMainToSeat({ kind: "wireError", protocol: SEAT_PROTOCOL_VERSION, id: 2, message: "no job" }),
      PerennialDefect,
    );

    assert.throws(
      () => parseMainToSeat({ kind: "other", protocol: SEAT_PROTOCOL_VERSION }),
      (error: Error) => error instanceof PerennialDefect && error.cause.includes("not known"),
    );
  });

  test("parses every seat-to-main message and refuses another protocol version", () => {
    const ready = parseSeatToMain({ kind: "ready", protocol: SEAT_PROTOCOL_VERSION, seatIndex: 1 });

    const result = parseSeatToMain({
      kind: "result",
      protocol: SEAT_PROTOCOL_VERSION,
      jobId: 3,
      answer: { kind: "COMPLETED", value: null },
    });

    const wire = parseSeatToMain({
      kind: "wire",
      protocol: SEAT_PROTOCOL_VERSION,
      jobId: 3,
      id: 4,
      meta: new Uint8Array([1]),
      values: new Uint8Array([2]),
    });

    assert.equal(ready.kind, "ready");
    assert.equal(result.kind, "result");
    assert.equal(wire.kind, "wire");
    assert.equal(wire.kind === "wire" ? wire.jobId : -1, 3);

    const bodyReturned = { kind: "bodyReturned", protocol: SEAT_PROTOCOL_VERSION, jobId: 3 };

    assert.deepEqual(parseSeatToMain(bodyReturned), bodyReturned);
    assert.throws(
      () => parseSeatToMain({ kind: "ready", protocol: SEAT_PROTOCOL_VERSION + 1, seatIndex: 0 }),
      PerennialDefect,
    );
  });
});

describe("the arguments of the child in workerData", () => {
  test("are undefined on a thread that is not a seat worker, and a list of texts on a seat worker", () => {
    assert.equal(seatArgvOfWorkerData(null), undefined);
    assert.equal(seatArgvOfWorkerData({ other: 1 }), undefined);
    assert.deepEqual(seatArgvOfWorkerData({ [SEAT_ARGV_KEY]: ["/bin/node", "/program.ts", "--flag"] }), [
      "/bin/node",
      "/program.ts",
      "--flag",
    ]);
  });

  test("refuses arguments that are not a list of texts", () => {
    assert.throws(() => seatArgvOfWorkerData({ [SEAT_ARGV_KEY]: "node program.ts" }), PerennialDefect);
    assert.throws(() => seatArgvOfWorkerData({ [SEAT_ARGV_KEY]: ["node", 1] }), PerennialDefect);
  });
});
