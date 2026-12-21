// Each drain clock of a child process on the wire reads as its own public `DrainClock`: no clock, or a running clock
// with its start and its deadline.

import assert from "node:assert/strict";
import { describe, it } from "node:test";

import type { DrainClock } from "../../horsies/src/api/types.ts";
import { convertDrainClock } from "../../horsies/src/engine/wire_convert.ts";

describe("the drain clock of a child process", () => {
  it("reads a wire child process without a clock as NO_DRAIN_CLOCK", () => {

    const read: DrainClock = convertDrainClock({ kind: "no_drain_clock" });
    assert.deepEqual(read, { kind: "NO_DRAIN_CLOCK" });
  });

  it("reads a running wire clock with its start and its deadline as dates", () => {
    const startedAtMicros = Date.UTC(2026, 11, 20, 12, 0, 0) * 1_000;
    const deadlineMicros = Date.UTC(2026, 11, 20, 12, 5, 0) * 1_000;

    const read: DrainClock = convertDrainClock({
      kind: "running",
      startedAt: startedAtMicros,
      deadline: deadlineMicros,
    });

    assert.deepEqual(read, {
      kind: "RUNNING",
      startedAt: new Date(Date.UTC(2026, 11, 20, 12, 0, 0)),
      deadline: new Date(Date.UTC(2026, 11, 20, 12, 5, 0)),
    });
  });
});
