import assert from "node:assert/strict";
import { describe, it } from "node:test";

import { getAddon, unwrapSync } from "../../perennial/src/engine/bridge.ts";
import { WorkflowRunId, WorkerId } from "../../perennial/src/index.ts";
import { checkLostWakeUpsInRecords, type HistoryEntry } from "../e2e/scenarios/invariants.ts";
import { Instant } from "../../perennial/src/engine/value_kinds.ts";

function makeIds(): {
  readonly runId: WorkflowRunId;
  readonly workerA: WorkerId;
  readonly workerB: WorkerId;
  readonly workerC: WorkerId;
} {
  const addon = getAddon();

  const formatWorker = (value: number): WorkerId => {
    const text = unwrapSync("formatWorkerId", () => addon.formatWorkerId(value)).value;

    assert.ok(typeof text === "string", `formatWorkerId(${String(value)}) returned ${String(text)}`);
    const parsed = WorkerId.parse(text);

    assert.equal(parsed.kind, "OK");

    return parsed.value;
  };

  const runText = unwrapSync("formatWorkflowRunId", () => addon.formatWorkflowRunId("00000000-0000-0000-0000-000000000001")).value;

  assert.ok(typeof runText === "string", `formatWorkflowRunId returned ${String(runText)}`);
  const runParsed = WorkflowRunId.parse(runText);

  assert.equal(runParsed.kind, "OK");

  return {
    runId: runParsed.value,
    workerA: formatWorker(1),
    workerB: formatWorker(2),
    workerC: formatWorker(3),
  };
}

function wakeUpLoss(runId: WorkflowRunId, worker: WorkerId, generation: number): HistoryEntry {
  const beganAt = Instant.fromDate(new Date(Date.UTC(2026, 11, 22, 8, 0, generation)));
  const endedAt = Instant.fromDate(new Date(Date.UTC(2026, 11, 22, 8, 0, generation + 1)));

  return {
    at: endedAt,
    event: {
      kind: "WAKE_UP_ENDED_EVENT",
      runId: runId,
      worker,
      generation,
      beganAt,
      endedAt,
      stepsRecorded: 0,
      endedHow: "WORKER_LOST",
    },
  };
}

describe("checkLostWakeUpsInRecords", () => {
  it("accepts losses on any killed worker and rejects workers outside the set", () => {
    const { runId, workerA, workerB, workerC } = makeIds();

    const entries: HistoryEntry[] = [
      wakeUpLoss(runId, workerA, 1),
      wakeUpLoss(runId, workerB, 2),
    ];

    assert.equal(checkLostWakeUpsInRecords(runId.toText(), entries, new Set([workerA, workerB])), 2);
    assert.equal(
      checkLostWakeUpsInRecords(runId.toText(), entries, new Set([workerA, workerB]), { requireLoss: false }),
      2,
    );

    assert.throws(
      () => checkLostWakeUpsInRecords(runId.toText(), entries, new Set([workerB])),
      /the killed worker is/,
    );

    assert.throws(
      () => checkLostWakeUpsInRecords(runId.toText(), [...entries, wakeUpLoss(runId, workerC, 3)], new Set([workerA, workerB])),
      /the killed workers are/,
    );

    assert.throws(
      () => checkLostWakeUpsInRecords(runId.toText(), [], new Set([workerA, workerB]), { requireLoss: true }),
      /no lost attempt or wake-up/,
    );
  });
});
