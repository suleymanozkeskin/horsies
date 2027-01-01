// A copy of an attempt (`{ ...attempt, db }`) keeps the members that hold data and the app.

import assert from "node:assert/strict";
import { describe, it } from "node:test";

import { Definitions } from "../../perennial/src/index.ts";
import { OutcomeLedger } from "../../perennial/src/api/outcomes.ts";
// The app module registers the factory of `attempt.app`.
import "../../perennial/src/engine/app.ts";
import { createAttempt } from "../../perennial/src/engine/attempt.ts";
import type { NativeCoreAttempt } from "../../perennial/src/engine/bridge.ts";
import { makeTaskRunIdFromUuid, makeWorkerId } from "../../perennial/src/engine/ids.ts";
import { requireDevAddon } from "../../perennial/src/native/dev-addon.ts";

requireDevAddon();

const RUN_UUID = "01950000-0000-7000-8000-000000000001";

function attemptOf(workerId: number | null) {
  const native = {
    metadata: () => ({
      kind: "value",
      value: {
        taskRunId: makeTaskRunIdFromUuid(RUN_UUID).toText(),
        taskName: "a_task",
        attempt: 2,
        operationKey: "op_1",
        fencingToken: 3n,
        workerId,
        originJson: null,
        rootOriginJson: null,
        retentionClassId: 1,
      },
    }),
  } as unknown as NativeCoreAttempt;

  return createAttempt(native, { valueCodec: undefined, ledger: new OutcomeLedger(), definitions: Definitions({}) }).attempt;
}

describe("The members of an attempt", () => {
  it("a copy keeps the run, the numbers, the worker, the output and the app", () => {
    const attempt = attemptOf(7);
    const copy = { ...attempt };

    assert.equal(copy.runId.toText(), makeTaskRunIdFromUuid(RUN_UUID).toText());
    assert.deepStrictEqual([copy.number, copy.operationKey, copy.fencingToken], [2, "op_1", 3]);
    assert.deepStrictEqual(copy.worker, makeWorkerId(7));
    assert.equal(copy.output, attempt.output);
    assert.equal(typeof copy.app.send, "function");
  });

  it("each read of the app gives the same app", () => {
    const attempt = attemptOf(7);

    assert.equal(attempt.app, attempt.app);
    assert.equal({ ...attempt }.app, attempt.app);
  });

  it("an attempt of a test runtime has no worker id", () => {
    assert.equal({ ...attemptOf(null) }.worker, attemptOf(null).worker);
    assert.notDeepStrictEqual(attemptOf(null).worker, makeWorkerId(7));
  });
});
