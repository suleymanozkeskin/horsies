// An attempt that names no retention class of its claim is a defect on the first call that needs the class: the
// client does not try classes to find one (the Python client raises the same defect).

import assert from "node:assert/strict";
import { describe, it } from "node:test";

import { OutcomeLedger } from "../../perennial/src/api/outcomes.ts";
import { Definitions } from "../../perennial/src/engine/definitions.ts";
import { PerennialDefect } from "../../perennial/src/engine/results.ts";
import { createAttempt } from "../../perennial/src/engine/attempt.ts";
import type { NativeCoreAttempt } from "../../perennial/src/engine/bridge.ts";
import type { Attempt } from "../../perennial/src/index.ts";
// The app module registers the factory of `attempt.app`.
import "../../perennial/src/engine/app.ts";

const TASK_RUN_UUID = "0192a3b4-c5d6-7e8f-9a0b-1c2d3e4f5a6b";

function attemptWithRetentionClass(retentionClassId: number): { readonly attempt: Attempt; readonly wireCalls: () => number } {
  let wireCalls = 0;

  const native = {
    metadata: () => ({
      kind: "value",
      value: {
        taskRunId: TASK_RUN_UUID,
        taskName: "t",
        attempt: 1,
        maxAttempts: 1,
        operationKey: "k",
        retentionClassId,
        fencingToken: 1,
        originJson: '{"kind":"SENT_BY_CALLER"}',
        rootOriginJson: '{"kind":"SENT_BY_CALLER"}',
      },
    }),
    runWire: () => {
      wireCalls += 1;

      return Promise.reject(new Error("the wire is not reached"));
    },
  };

  // SAFETY: the test fake holds only the two members that the attempt reads before the first call.
  const { attempt } = createAttempt(native as unknown as NativeCoreAttempt, {
    ledger: new OutcomeLedger(),
    definitions: Definitions({}),
  });

  return { attempt, wireCalls: () => wireCalls };
}

describe("the retention class of an attempt", () => {
  it("output.write is a defect and sends nothing when the attempt names no class", async () => {
    const { attempt, wireCalls } = attemptWithRetentionClass(0);

    await assert.rejects(
      () => attempt.output.write(new Uint8Array([1])),
      (error: unknown) => error instanceof PerennialDefect && error.message.includes("no retention class"),
    );
    assert.equal(wireCalls(), 0);
  });

  it("readPublished is a defect and sends nothing when the attempt names no class", async () => {
    const { attempt, wireCalls } = attemptWithRetentionClass(0);
    // SAFETY: the defect is thrown before the published value is read.
    const published = { name: "p" } as never;

    await assert.rejects(
      () => attempt.readPublished(published),
      (error: unknown) => error instanceof PerennialDefect && error.message.includes("no retention class"),
    );
    assert.equal(wireCalls(), 0);
  });
});
