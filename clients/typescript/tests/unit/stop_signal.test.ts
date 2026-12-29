// `attempt.stopSignal`: it aborts at the first stop request of the attempt while the body runs, and the wait of the core
// ends with the body.

import assert from "node:assert/strict";
import { describe, it } from "node:test";

import { OutcomeLedger } from "../../perennial/src/api/outcomes.ts";
import { createAttempt, type AttemptOfBody } from "../../perennial/src/engine/attempt.ts";
import type { NativeCoreAttempt, NativeStopWaitEnd } from "../../perennial/src/engine/bridge.ts";
import { Definitions } from "../../perennial/src/engine/definitions.ts";
// The app module registers the factory of `attempt.app`.
import "../../perennial/src/engine/app.ts";

interface PlayedAttempt extends AttemptOfBody {
  /** Ends the wait of the core with `end`, and lets the attempt take it. */
  readonly endWait: (end: NativeStopWaitEnd) => Promise<void>;
  /** How often the package asked the core to wait for a stop. */
  readonly waits: () => number;
  /** How often the package told the core that the body ended. */
  readonly endedWaits: () => number;
}

/** An attempt over a bridge that the test plays. `isStopped`: a stop request reached it before its body began. */
function playedAttempt(isStopped: boolean): PlayedAttempt {
  const wait = Promise.withResolvers<{ readonly kind: "value"; readonly value: NativeStopWaitEnd }>();
  let waits = 0;
  let endedWaits = 0;

  const native: NativeCoreAttempt = {
    metadata: () => ({
      kind: "value",
      value: { taskRunId: "0192a3b4-c5d6-7e8f-9a0b-1c2d3e4f5a6b", taskName: "t", attempt: 1, operationKey: "k", fencingToken: 1n, workerId: 1 },
    }),
    stopRequest: () => ({ kind: "value", value: isStopped ? { cause: "OPERATOR", requestedAtUs: 1n } : null }),
    waitStopRequest: () => {
      waits += 1;

      return wait.promise;
    },
    endStopWait: () => {
      endedWaits += 1;

      return { kind: "value", value: undefined };
    },
    enterEndPath: () => ({ kind: "value", value: "ENTERED" }),
    endPathStep: () => ({ kind: "value", value: undefined }),
    runWire: () => Promise.reject(new Error("no call of this test reaches the core")),
  };

  return {
    ...createAttempt(native, { ledger: new OutcomeLedger(), definitions: Definitions({}) }),
    endWait: async (end) => {
      wait.resolve({ kind: "value", value: end });
      await new Promise((resolve) => setImmediate(resolve));
    },
    waits: () => waits,
    endedWaits: () => endedWaits,
  };
}

describe("the stop signal of an attempt", () => {
  it("aborts with an AbortError when a stop request comes", async () => {
    const played = playedAttempt(false);
    const signal = played.attempt.stopSignal;

    assert.equal(signal.aborted, false);
    await played.endWait("STOP_REQUESTED");
    assert.equal(signal.aborted, true);
    assert.throws(
      () => {
        signal.throwIfAborted();
      },
      { name: "AbortError" },
    );
  });

  it("is aborted at the first read when the stop request came before", () => {
    const played = playedAttempt(true);

    assert.equal(played.attempt.stopSignal.aborted, true);
    assert.equal(played.waits(), 0);
  });

  it("is one signal with one wait of the core, however often the body reads it", () => {
    const played = playedAttempt(false);

    assert.equal(played.attempt.stopSignal, played.attempt.stopSignal);
    assert.equal(played.waits(), 1);
  });

  it("does not abort at the end of the body, which ends the wait of the core", async () => {
    const played = playedAttempt(false);
    const signal = played.attempt.stopSignal;

    played.bodyEnded();
    assert.equal(played.endedWaits(), 1);
    await played.endWait("BODY_ENDED");
    assert.equal(signal.aborted, false);
  });

  it("does not abort at a stop request that comes after the end of the body", async () => {
    const played = playedAttempt(false);
    const signal = played.attempt.stopSignal;

    played.bodyEnded();
    await played.endWait("STOP_REQUESTED");
    assert.equal(signal.aborted, false);
  });

  it("starts no wait of the core for a body that does not read it, or that reads it after its end", () => {
    const played = playedAttempt(false);

    played.bodyEnded();
    assert.equal(played.attempt.stopSignal.aborted, false);
    assert.deepEqual([played.waits(), played.endedWaits()], [0, 0]);
  });
});
