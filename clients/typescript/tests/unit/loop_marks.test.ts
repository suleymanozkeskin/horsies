// The marks of the host-loop watch (`horsies/src/engine/loop_marks.ts`): the call of a body holds its occupant, a task run
// or a wake-up, for its synchronous part, the culprit method marks the occupant at each continuation of the Promises that
// its code made, and a refused mark is a defect of the package.

import assert from "node:assert/strict";
import { describe, it } from "node:test";

import { HorsiesDefect } from "../../horsies/src/defect.ts";
import type { NativeLoopOccupant } from "../../horsies/src/engine/bridge.ts";
import { loopMarksOn, runtimeCulpritMethod } from "../../horsies/src/engine/loop_marks.ts";
import type { CulpritMethod, LoopMarkNative, PromiseHookCallbacks } from "../../horsies/src/engine/loop_marks.ts";

const RUN: NativeLoopOccupant = { kind: "taskRun", taskRunId: "0192f3b4-5c6d-7e8f-9a0b-1c2d3e4f5a6b" };
const WAKE_UP: NativeLoopOccupant = { kind: "wakeUp", workflowRunId: "0192f3b4-5c6d-7e8f-9a0b-1c2d3e4f5a6c" };
const HOLD_RUN = `hold ${RUN.taskRunId}`;
const HOLD_WAKE_UP = `hold the wake-up of ${WAKE_UP.workflowRunId}`;

/** A native whose marks are recorded in order. */
function recordingNative(): { readonly native: LoopMarkNative; readonly marks: string[] } {
  const marks: string[] = [];

  return {
    marks,
    native: {
      loopHold(taskId) {
        marks.push(`hold ${taskId}`);

        return { kind: "value", value: undefined };
      },
      loopHoldWakeUp(workflowRunId) {
        marks.push(`hold the wake-up of ${workflowRunId}`);

        return { kind: "value", value: undefined };
      },
      loopRelease() {
        marks.push("release");

        return { kind: "value", value: undefined };
      },
    },
  };
}

/** A culprit method that keeps the callbacks, so the test calls them as the runtime would. */
function capturedHooks(): { readonly method: CulpritMethod; readonly hooks: () => PromiseHookCallbacks } {
  let captured: PromiseHookCallbacks | undefined;

  return {
    method: {
      kind: "PROMISE_HOOKS",
      createHook: (callbacks) => {
        captured = callbacks;

        return () => undefined;
      },
    },
    hooks: () => {
      assert.ok(captured !== undefined, "the culprit method did not start");

      return captured;
    },
  };
}

describe("the occupant of a body call", () => {
  for (const [name, occupant, hold] of [["a task run", RUN, HOLD_RUN], ["a wake-up", WAKE_UP, HOLD_WAKE_UP]] as const) {
    it(`holds ${name} for the synchronous part of the call and puts no occupant back after it`, () => {
      const { native, marks } = recordingNative();
      const loop = loopMarksOn(native, { kind: "NONE" });
      const seen: string[] = [];

      const given = loop.heldCall(occupant, true, () => {
        seen.push(...marks);

        return 7;
      });

      assert.equal(given, 7);
      assert.deepEqual(seen, [hold]);
      assert.deepEqual(marks, [hold, "release"]);
    });
  }

  it("puts the holder back when the call throws", () => {
    const { native, marks } = recordingNative();
    const loop = loopMarksOn(native, { kind: "NONE" });

    assert.throws(() =>
      loop.heldCall(RUN, true, () => {
        throw new Error("boom");
      }),
    );
    assert.deepEqual(marks, [HOLD_RUN, "release"]);
  });

  it("a call inside a held call puts the outer occupant back", () => {
    const { native, marks } = recordingNative();
    const loop = loopMarksOn(native, { kind: "NONE" });

    loop.heldCall(RUN, true, () => loop.heldCall(WAKE_UP, true, () => undefined));

    assert.deepEqual(marks, [HOLD_RUN, HOLD_WAKE_UP, HOLD_RUN, "release"]);
  });

  it("a refused mark is a defect of the package", () => {
    const refused = () => ({ kind: "thrown", thrown: { code: "CLIENT_DEFECT", subject: "loop_hold", rule: "before the serve" } }) as const;
    const loop = loopMarksOn({ loopHold: refused, loopHoldWakeUp: refused, loopRelease: () => ({ kind: "value", value: undefined }) }, { kind: "NONE" });

    assert.throws(() => loop.heldCall(RUN, true, () => undefined), HorsiesDefect);
    assert.throws(() => loop.heldCall(WAKE_UP, true, () => undefined), HorsiesDefect);
  });
});

describe("the culprit method", () => {
  it("starts at the first call of a shared async body, not of an isolated one", () => {
    const { native } = recordingNative();
    const { method, hooks } = capturedHooks();
    const loop = loopMarksOn(native, method);

    loop.heldCall(RUN, false, () => undefined);
    assert.throws(() => hooks());
    loop.heldCall(RUN, true, () => undefined);
    assert.ok(hooks() !== undefined);
  });

  it("marks the occupant whose code made a Promise at each continuation, and releases before a foreign Promise or after the microtask drain", async () => {
    const { native, marks } = recordingNative();
    const { method, hooks } = capturedHooks();
    const loop = loopMarksOn(native, method);
    const ofTheRun = Promise.resolve(1);
    const ofTheWakeUp = Promise.resolve(2);
    const foreign = Promise.resolve(3);

    loop.heldCall(RUN, true, () => {
      hooks().init(ofTheRun);
    });
    loop.heldCall(WAKE_UP, true, () => {
      hooks().init(ofTheWakeUp);
    });
    hooks().init(foreign);
    marks.length = 0;

    for (const promise of [ofTheRun, ofTheWakeUp, foreign]) {
      hooks().before(promise);
      hooks().after(promise);
    }

    assert.deepEqual(marks, [HOLD_RUN, HOLD_WAKE_UP, "release"]);

    // After a single continuation with no foreign promise following, draining microtasks releases the occupant.
    marks.length = 0;
    hooks().before(ofTheRun);
    hooks().after(ofTheRun);
    assert.deepEqual(marks, [HOLD_RUN]);
    await Promise.resolve();
    assert.deepEqual(marks, [HOLD_RUN, "release"]);
  });
});

describe("the culprit method of this runtime", () => {
  it("is the Promise hooks on Node and none on Bun", () => {
    assert.equal(runtimeCulpritMethod().kind, "bun" in process.versions ? "NONE" : "PROMISE_HOOKS");
  });
});
