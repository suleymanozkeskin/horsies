// The run marks of the host-loop watch (`horsies/src/engine/loop_marks.ts`): a task body call holds its run for its
// synchronous part, the culprit method marks the run at each continuation of the Promises that its code made, and a
// refused mark is a defect of the package.

import assert from "node:assert/strict";
import { describe, it } from "node:test";

import { HorsiesDefect } from "../../horsies/src/defect.ts";
import { loopMarksOn, runtimeCulpritMethod } from "../../horsies/src/engine/loop_marks.ts";
import type { CulpritMethod, LoopMarkNative, PromiseHookCallbacks } from "../../horsies/src/engine/loop_marks.ts";

const RUN_A = "0192f3b4-5c6d-7e8f-9a0b-1c2d3e4f5a6b";
const RUN_B = "0192f3b4-5c6d-7e8f-9a0b-1c2d3e4f5a6c";

/** A native whose marks are recorded in order: `hold <id>` or `release`. */
function recordingNative(): { readonly native: LoopMarkNative; readonly marks: string[] } {
  const marks: string[] = [];

  return {
    marks,
    native: {
      loopHold(taskId) {
        marks.push(`hold ${taskId}`);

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

describe("the run of a task body call", () => {
  it("holds the run for the synchronous part of the call and puts no run back after it", () => {
    const { native, marks } = recordingNative();
    const loop = loopMarksOn(native, { kind: "NONE" });
    const seen: string[] = [];

    const given = loop.heldCall(RUN_A, true, () => {
      seen.push(...marks);

      return 7;
    });

    assert.equal(given, 7);
    assert.deepEqual(seen, [`hold ${RUN_A}`]);
    assert.deepEqual(marks, [`hold ${RUN_A}`, "release"]);
  });

  it("puts the holder back when the call throws", () => {
    const { native, marks } = recordingNative();
    const loop = loopMarksOn(native, { kind: "NONE" });

    assert.throws(() =>
      loop.heldCall(RUN_A, true, () => {
        throw new Error("boom");
      }),
    );
    assert.deepEqual(marks, [`hold ${RUN_A}`, "release"]);
  });

  it("a call inside a held call puts the outer run back", () => {
    const { native, marks } = recordingNative();
    const loop = loopMarksOn(native, { kind: "NONE" });

    loop.heldCall(RUN_A, true, () => loop.heldCall(RUN_B, true, () => undefined));

    assert.deepEqual(marks, [`hold ${RUN_A}`, `hold ${RUN_B}`, `hold ${RUN_A}`, "release"]);
  });

  it("a refused mark is a defect of the package", () => {
    const loop = loopMarksOn(
      {
        loopHold: () => ({ kind: "thrown", thrown: { code: "CLIENT_DEFECT", subject: "loop_hold", rule: "before the serve" } }),
        loopRelease: () => ({ kind: "value", value: undefined }),
      },
      { kind: "NONE" },
    );

    assert.throws(() => loop.heldCall(RUN_A, true, () => undefined), HorsiesDefect);
  });
});

describe("the culprit method", () => {
  it("starts at the first call of a shared async task, not of an isolated one", () => {
    const { native } = recordingNative();
    const { method, hooks } = capturedHooks();
    const loop = loopMarksOn(native, method);

    loop.heldCall(RUN_A, false, () => undefined);
    assert.throws(() => hooks());
    loop.heldCall(RUN_A, true, () => undefined);
    assert.ok(hooks() !== undefined);
  });

  it("marks the run of a Promise that code of the run made at each continuation, and no run for another Promise", () => {
    const { native, marks } = recordingNative();
    const { method, hooks } = capturedHooks();
    const loop = loopMarksOn(native, method);
    const owned = Promise.resolve(1);
    const foreign = Promise.resolve(2);

    loop.heldCall(RUN_A, true, () => {
      hooks().init(owned);
    });
    hooks().init(foreign);
    marks.length = 0;

    hooks().before(owned);
    hooks().after(owned);
    hooks().before(foreign);
    hooks().after(foreign);

    assert.deepEqual(marks, [`hold ${RUN_A}`, "release"]);
  });
});

describe("the culprit method of this runtime", () => {
  it("is the Promise hooks on Node and none on Bun", () => {
    assert.equal(runtimeCulpritMethod().kind, "bun" in process.versions ? "NONE" : "PROMISE_HOOKS");
  });
});
