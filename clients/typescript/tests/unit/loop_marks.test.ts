// The marks of the host-loop watch (`perennial/src/engine/loop_marks.ts`): the call of a body holds its occupant, a task run
// or a wake-up, for its synchronous part, the culprit method marks the occupant at each continuation of its code, and a
// mark is a write into the memory of the core, with no call into the addon.

import assert from "node:assert/strict";
import { AsyncLocalStorage } from "node:async_hooks";
import { spawnSync } from "node:child_process";
import { describe, it } from "node:test";
import { fileURLToPath } from "node:url";

import { PerennialDefect } from "../../perennial/src/defect.ts";
import type { NativeLoopOccupant } from "../../perennial/src/engine/bridge.ts";
import type { ContinuationCalls } from "../../perennial/src/engine/continuation_hooks.ts";
import { withLeftWork } from "../../perennial/src/engine/left_work.ts";
import { loopMarksOn, runtimeCulpritMethod } from "../../perennial/src/engine/loop_marks.ts";
import type { CulpritMethod } from "../../perennial/src/engine/loop_marks.ts";
import type { ContinuationMarksSeen } from "../support/continuation_marks_case.ts";
import { holderMemory } from "../support/holder_memory.ts";

const RUN: NativeLoopOccupant = { kind: "taskRun", taskRunId: "0192f3b4-5c6d-7e8f-9a0b-1c2d3e4f5a6b" };
const WAKE_UP: NativeLoopOccupant = { kind: "wakeUp", workflowRunId: "0192f3b4-5c6d-7e8f-9a0b-1c2d3e4f5a6c" };
const IS_RUN = `run ${RUN.taskRunId}`;
const IS_WAKE_UP = `wake-up ${WAKE_UP.workflowRunId}`;

/** The longest time that the process with the hooks of Node may take. */
const HOOKS_CASE_BOUND_MS = 30_000;

/** A culprit method that keeps the calls, so the test makes them as the runtime would. */
function capturedHooks(): { readonly method: CulpritMethod; readonly hooks: () => ContinuationCalls } {
  let captured: ContinuationCalls | undefined;

  return {
    method: {
      kind: "CONTINUATION_HOOKS",
      start: (calls) => {
        captured = calls;
      },
    },
    hooks: () => {
      assert.ok(captured !== undefined, "the culprit method did not start");

      return captured;
    },
  };
}

describe("the occupant of a body call", () => {
  for (const [name, occupant, held] of [["a task run", RUN, IS_RUN], ["a wake-up", WAKE_UP, IS_WAKE_UP]] as const) {
    it(`holds ${name} for the synchronous part of the call and nobody after it`, () => {
      const memory = holderMemory();
      const loop = loopMarksOn(memory.native, { kind: "NONE" });

      assert.equal(loop.heldCall(occupant, true, () => memory.holder()), held);
      assert.equal(memory.holder(), "nobody");
    });
  }

  it("puts the holder back when the call throws", () => {
    const memory = holderMemory();
    const loop = loopMarksOn(memory.native, { kind: "NONE" });

    assert.throws(
      () =>
        loop.heldCall(RUN, true, () => {
          throw new Error(memory.holder());
        }),
      { message: IS_RUN },
    );
    assert.equal(memory.holder(), "nobody");
  });

  it("a call inside a held call puts the outer occupant back", () => {
    const memory = holderMemory();
    const loop = loopMarksOn(memory.native, { kind: "NONE" });
    const seen = loop.heldCall(RUN, true, () => [loop.heldCall(WAKE_UP, true, () => memory.holder()), memory.holder()]);

    assert.deepEqual(seen, [IS_WAKE_UP, IS_RUN]);
    assert.equal(memory.holder(), "nobody");
  });

  it("holds the occupant while a callback that its code left runs, also when it throws", () => {
    const memory = holderMemory();
    const loop = loopMarksOn(memory.native, { kind: "NONE" });
    const runCallback = loop.heldCall(RUN, true, (runner) => runner);

    assert.equal(memory.holder(), "nobody");
    assert.equal(runCallback(() => memory.holder()), IS_RUN);
    assert.throws(
      () =>
        runCallback(() => {
          throw new Error(memory.holder());
        }),
      { message: IS_RUN },
    );
    assert.equal(memory.holder(), "nobody");
  });

  it("holds the run in the callbacks of the timers that its body makes", async () => {
    const memory = holderMemory();
    const loop = loopMarksOn(memory.native, { kind: "NONE" });

    const inEachTimer = (): Promise<readonly string[]> =>
      Promise.all([
        new Promise<string>((resolve) => {
          setTimeout(() => resolve(memory.holder()), 1);
        }),
        new Promise<string>((resolve) => {
          setImmediate(() => resolve(memory.holder()));
        }),
        new Promise<string>((resolve) => {
          const interval = setInterval(() => {
            clearInterval(interval);
            resolve(memory.holder());
          }, 1);
        }),
      ]);

    const seen = await loop.heldCall(RUN, true, (runCallback) => withLeftWork(9100n, inEachTimer, runCallback));

    assert.deepEqual(seen, [IS_RUN, IS_RUN, IS_RUN]);
    assert.equal(memory.holder(), "nobody");
  });

  it("a refused memory is a defect of the package", () => {
    const refused = () => ({ kind: "thrown", thrown: { code: "CLIENT_DEFECT", subject: "loop_holder", rule: "before the serve" } }) as const;
    const loop = loopMarksOn({ loopHolder: refused }, { kind: "NONE" });

    assert.throws(() => loop.heldCall(RUN, true, () => undefined), PerennialDefect);
  });
});

describe("the memory of the mark", () => {
  // Core `holder_cell.rs` has the same words for the same id.
  it("has the state and the digits of the id in their order", () => {
    const memory = holderMemory();
    const loop = loopMarksOn(memory.native, { kind: "NONE" });

    assert.deepEqual(loop.heldCall(RUN, true, () => memory.words()), [5, 0x0192f3b4, 0x5c6d7e8f, 0x9a0b1c2d, 0x3e4f5a6b]);
  });

  it("gets a new version for each new id, and no new one for the id that it has", () => {
    const memory = holderMemory();
    const { method, hooks } = capturedHooks();
    const loop = loopMarksOn(memory.native, method);
    const state = (): number => memory.words()[0] ?? -1;
    const states: number[] = [];

    const inTheRun = loop.heldCall(RUN, true, () => {
      states.push(state());

      return AsyncLocalStorage.snapshot();
    });

    for (let continuation = 0; continuation < 3; continuation += 1) {
      inTheRun(() => {
        hooks().starts();
        states.push(state());
        hooks().ends();
        states.push(state());
      });
    }

    states.push(loop.heldCall(WAKE_UP, true, state));

    assert.deepEqual(states, [5, 5, 4, 5, 4, 5, 4, 10]);
  });
});

describe("the culprit method", () => {
  it("starts at the first call of a shared async body, not of an isolated one", () => {
    const { method, hooks } = capturedHooks();
    const loop = loopMarksOn(holderMemory().native, method);

    loop.heldCall(RUN, false, () => undefined);
    assert.throws(() => hooks());
    loop.heldCall(RUN, true, () => undefined);
    assert.ok(hooks() !== undefined);
  });

  it("marks the occupant of each continuation, leaves the holder for code of nobody, and makes no call into the addon", () => {
    const memory = holderMemory();
    const { method, hooks } = capturedHooks();
    const loop = loopMarksOn(memory.native, method);
    const inTheRun = loop.heldCall(RUN, true, () => AsyncLocalStorage.snapshot());
    const inTheWakeUp = loop.heldCall(WAKE_UP, true, () => AsyncLocalStorage.snapshot());
    const seen: string[] = [];

    const continuation = (code: () => void): void => {
      hooks().starts();
      seen.push(memory.holder());
      code();
      hooks().ends();
      seen.push(memory.holder());
    };

    inTheRun(() => continuation(() => undefined));
    continuation(() => undefined);
    inTheWakeUp(() => continuation(() => inTheRun(() => continuation(() => undefined))));

    assert.deepEqual(seen, [IS_RUN, "nobody", "nobody", "nobody", IS_WAKE_UP, IS_RUN, IS_WAKE_UP, "nobody"]);
    assert.equal(memory.calls(), 1);
  });

  it("takes the end of the continuation in which it starts, which has no start", () => {
    const memory = holderMemory();
    const { method, hooks } = capturedHooks();
    const loop = loopMarksOn(memory.native, method);

    loop.heldCall(RUN, true, () => undefined);
    hooks().ends();

    assert.equal(memory.holder(), "nobody");
  });
});

describe("the culprit method of this runtime", () => {
  it("is the continuation hooks on Node and none on Bun", () => {
    assert.equal(runtimeCulpritMethod().kind, "bun" in process.versions ? "NONE" : "CONTINUATION_HOOKS");
  });

  for (const [name, flags, promiseHooksSeeTheContext, announcementsOfACallback] of [
    ["the default of Node", [], true, 0],
    ["the async context on the resources of async_hooks", ["--no-async-context-frame"], false, 1],
  ] as const) {
    it(`names the run after each kind of wait, and nobody for other code, with ${name}`, () => {
      const node = "bun" in process.versions ? "node" : process.execPath;
      const program = fileURLToPath(new URL("../support/continuation_marks_case.ts", import.meta.url));
      const ended = spawnSync(node, [...flags, program], { encoding: "utf8", timeout: HOOKS_CASE_BOUND_MS });

      const expected: ContinuationMarksSeen = {
        checks: 491,
        wrong: 0,
        callsOfTheAddon: 1,
        promiseHooksSeeTheContext,
        announcementsOfAnAwait: 1,
        announcementsOfACallback,
        uncaught: 4,
        atTheEnd: "nobody",
      };

      assert.equal(ended.status, 0, ended.stderr);
      assert.deepEqual(JSON.parse(ended.stdout), expected);
    });
  }
});
