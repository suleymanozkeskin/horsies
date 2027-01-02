// The marks of the host-loop watch of a worker child (core `HostLoop`): the occupant whose code the JavaScript loop runs
// now. An occupant is a task run, or the wake-up of a workflow run (its durable body or its graph builder, or an inline
// step or a database step that runs inside it). When a shared async child's loop does not turn for the block limit, the
// core names the held occupant as the culprit (a task run ends `TASK_BLOCKED_EVENT_LOOP`, a wake-up
// `BLOCKED_SHARED_EVENT_LOOP`) and its neighbours as lost by it (`NEIGHBOUR_BLOCKED_LOOP`).
//
// - The serve of a child makes the loop of the process (`serveChild`); `serveChildProcess` ticks `loopTurned`. A mark
//   before the serve is a defect of the package, so the marks are on only in a served child (`LoopMarks` `ON`); the
//   test runtime and the worker process have no loop (`OFF`).
// - A body holds its occupant around the synchronous part of its call: from the call of the body to the promise that
//   it gives back. A block before the first `await` of the body names the occupant.
// - The callback of a timer that the code of an occupant made holds that occupant (`left_work.ts` wraps these callbacks).
// - On Node, the culprit method marks the occupant at each continuation of its code (`continuation_hooks.ts`, and an
//   `AsyncLocalStorage` that holds the occupant): a block after an `await` names the occupant. It starts at the first body
//   with the execution kind `SHARED_ASYNC` in the process (only a shared async child watches its loop). Bun announces no
//   continuation, so on Bun a block after an `await` names no culprit: the core then ends each attempt of the dead child
//   with `ATTEMPT_LOST_WITH_SHARED_CHILD_PROCESS`, and an attempt whose retry policy lists that code runs again alone, in
//   an isolated child.
//
// A mark has no nesting: it gives whose code the loop ran before it, and the end of the marked code marks that again.

import { AsyncLocalStorage } from "node:async_hooks";

import type { NativeEnvelope } from "../native/call/envelope.ts";
import { unwrapSync, type NativeLoopHolderCell, type NativeLoopOccupant } from "./bridge.ts";
import { hookContinuations, type ContinuationCalls } from "./continuation_hooks.ts";
import { LoopHolder, type LoopMark, type MarkedOccupant } from "./loop_holder.ts";

/** The call of the addon that this module makes, once. */
export interface LoopMarkNative {
  loopHolder(): NativeEnvelope<NativeLoopHolderCell>;
}

/** How the runtime tells whose code runs after an `await`: it announces each continuation (Node), or it does not (Bun). */
export type CulpritMethod =
  | { readonly kind: "CONTINUATION_HOOKS"; readonly start: (calls: ContinuationCalls) => void }
  | { readonly kind: "NONE" };

/** The culprit method of this runtime. Pure apart from reading the runtime. */
export function runtimeCulpritMethod(): CulpritMethod {
  return "bun" in process.versions ? { kind: "NONE" } : { kind: "CONTINUATION_HOOKS", start: hookContinuations };
}

/** Runs a callback that the event loop calls, and gives what the callback gives. */
export type CallbackRunner = <T>(callback: () => T) => T;

/** The marks of a served child. */
export interface LoopMarksOn {
  readonly kind: "ON";
  /**
   * Runs `call` (the call of a body) with `occupant` held for its synchronous part and as the occupant of the Promises
   * that its code makes. `sharedAsync`: the body is declared for a shared async seat; its first call starts the culprit
   * method of the runtime. Gives what `call` gives.
   *
   * `call` gets the runner of the callbacks that its code leaves to the event loop: it holds `occupant` while one runs.
   */
  heldCall<T>(occupant: NativeLoopOccupant, sharedAsync: boolean, call: (runCallback: CallbackRunner) => T): T;
}

/** The marks of a process with no loop: the test runtime and the worker process. */
export interface LoopMarksOff {
  readonly kind: "OFF";
}

export type LoopMarks = LoopMarksOn | LoopMarksOff;

export const LOOP_MARKS_OFF: LoopMarksOff = Object.freeze({ kind: "OFF" });

/** Starts to mark the occupant at each continuation of its code, until the process ends: a served child serves until it
 * exits. */
function startCulpritMethod(method: CulpritMethod, holder: LoopHolder, occupantOfCode: AsyncLocalStorage<MarkedOccupant>): void {
  switch (method.kind) {
    case "NONE":
      return;
    case "CONTINUATION_HOOKS": {
      // Whose code the loop ran before each continuation that is open. A continuation is inside another one only as a call is
      // inside another one, so this is as deep as the call stack at most.
      const before: LoopMark[] = [];

      method.start({
        starts: () => {
          const occupant = occupantOfCode.getStore();

          before.push(occupant === undefined ? holder.current : holder.mark(occupant));
        },
        ends: () => {
          const outer = before.pop();

          // The continuation in which the calls begin has no start: it is the one that called the first body.
          if (outer !== undefined) {
            holder.mark(outer);
          }
        },
      });
    }
  }
}

/** The marks of a served child on the addon `native`, with the culprit method `method` of its runtime. */
export function loopMarksOn(native: LoopMarkNative, method: CulpritMethod): LoopMarksOn {
  const occupantOfCode = new AsyncLocalStorage<MarkedOccupant>();
  // The serve makes the loop, and it gets these marks: the first body takes the memory.
  let holderOfLoop: LoopHolder | undefined;
  let culpritStarted = false;

  return {
    kind: "ON",
    heldCall<T>(occupant: NativeLoopOccupant, sharedAsync: boolean, call: (runCallback: CallbackRunner) => T): T {
      const holder = (holderOfLoop ??= new LoopHolder(unwrapSync("loopHolder", () => native.loopHolder())));

      if (sharedAsync && !culpritStarted) {
        culpritStarted = true;
        startCulpritMethod(method, holder, occupantOfCode);
      }

      const mark = holder.markOf(occupant);

      const whileHeld: CallbackRunner = (callback) => {
        const before = holder.mark(mark);

        try {
          return callback();
        } finally {
          holder.mark(before);
        }
      };

      return occupantOfCode.run(mark, () => whileHeld(() => call(whileHeld)));
    },
  };
}
