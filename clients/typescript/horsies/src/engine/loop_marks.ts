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
// - On Node, the culprit method marks the occupant at each continuation of a Promise that its code made
//   (`v8.promiseHooks` and an `AsyncLocalStorage` that holds the occupant): a block after an `await` names the occupant.
//   It starts at the first body with the execution kind `SHARED_ASYNC` in the process (only a shared async child watches
//   its loop). Bun has no Promise hooks (its `createHook` throws when it is called), so on Bun a block after an `await`
//   names no culprit: the core then ends each attempt of the dead child with `ATTEMPT_LOST_WITH_SHARED_CHILD_PROCESS`,
//   and an attempt whose retry policy lists that code runs again alone, in an isolated child.
//
// The core's mark has no nesting: a mark gives the holder before it, and the end of the marked code puts that holder back.

import { AsyncLocalStorage } from "node:async_hooks";
import * as v8 from "node:v8";

import { HorsiesDefect } from "../defect.ts";
import type { NativeEnvelope } from "../native/call/envelope.ts";
import type { NativeLoopOccupant } from "./bridge.ts";

/** The marks of the addon that this module calls. */
export interface LoopMarkNative {
  loopHold(taskId: string): NativeEnvelope<undefined>;
  loopHoldWakeUp(workflowRunId: string): NativeEnvelope<undefined>;
  loopRelease(): NativeEnvelope<undefined>;
}

/** Whose code the loop runs now, as this module last marked it. */
type LoopHolder = { readonly kind: "NO_OCCUPANT" } | NativeLoopOccupant;

const NO_OCCUPANT: LoopHolder = Object.freeze({ kind: "NO_OCCUPANT" });

/** The callbacks of a Promise hook: a Promise is made, and a continuation of it starts and ends. */
export interface PromiseHookCallbacks {
  init(promise: Promise<unknown>): void;
  before(promise: Promise<unknown>): void;
  after(promise: Promise<unknown>): void;
}

/** The culprit method of the runtime: the Promise hooks of Node, or none (Bun). */
export type CulpritMethod =
  | { readonly kind: "PROMISE_HOOKS"; readonly createHook: (callbacks: PromiseHookCallbacks) => () => void }
  | { readonly kind: "NONE" };

/** The culprit method of this runtime. Pure apart from reading the runtime. */
export function runtimeCulpritMethod(): CulpritMethod {
  // Bun's `node:v8` names `promiseHooks`, but its `createHook` throws when it is called: Bun has no method.
  const hooks = "bun" in process.versions ? undefined : v8.promiseHooks;

  if (hooks === undefined) {
    return { kind: "NONE" };
  }

  return {
    kind: "PROMISE_HOOKS",
    createHook: (callbacks) => {
      const stop = hooks.createHook(callbacks);

      return () => {
        Reflect.apply(stop, undefined, []);
      };
    },
  };
}

/** The marks of a served child. */
export interface LoopMarksOn {
  readonly kind: "ON";
  /**
   * Runs `call` (the call of a body) with `occupant` held for its synchronous part and as the occupant of the Promises
   * that its code makes. `sharedAsync`: the body is declared for a shared async seat; its first call starts the culprit
   * method of the runtime. Gives what `call` gives.
   */
  heldCall<T>(occupant: NativeLoopOccupant, sharedAsync: boolean, call: () => T): T;
}

/** The marks of a process with no loop: the test runtime and the worker process. */
export interface LoopMarksOff {
  readonly kind: "OFF";
}

export type LoopMarks = LoopMarksOn | LoopMarksOff;

export const LOOP_MARKS_OFF: LoopMarksOff = Object.freeze({ kind: "OFF" });

/** Applies a mark of the addon; a refused mark is a defect of the package (the marks start after the serve). */
function applied(subject: string, envelope: NativeEnvelope<undefined>): void {
  if (envelope.kind !== "value") {
    throw new HorsiesDefect(subject, `the addon refused the loop mark: ${JSON.stringify(envelope.thrown)}`);
  }
}

/** Whether two loop holders name the same occupant (or both name none). */
function sameHolder(left: LoopHolder, right: LoopHolder): boolean {
  if (left.kind !== right.kind) {
    return false;
  }

  switch (left.kind) {
    case "NO_OCCUPANT":
      return true;
    case "taskRun":
      return right.kind === "taskRun" && left.taskRunId === right.taskRunId;
    case "wakeUp":
      return right.kind === "wakeUp" && left.workflowRunId === right.workflowRunId;
  }
}

/** The marks of a served child on the addon `native`, with the culprit method `method` of its runtime. */
export function loopMarksOn(native: LoopMarkNative, method: CulpritMethod): LoopMarksOn {
  /** Logical holder on the JS stack right now. */
  let current: LoopHolder = NO_OCCUPANT;
  /** Last holder sent across N-API to the native host loop. */
  let nativeHolder: LoopHolder = NO_OCCUPANT;
  /** Number of pending deferred-release microtasks scheduled after async exits. */
  let pendingReleaseChecks = 0;
  const occupantOfCode = new AsyncLocalStorage<NativeLoopOccupant>();

  /** Sends `holder` across N-API only when it differs from `nativeHolder`. */
  const applyNative = (holder: LoopHolder): void => {
    if (sameHolder(nativeHolder, holder)) {
      return;
    }

    switch (holder.kind) {
      case "NO_OCCUPANT":
        applied("loopMarks.release", native.loopRelease());
        break;
      case "taskRun":
        applied("loopMarks.hold", native.loopHold(holder.taskRunId));
        break;
      case "wakeUp":
        applied("loopMarks.holdWakeUp", native.loopHoldWakeUp(holder.workflowRunId));
        break;
    }

    nativeHolder = holder;
  };

  /** Marks `holder` immediately (updating both logical and native holder), and gives the logical holder before it. */
  const markImmediate = (holder: LoopHolder): LoopHolder => {
    const before = current;

    current = holder;
    applyNative(holder);

    return before;
  };

  const checkDeferredRelease = (): void => {
    pendingReleaseChecks -= 1;

    if (pendingReleaseChecks === 0 && current.kind === "NO_OCCUPANT" && nativeHolder.kind !== "NO_OCCUPANT") {
      applyNative(NO_OCCUPANT);
    }
  };

  /** Sets logical holder to `NO_OCCUPANT` and defers the native `loopRelease` to the end of the current microtask chain
   * so consecutive continuations of the same holder cross N-API zero times. */
  const deferRelease = (): void => {
    current = NO_OCCUPANT;
    pendingReleaseChecks += 1;
    queueMicrotask(checkDeferredRelease);
  };

  let culpritStarted = false;

  const startCulpritMethod = (): void => {
    culpritStarted = true;

    switch (method.kind) {
      case "NONE":
        return;
      case "PROMISE_HOOKS": {
        const owners = new WeakMap<Promise<unknown>, NativeLoopOccupant>();
        // Continuations nest only as calls nest, so this stack is as deep as the call stack at most.
        const before: LoopHolder[] = [];

        // The hook runs until the process ends: a served child serves until it exits.
        void method.createHook({
          init: (promise) => {
            const occupant = occupantOfCode.getStore();

            if (occupant !== undefined) {
              owners.set(promise, occupant);
            }
          },
          before: (promise) => {
            const occupant = owners.get(promise);

            if (occupant !== undefined) {
              before.push(markImmediate(occupant));
            } else if (current.kind === "NO_OCCUPANT" && nativeHolder.kind !== "NO_OCCUPANT") {
              // Flush any deferred release before a foreign Promise continuation runs so it never blames a Horsies body.
              applyNative(NO_OCCUPANT);
            }
          },
          after: (promise) => {
            if (owners.has(promise)) {
              const holder = before.pop();

              if (holder === undefined) {
                throw new HorsiesDefect("loopMarks.after", "a continuation ended that did not start");
              }

              if (holder.kind === "NO_OCCUPANT") {
                deferRelease();
              } else {
                markImmediate(holder);
              }
            }
          },
        });

        return;
      }
    }
  };

  return {
    kind: "ON",
    heldCall<T>(occupant: NativeLoopOccupant, sharedAsync: boolean, call: () => T): T {
      if (sharedAsync && !culpritStarted) {
        startCulpritMethod();
      }

      return occupantOfCode.run(occupant, () => {
        const before = markImmediate(occupant);
        let returnedPromise = false;

        try {
          const result = call();

          returnedPromise = result instanceof Promise;

          return result;
        } finally {
          if (returnedPromise && before.kind === "NO_OCCUPANT" && culpritStarted && method.kind === "PROMISE_HOOKS") {
            deferRelease();
          } else {
            markImmediate(before);
          }
        }
      });
    },
  };
}
