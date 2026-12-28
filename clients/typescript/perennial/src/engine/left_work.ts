// The work that a body leaves behind on its event loop.
//
// A seat is free only when the body on it and every timer that the body started have ended (the left work of the body).
// The core child host owns that rule: it waits for the work, asks it to stop in cancel rounds, and reports what stays
// alive. Work that runs on the host's event loop is known to the core only when the host registers it as host-held work
// (`RunHandle::register_host_work`). This module does that registration for the timers of a body; the bridge does it for
// the body itself.
//
// The left work of the body of a task or of an inline step belongs to its run. That of a durable body, of the body of a
// database step and of a graph builder belongs to their wake-up. "Run" means the run or the wake-up here.
//
// - A run marks the JavaScript async context of its body (`AsyncLocalStorage`): every timer that the body creates, and
//   every timer that such a timer's callback creates, runs in that context.
// - While the body runs, the timers that it creates are kept in the run state of this module; no native call is made.
//   A timer that ends or is cleared while the body runs leaves that state at once, whatever way ends it: its callback,
//   `clearTimeout` with the handle or with its number, `close()` or `[Symbol.dispose]()` of the handle.
// - When the body's promise settles, before the body's answer reaches the core, the module registers one piece of
//   host-held work of the run for each timer still pending. The core then sees the left work when the body returns.
// - A timer that the program marked with `unref()` does not keep a process alive, so it does not keep an attempt open:
//   it is detached work. The run neither waits for it nor clears it. `ref()` takes the mark away.
// - After the body's promise settled, a timer that a left timer's callback creates registers its piece at creation,
//   before the creating timer ends its own piece. The run's work set is never empty between them.
// - A one-shot timer ends its piece after its callback returns. An interval ends its piece when its callback is cleared
//   (`clearInterval`, `clearTimeout`) or when a cancel round clears it.
// - Each cancel round of the core asks every piece to stop: the watcher of the piece clears its timer on the loop
//   thread, once per round. A cleared timer cannot swallow a cancel: the first round ends it.
//
// What is tracked: `setTimeout`, `setInterval` and `setImmediate` created in the body's `AsyncLocalStorage` context,
// and timers that those timers' callbacks create (the context follows them). What is not tracked: promises and
// microtasks, async I/O callbacks, a timer created outside the context, a timer with the mark of `unref()`, and a timer
// that code of an ended run creates: it belongs to no attempt, and it runs. Work of a `SHARED_THREAD` body (a
// worker-thread seat) is not tracked: its body runs on its own thread and the core has no run work set for it.
//
// A timer that the core refuses as work is one of these:
//
// - The run is being stopped: the timer is cleared at once. This is so for the timers of a body that settles after its
//   timeout and its cancel grace, so nothing of the body runs beside the next body of the same work.
// - The run holds the most work that a run may hold: a timer that was created after the body's promise settled is
//   cleared at once. One that was created while the body ran stays running untracked. A timer that the body awaits is
//   therefore never cleared by the tracker.

import { AsyncLocalStorage } from "node:async_hooks";

import { getAddon, unwrapSync, type NativeHostWorkRegistration } from "./bridge.ts";

type TimerKind = "setTimeout" | "setInterval" | "setImmediate";

/** Where a timer stands for its run. */
type TimerPlace =
  /** The body still runs. */
  | { readonly kind: "WITH_BODY" }
  /** The body settled, and the run waits for the timer: this piece of its work. */
  | { readonly kind: "HELD"; readonly pieceId: bigint }
  /** The body settled, and the run does not wait for the timer. */
  | { readonly kind: "DETACHED" }
  /** The timer ran for the last time, or it was cleared. */
  | { readonly kind: "ENDED" };

interface LeftTimer {
  readonly run: RunLeftWork;
  readonly kind: TimerKind;
  readonly handle: unknown;
  place: TimerPlace;
  /** The number that the body took of the handle (`Number(handle)`), once it took one. */
  number: number | null;
  /** A one-shot timer: its callback called `refresh()`, so the timer runs once more after this run. */
  startedAgain: boolean;
}

interface RunLeftWork {
  readonly runToken: bigint;
  bodyDone: boolean;
  readonly pending: Set<LeftTimer>;
  readonly pieces: Map<bigint, LeftTimer>;
}

interface OriginalTimers {
  readonly setTimeout: typeof setTimeout;
  readonly clearTimeout: typeof clearTimeout;
  readonly setInterval: typeof setInterval;
  readonly clearInterval: typeof clearInterval;
  readonly setImmediate: typeof setImmediate;
  readonly clearImmediate: typeof clearImmediate;
}

const storage = new AsyncLocalStorage<RunLeftWork>();

/** The runs that have a body or a held timer: a cancel round finds a held timer here. */
const runs = new Map<bigint, RunLeftWork>();
const timersByHandle = new Map<unknown, LeftTimer>();

/** The live timers whose handle gave its number: `clearTimeout` takes the number too. */
const timersByNumber = new Map<number, LeftTimer>();
let originals: OriginalTimers | undefined;
let installed = false;

function clearOriginal(kind: TimerKind, handle: unknown): void {
  const timers = originals;

  if (timers === undefined) {
    return;
  }

  switch (kind) {
    case "setTimeout":
      Reflect.apply(timers.clearTimeout, globalThis, [handle]);

      return;
    case "setInterval":
      Reflect.apply(timers.clearInterval, globalThis, [handle]);

      return;
    case "setImmediate":
      Reflect.apply(timers.clearImmediate, globalThis, [handle]);

      return;
  }
}

function removeRunWhenDone(run: RunLeftWork): void {
  if (!run.bodyDone || run.pending.size > 0 || run.pieces.size > 0) {
    return;
  }

  runs.delete(run.runToken);
}

/** Ends the piece `pieceId` of `run`: the run waits for its timer no longer. */
function endPiece(run: RunLeftWork, pieceId: bigint): void {
  run.pieces.delete(pieceId);
  unwrapSync("hostWorkEnd", () => getAddon().hostWorkEnd(run.runToken, pieceId));
  removeRunWhenDone(run);
}

/** The timer `timer` ended: it leaves its run, and the two tables that find a timer by what a body gives to
 * `clearTimeout`. */
function endTimer(timer: LeftTimer): void {
  const { run, place } = timer;

  timer.place = { kind: "ENDED" };
  timersByHandle.delete(timer.handle);

  if (timer.number !== null) {
    timersByNumber.delete(timer.number);
  }

  switch (place.kind) {
    case "WITH_BODY":
      run.pending.delete(timer);

      return;
    case "HELD":
      endPiece(run, place.pieceId);

      return;
    case "DETACHED":
    case "ENDED":
      return;
  }
}

function clearTimer(timer: LeftTimer): void {
  clearOriginal(timer.kind, timer.handle);
  endTimer(timer);
}

function endTimerByHandle(handle: unknown): void {
  const timer = typeof handle === "number" || typeof handle === "string" ? timersByNumber.get(Number(handle)) : timersByHandle.get(handle);

  if (timer !== undefined) {
    endTimer(timer);
  }
}

/** Runs `seen` at each call of the method `name` of `handle`, before the method; the method keeps what it does. */
function beforeMethod(handle: object, name: string | symbol, seen: () => void): void {
  const method: unknown = Reflect.get(handle, name);

  if (!isCallback(method)) {
    return;
  }

  const watched = (...args: unknown[]): unknown => {
    seen();

    return Reflect.apply(method, handle, args);
  };

  Object.defineProperty(handle, name, { value: watched, configurable: true, enumerable: false, writable: true });
}

/** Sees what the body does with the handle of `timer` itself: `close()` and `[Symbol.dispose]()` end the timer with no
 * call of `clearTimeout`, `refresh()` starts it again, and the number of the handle stands for it in `clearTimeout`. */
function watchHandle(timer: LeftTimer): void {
  const { handle } = timer;

  if (typeof handle !== "object" || handle === null) {
    return;
  }

  for (const ending of ["close", Symbol.dispose]) {
    beforeMethod(handle, ending, () => {
      endTimer(timer);
    });
  }

  beforeMethod(handle, "refresh", () => {
    timer.startedAgain = true;
  });

  const toNumber: unknown = Reflect.get(handle, Symbol.toPrimitive);

  if (!isCallback(toNumber)) {
    return;
  }

  const numbered = (...args: unknown[]): unknown => {
    const number: unknown = Reflect.apply(toNumber, handle, args);

    if (typeof number === "number" && timer.place.kind !== "ENDED") {
      timer.number = number;
      timersByNumber.set(number, timer);
    }

    return number;
  };

  Object.defineProperty(handle, Symbol.toPrimitive, { value: numbered, configurable: true, enumerable: false, writable: true });
}

/** Whether the program marked the timer of `handle` with `unref()`. */
function isUnrefed(handle: unknown): boolean {
  if (typeof handle !== "object" || handle === null) {
    return false;
  }

  const hasRef: unknown = Reflect.get(handle, "hasRef");

  return isCallback(hasRef) && Reflect.apply(hasRef, handle, []) === false;
}

/** Follows the mark of `unref()` of a timer after the body settled. Before that, the mark is read once, at the settle. */
function watchMark(timer: LeftTimer): void {
  const { handle } = timer;

  if (typeof handle !== "object" || handle === null) {
    return;
  }

  beforeMethod(handle, "unref", () => {
    const { place } = timer;

    if (place.kind === "HELD") {
      timer.place = { kind: "DETACHED" };
      endPiece(timer.run, place.pieceId);
    }
  });
  beforeMethod(handle, "ref", () => {
    if (timer.place.kind !== "DETACHED") {
      return;
    }

    switch (holdTimer(timer)) {
      case "registered":
      case "runOver":
        return;
      case "runEnding":
      case "tooMuchWork":
        clearTimer(timer);

        return;
    }
  });
}

/** Asks the run of `timer`, whose body settled, to wait for the timer: `HELD` when the run takes it, else unchanged. */
function holdTimer(timer: LeftTimer): NativeHostWorkRegistration["kind"] {
  const { run, kind } = timer;
  const registration = unwrapSync("hostWorkRegister", () => getAddon().hostWorkRegister(run.runToken, kind));

  if (registration.kind === "registered") {
    timer.place = { kind: "HELD", pieceId: registration.pieceId };
    run.pieces.set(registration.pieceId, timer);
    // The run left the table when its body settled with no timer alive. The core takes work until it has the answer of
    // the body, so a detached part of the body can bring the run back.
    runs.set(run.runToken, run);
  }

  return registration.kind;
}

/** Tracks the timer `handle`, which the program creates now in the context of `run`. `undefined`: it is not tracked. */
function startTracking(run: RunLeftWork, kind: TimerKind, handle: unknown): LeftTimer | undefined {
  const timer: LeftTimer = { run, kind, handle, place: { kind: "WITH_BODY" }, number: null, startedAgain: false };

  if (!run.bodyDone) {
    run.pending.add(timer);
    timersByHandle.set(handle, timer);
    watchHandle(timer);

    return timer;
  }

  timer.place = { kind: "DETACHED" };

  switch (holdTimer(timer)) {
    case "registered":
      timersByHandle.set(handle, timer);
      watchHandle(timer);
      watchMark(timer);

      return timer;
    case "runOver":
      return undefined;
    case "runEnding":
    case "tooMuchWork":
      // The program can mark the timer only after it has the handle, and a timer never runs before the next microtask.
      queueMicrotask(() => {
        if (!isUnrefed(handle)) {
          clearOriginal(kind, handle);
        }
      });

      return undefined;
  }
}

/** The body of `run` settled: the run waits for its pending timers from now on. */
function adoptPendingTimers(run: RunLeftWork): void {
  const pending = [...run.pending];

  run.pending.clear();
  run.bodyDone = true;

  for (const timer of pending) {
    timer.place = { kind: "DETACHED" };
    watchMark(timer);

    if (isUnrefed(timer.handle)) {
      continue;
    }

    switch (holdTimer(timer)) {
      case "registered":
      case "tooMuchWork":
        break;
      case "runEnding":
      case "runOver":
        clearTimer(timer);
        break;
    }
  }

  removeRunWhenDone(run);
}

function stopTimers(runToken: bigint, pieceId: bigint): void {
  const timer = runs.get(runToken)?.pieces.get(pieceId);

  if (timer !== undefined) {
    clearTimer(timer);
  }
}

function copyTimerProperties(from: object, to: object): void {
  for (const key of Reflect.ownKeys(from)) {
    if (
      typeof key === "string" &&
      (key === "length" || key === "name" || key === "arguments" || key === "caller" || key === "prototype")
    ) {
      continue;
    }

    const descriptor = Object.getOwnPropertyDescriptor(from, key);

    if (descriptor !== undefined) {
      Object.defineProperty(to, key, descriptor);
    }
  }
}

/** The callback of a one-shot timer. The timer ends with its callback, unless the callback started it again. */
function timeoutCallback(
  state: RunLeftWork,
  callback: (...args: unknown[]) => unknown,
  timerRef: { timer: LeftTimer | undefined },
): (...args: unknown[]) => unknown {
  return function (this: unknown, ...callbackArgs: unknown[]): unknown {
    const { timer } = timerRef;

    if (timer !== undefined) {
      timer.startedAgain = false;
    }

    try {
      return storage.run(state, () => Reflect.apply(callback, this, callbackArgs));
    } finally {
      if (timer !== undefined && !timer.startedAgain) {
        endTimer(timer);
      }
    }
  };
}

function isCallback(value: unknown): value is (...args: unknown[]) => unknown {
  return typeof value === "function";
}

function installTimers(): void {
  const timers: OriginalTimers = {
    setTimeout: globalThis.setTimeout,
    clearTimeout: globalThis.clearTimeout,
    setInterval: globalThis.setInterval,
    clearInterval: globalThis.clearInterval,
    setImmediate: globalThis.setImmediate,
    clearImmediate: globalThis.clearImmediate,
  };

  originals = timers;

  const patchedSetTimeout = (...args: unknown[]): unknown => {
    const state = storage.getStore();
    const callback = args[0];

    if (state === undefined || !isCallback(callback)) {
      return Reflect.apply(timers.setTimeout, globalThis, args);
    }

    const timerRef: { timer: LeftTimer | undefined } = { timer: undefined };
    const wrapped = timeoutCallback(state, callback, timerRef);
    const handle: unknown = Reflect.apply(timers.setTimeout, globalThis, [wrapped, ...args.slice(1)]);

    timerRef.timer = startTracking(state, "setTimeout", handle);

    return handle;
  };

  const patchedSetInterval = (...args: unknown[]): unknown => {
    const state = storage.getStore();
    const callback = args[0];

    if (state === undefined || !isCallback(callback)) {
      return Reflect.apply(timers.setInterval, globalThis, args);
    }

    const wrapped = function (this: unknown, ...callbackArgs: unknown[]): unknown {
      return storage.run(state, () => Reflect.apply(callback, this, callbackArgs));
    };

    const handle: unknown = Reflect.apply(timers.setInterval, globalThis, [wrapped, ...args.slice(1)]);

    startTracking(state, "setInterval", handle);

    return handle;
  };

  const patchedSetImmediate = (...args: unknown[]): unknown => {
    const state = storage.getStore();
    const callback = args[0];

    if (state === undefined || !isCallback(callback)) {
      return Reflect.apply(timers.setImmediate, globalThis, args);
    }

    const timerRef: { timer: LeftTimer | undefined } = { timer: undefined };
    const wrapped = timeoutCallback(state, callback, timerRef);
    const handle: unknown = Reflect.apply(timers.setImmediate, globalThis, [wrapped, ...args.slice(1)]);

    timerRef.timer = startTracking(state, "setImmediate", handle);

    return handle;
  };

  const patchedClearTimeout = (handle: unknown): void => {
    endTimerByHandle(handle);
    Reflect.apply(timers.clearTimeout, globalThis, [handle]);
  };

  const patchedClearInterval = (handle: unknown): void => {
    endTimerByHandle(handle);
    Reflect.apply(timers.clearInterval, globalThis, [handle]);
  };

  const patchedClearImmediate = (handle: unknown): void => {
    endTimerByHandle(handle);
    Reflect.apply(timers.clearImmediate, globalThis, [handle]);
  };

  copyTimerProperties(timers.setTimeout, patchedSetTimeout);
  copyTimerProperties(timers.setInterval, patchedSetInterval);
  copyTimerProperties(timers.setImmediate, patchedSetImmediate);
  copyTimerProperties(timers.clearTimeout, patchedClearTimeout);
  copyTimerProperties(timers.clearInterval, patchedClearInterval);
  copyTimerProperties(timers.clearImmediate, patchedClearImmediate);
  Reflect.set(globalThis, "setTimeout", patchedSetTimeout);
  Reflect.set(globalThis, "clearTimeout", patchedClearTimeout);
  Reflect.set(globalThis, "setInterval", patchedSetInterval);
  Reflect.set(globalThis, "clearInterval", patchedClearInterval);
  Reflect.set(globalThis, "setImmediate", patchedSetImmediate);
  Reflect.set(globalThis, "clearImmediate", patchedClearImmediate);
}

function ensureInstalled(): void {
  if (installed) {
    return;
  }

  const addon = getAddon();

  unwrapSync("setHostWorkStop", () => addon.setHostWorkStop(stopTimers));
  installTimers();
  installed = true;
}

/**
 * Run one body in the context of the host-held work of its run. Timers created while the body runs are kept locally and
 * registered as host-held work when the body's promise settles; timers created after that settle register at creation.
 * `runToken` absent (a body that is no work of a run or of a wake-up, for example the stand-in of a queued task) runs
 * `body` with no tracking.
 */
export async function withLeftWork<T>(
  runToken: bigint | null | undefined,
  body: () => Promise<T>,
): Promise<T> {
  if (runToken === null || runToken === undefined) {
    return body();
  }

  ensureInstalled();

  const state: RunLeftWork = {
    runToken,
    bodyDone: false,
    pending: new Set(),
    pieces: new Map(),
  };

  runs.set(runToken, state);

  try {
    return await storage.run(state, body);
  } finally {
    adoptPendingTimers(state);
  }
}
