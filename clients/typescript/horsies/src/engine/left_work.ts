// The work that an async task body leaves behind on its event loop.
//
// An async attempt ends only when its body and every timer that it started have ended (the left work of the attempt).
// The core child host owns that rule: it waits for the work of the run, then asks it to stop in cancel rounds, and
// reports what stays alive. Work that runs on the host's event loop is known to the core only when the host registers
// it as host-held work of the run (`RunHandle::register_host_work`). This module does that registration for TypeScript.
//
// - A run marks the JavaScript async context of its body (`AsyncLocalStorage`): every timer that the body creates, and
//   every timer that such a timer's callback creates, runs in that context.
// - While the body runs, the timers that it creates are kept in the run state of this module; no native call is made.
//   A timer that ends or is cleared while the body runs leaves that state at once.
// - When the body's promise settles, before the body's answer reaches the core, the module registers one piece of
//   host-held work of the run for each timer still pending. The core then sees the left work when the body returns.
// - After the body's promise settled, a timer that a left timer's callback creates registers its piece at creation,
//   before the creating timer ends its own piece. The run's work set is never empty between them.
// - A one-shot timer ends its piece after its callback returns. An interval ends its piece when its callback is cleared
//   (`clearInterval`, `clearTimeout`) or when a cancel round clears it.
// - Each cancel round of the core asks every piece to stop: the watcher of the piece clears its timer on the loop
//   thread, once per round. A cleared timer cannot swallow a cancel: the first round ends it.
//
// What is tracked: `setTimeout`, `setInterval` and `setImmediate` created in the body's `AsyncLocalStorage` context,
// and timers that those timers' callbacks create (the context follows them). What is not tracked: promises and
// microtasks, async I/O callbacks, a timer created outside the context, and a timer that a callback creates after the
// run ended. Work of a `SHARED_THREAD` body (a worker-thread seat) is not tracked: its body runs on its own thread and
// the core has no run work set for it.
//
// A timer that the core refuses as work (the run ended, or it holds the most work that a run may hold) is cleared at
// once only when it was created after the body's promise settled. A timer created while the body ran is not cleared
// by this module when registration is refused: it stays running untracked. A timer that the body awaits is therefore
// never cleared by the tracker.

import { AsyncLocalStorage } from "node:async_hooks";

import { getAddon, unwrapSync } from "./bridge.ts";

type TimerKind = "setTimeout" | "setInterval" | "setImmediate";

interface LeftTimer {
  readonly runToken: bigint;
  readonly kind: TimerKind;
  readonly handle: unknown;
  pieceId: bigint | null;
  ended: boolean;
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
const runs = new Map<bigint, RunLeftWork>();
const timersByHandle = new Map<unknown, LeftTimer>();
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

function removeRunWhenDone(state: RunLeftWork): void {
  if (!state.bodyDone || state.pending.size > 0 || state.pieces.size > 0) {
    return;
  }

  runs.delete(state.runToken);
}

function endTimer(timer: LeftTimer): void {
  if (timer.ended) {
    return;
  }

  timer.ended = true;
  const state = runs.get(timer.runToken);

  if (state !== undefined) {
    state.pending.delete(timer);

    if (timer.pieceId !== null) {
      state.pieces.delete(timer.pieceId);
    }
  }

  timersByHandle.delete(timer.handle);

  const pieceId = timer.pieceId;

  if (pieceId !== null) {
    unwrapSync("hostWorkEnd", () => getAddon().hostWorkEnd(timer.runToken, pieceId));
  }

  if (state !== undefined) {
    removeRunWhenDone(state);
  }
}

function endTimerByHandle(handle: unknown): void {
  const timer = timersByHandle.get(handle);

  if (timer !== undefined) {
    endTimer(timer);
  }
}

function registerPiece(state: RunLeftWork, kind: TimerKind): bigint | null {
  return unwrapSync("hostWorkRegister", () => getAddon().hostWorkRegister(state.runToken, kind));
}

function startTracking(state: RunLeftWork, kind: TimerKind, handle: unknown): LeftTimer | undefined {
  const timer: LeftTimer = { runToken: state.runToken, kind, handle, pieceId: null, ended: false };

  if (!state.bodyDone) {
    state.pending.add(timer);
    timersByHandle.set(handle, timer);

    return timer;
  }

  const pieceId = registerPiece(state, kind);

  if (pieceId === null) {
    clearOriginal(kind, handle);

    return undefined;
  }

  timer.pieceId = pieceId;
  state.pieces.set(pieceId, timer);
  timersByHandle.set(handle, timer);

  return timer;
}

function adoptPendingTimers(state: RunLeftWork): void {
  const pending = [...state.pending];

  state.pending.clear();

  for (const timer of pending) {
    if (timer.ended) {
      continue;
    }

    const pieceId = registerPiece(state, timer.kind);

    if (pieceId === null) {
      timersByHandle.delete(timer.handle);
      continue;
    }

    timer.pieceId = pieceId;
    state.pieces.set(pieceId, timer);
  }

  state.bodyDone = true;
  removeRunWhenDone(state);
}

function stopTimers(runToken: bigint, pieceId: bigint): void {
  const timer = runs.get(runToken)?.pieces.get(pieceId);

  if (timer === undefined) {
    return;
  }

  clearOriginal(timer.kind, timer.handle);
  endTimer(timer);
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

function timeoutCallback(
  state: RunLeftWork,
  callback: (...args: unknown[]) => unknown,
  timerRef: { timer: LeftTimer | undefined },
): (...args: unknown[]) => unknown {
  return function (this: unknown, ...callbackArgs: unknown[]): unknown {
    try {
      return storage.run(state, () => Reflect.apply(callback, this, callbackArgs));
    } finally {
      if (timerRef.timer !== undefined) {
        endTimer(timerRef.timer);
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
 * Run one async task body in the context of the host-held work of its run. Timers created while the body runs are
 * kept locally and registered as host-held work when the body's promise settles; timers created after that settle
 * register at creation. `runToken` absent (a body outside a run, for example a seat worker thread) runs `body` with
 * no tracking.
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
