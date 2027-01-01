// Two calls around each continuation of this process on Node: around the code after an `await`, and around a callback of
// `then`. Each call runs in the async context of the continuation, as `AsyncLocalStorage` gives it.
//
// Node announces a continuation in two ways:
// - The Promise hooks of V8 (`v8.promiseHooks`) cost little. They run in the context of the continuation when Node keeps the
//   context in V8, which is its default. With the flag `--no-async-context-frame` Node keeps the context on the resources of
//   `async_hooks`, and a Promise hook can run before Node sets it.
// - `async_hooks` runs in the context in each mode of Node, and costs more for each continuation. It also announces the
//   callbacks of timers and of I/O.
//
// So `async_hooks` makes the calls first. One continuation tries whether the Promise hooks see its context, and when they do,
// they take over. Both run until the process ends.

import { AsyncLocalStorage, createHook } from "node:async_hooks";
import * as v8 from "node:v8";

/** What runs before and after a continuation. The continuation in which the calls begin has an end and no start. */
export interface ContinuationCalls {
  starts(): void;
  ends(): void;
}

/** Whether the Promise hooks of this process run in the async context of the continuation that they announce. One
 * continuation tries it. */
export async function promiseHooksSeeTheContext(): Promise<boolean> {
  const context = new AsyncLocalStorage<true>();
  const seen = { atStart: false, atEnd: false };
  const trial = { startSaw: false, runs: false };

  const stop = v8.promiseHooks.createHook({
    before: () => {
      trial.startSaw = context.getStore() === true;
    },
    after: () => {
      if (trial.runs) {
        seen.atEnd = context.getStore() === true;
        trial.runs = false;
      }
    },
  });

  await context.run(true, async () => {
    await undefined;
    seen.atStart = trial.startSaw;
    trial.runs = true;
  });
  Reflect.apply(stop, undefined, []);

  return seen.atStart && seen.atEnd;
}

/** Makes the two calls around each continuation of this process, until it ends. */
export function hookContinuations({ starts, ends }: ContinuationCalls): void {
  const inEachMode = createHook({ before: starts, after: ends }).enable();

  void promiseHooksSeeTheContext().then((theyDo) => {
    if (theyDo) {
      // `async_hooks` announced the start of this continuation, and the Promise hooks announce its end.
      inEachMode.disable();
      v8.promiseHooks.createHook({ before: starts, after: ends });
    }
  });
}
