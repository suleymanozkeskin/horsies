// A Node process of `loop_marks.test.ts`: bodies mark themselves with the hooks of Node itself, and each of them looks
// after each wait whether the memory names it. Writes what it saw as one line of JSON on stdout.
//
// Another user of `async_hooks` starts and stops beside the bodies: Node then installs its own Promise hooks again, after
// those of the package.

import { createHook } from "node:async_hooks";
import { readFile } from "node:fs";

import { hookContinuations, promiseHooksSeeTheContext } from "../../perennial/src/engine/continuation_hooks.ts";
import { loopMarksOn, runtimeCulpritMethod } from "../../perennial/src/engine/loop_marks.ts";
import { LoopTurns } from "../../perennial/src/engine/loop_turns.ts";
import { holderMemory } from "./holder_memory.ts";

/** What the process saw, as the test reads it. */
export interface ContinuationMarksSeen {
  readonly checks: number;
  /** The checks that found another holder than the code that ran. */
  readonly wrong: number;
  readonly callsOfTheAddon: number;
  readonly promiseHooksSeeTheContext: boolean;
  /** How many times each of 100 awaits is announced, once the process has chosen its hooks. */
  readonly announcementsOfAnAwait: number;
  /** How many times each of 100 callbacks of `setImmediate` is announced then: only `async_hooks` announces one. */
  readonly announcementsOfACallback: number;
  /** The errors of callbacks that no code caught. Node goes on after its handler. */
  readonly uncaught: number;
  /** Whose code the loop runs at the end, when no body runs. */
  readonly atTheEnd: string;
}

const ROUNDS = 20;
const RUN = "0192f3b4-5c6d-7e8f-9a0b-1c2d3e4f5a6b";
const RUNS = [RUN, "0192f3b4-5c6d-7e8f-8a0b-1c2d3e4f5a6c", "ffffffff-ffff-4fff-bfff-ffffffffffff"];

const memory = holderMemory();
const marks = loopMarksOn(memory.native, runtimeCulpritMethod());
const seen = { checks: 0, wrong: 0 };

function check(expected: string): void {
  seen.checks += 1;

  if (memory.holder() !== expected) {
    seen.wrong += 1;
  }
}

function sleep(milliseconds: number): Promise<void> {
  return new Promise((resolve) => {
    setTimeout(resolve, milliseconds);
  });
}

const madeByNobody = sleep(3);

/** Code that waits in each way, and looks for `expected` after each wait. */
async function waits(expected: string): Promise<void> {
  check(expected);

  for (let round = 0; round < ROUNDS; round += 1) {
    await undefined;
    check(expected);
    await sleep(round % 3);
    check(expected);
    await madeByNobody;
    check(expected);
    await Promise.resolve().then(() => {
      check(expected);
    });
    check(expected);
    await Promise.all([sleep(0), Promise.resolve()]);
    check(expected);
  }
}

/** The wrapper of a run that begins in a turn of the loop that code of another run took. Its own code runs for nobody. */
async function beginsInATurnOf(taskRunId: string): Promise<void> {
  const turns = new LoopTurns();

  marks.heldCall({ kind: "taskRun", taskRunId }, true, () => turns.take());

  await new Promise<void>((resolve) => {
    const wrapper = async (): Promise<void> => {
      check("nobody");
      await undefined;
      check("nobody");
      await sleep(0);
      check("nobody");
      resolve();
    };

    turns.add(() => {
      void wrapper();

      return "TAKEN";
    });
  });
}

/** Errors that the callbacks of a run throw into the loop. The marks of these callbacks end with them. */
async function throwsInCallbacksOf(taskRunId: string): Promise<number> {
  let uncaught = 0;

  process.on("uncaughtException", () => {
    uncaught += 1;
  });

  const throws = (): never => {
    throw new Error("no code catches it");
  };

  const starts = [
    () => setTimeout(throws, 0),
    () => setImmediate(throws),
    () => {
      process.nextTick(throws);
    },
    () => {
      readFile(import.meta.filename, throws);
    },
  ];

  for (const start of starts) {
    marks.heldCall({ kind: "taskRun", taskRunId }, true, start);
    await sleep(20);
    check("nobody");
  }

  return uncaught;
}

const COUNTED = 100;

/** How many times this process announces an await, and a callback of `setImmediate`. */
async function announcements(): Promise<{ readonly ofAnAwait: number; readonly ofACallback: number }> {
  let started = 0;

  hookContinuations({
    starts: () => {
      started += 1;
    },
    ends: () => undefined,
  });
  // The process tries one continuation first, and then it has one kind of hooks.
  await sleep(1);
  const beforeTheAwaits = started;

  for (let counted = 0; counted < COUNTED; counted += 1) {
    await undefined;
  }

  const ofAnAwait = (started - beforeTheAwaits) / COUNTED;
  const beforeTheCallbacks = started;

  await new Promise<void>((resolve) => {
    let left = COUNTED;

    const callback = (): void => {
      left -= 1;

      if (left === 0) {
        resolve();
      } else {
        setImmediate(callback);
      }
    };

    setImmediate(callback);
  });

  // The continuation of this await is one announcement more, in each mode.
  return { ofAnAwait, ofACallback: (started - beforeTheCallbacks - 1) / COUNTED };
}

const otherUser = createHook({ init() {} });

setTimeout(() => otherUser.enable(), 5);

setTimeout(() => otherUser.disable(), 15);

const bodies = RUNS.map((taskRunId) => marks.heldCall({ kind: "taskRun", taskRunId }, true, () => waits(`run ${taskRunId}`)));

await Promise.all([...bodies, waits("nobody")]);

await beginsInATurnOf(RUN);

const uncaught = await throwsInCallbacksOf(RUN);
const theySeeIt = await promiseHooksSeeTheContext();
const { ofAnAwait, ofACallback } = await announcements();

const all: ContinuationMarksSeen = {
  ...seen,
  callsOfTheAddon: memory.calls(),
  promiseHooksSeeTheContext: theySeeIt,
  announcementsOfAnAwait: ofAnAwait,
  announcementsOfACallback: ofACallback,
  uncaught,
  atTheEnd: memory.holder(),
};

process.stdout.write(`${JSON.stringify(all)}\n`);
