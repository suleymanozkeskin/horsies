// A Node process of `loop_marks.test.ts`: bodies mark themselves with the hooks of Node itself, and each of them looks
// after each wait whether the memory names it. Writes what it saw as one line of JSON on stdout.
//
// Another user of `async_hooks` starts and stops beside the bodies: Node then installs its own Promise hooks again, after
// those of the package.

import { createHook } from "node:async_hooks";

import { hookContinuations, promiseHooksSeeTheContext } from "../../perennial/src/engine/continuation_hooks.ts";
import { loopMarksOn, runtimeCulpritMethod } from "../../perennial/src/engine/loop_marks.ts";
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
  /** Whose code the loop runs at the end, when no body runs. */
  readonly atTheEnd: string;
}

const ROUNDS = 20;
const RUNS = ["0192f3b4-5c6d-7e8f-9a0b-1c2d3e4f5a6b", "0192f3b4-5c6d-7e8f-8a0b-1c2d3e4f5a6c", "ffffffff-ffff-4fff-bfff-ffffffffffff"];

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

const COUNTED_AWAITS = 100;

async function announcementsOfAnAwait(): Promise<number> {
  let started = 0;

  hookContinuations({
    starts: () => {
      started += 1;
    },
    ends: () => undefined,
  });
  // The process tries one continuation first, and then it has one kind of hooks.
  await sleep(1);
  const before = started;

  for (let counted = 0; counted < COUNTED_AWAITS; counted += 1) {
    await undefined;
  }

  return (started - before) / COUNTED_AWAITS;
}

const otherUser = createHook({ init() {} });

setTimeout(() => otherUser.enable(), 5);

setTimeout(() => otherUser.disable(), 15);

const bodies = RUNS.map((taskRunId) => marks.heldCall({ kind: "taskRun", taskRunId }, true, () => waits(`run ${taskRunId}`)));

await Promise.all([...bodies, waits("nobody")]);

const theySeeIt = await promiseHooksSeeTheContext();
const announcements = await announcementsOfAnAwait();

const all: ContinuationMarksSeen = {
  ...seen,
  callsOfTheAddon: memory.calls(),
  promiseHooksSeeTheContext: theySeeIt,
  announcementsOfAnAwait: announcements,
  atTheEnd: memory.holder(),
};

process.stdout.write(`${JSON.stringify(all)}\n`);
