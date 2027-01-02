// The turns of one event loop: one start of a body, or one answer, for each turn, in the order in which they come.

import assert from "node:assert/strict";
import { AsyncLocalStorage } from "node:async_hooks";
import { describe, test } from "node:test";

import { LoopTurns, type TurnUse } from "../../perennial/src/engine/loop_turns.ts";

const nextTurn = (): Promise<void> => new Promise((resolve) => setImmediate(resolve));

describe("the turns of a loop", () => {
  test("a start that comes alone runs at once", async () => {
    const turns = new LoopTurns();
    const seen: number[] = [];

    for (const number of [0, 1, 2]) {
      turns.add(() => {
        seen.push(number);

        return "TAKEN";
      });
      assert.equal(seen.length, number + 1);
      await nextTurn();
      await nextTurn();
    }
  });

  test("starts that come together get one turn each, in their order", async () => {
    const turns = new LoopTurns();
    const seen: number[] = [];
    let startsInTheTurn = 0;

    for (let number = 0; number < 1_000; number += 1) {
      turns.add(() => {
        startsInTheTurn += 1;
        assert.equal(startsInTheTurn, 1);
        setImmediate(() => {
          startsInTheTurn = 0;
        });
        seen.push(number);

        return "TAKEN";
      });
    }

    assert.deepEqual(seen, [0]);

    while (seen.length < 1_000) {
      await nextTurn();
    }

    assert.deepEqual(seen, Array.from({ length: 1_000 }, (_unused, number) => number));
  });

  test("a start that starts nothing gives its turn to the next one", async () => {
    const turns = new LoopTurns();
    const seen: string[] = [];
    const plan: readonly (readonly [string, TurnUse])[] = [["a", "NOT_TAKEN"], ["b", "TAKEN"], ["c", "NOT_TAKEN"], ["d", "NOT_TAKEN"], ["e", "TAKEN"]];

    for (const [name, end] of plan) {
      turns.add(() => {
        seen.push(name);

        return end;
      });
    }

    assert.deepEqual(seen, ["a", "b"]);
    await nextTurn();
    await nextTurn();
    assert.deepEqual(seen, ["a", "b", "c", "d", "e"]);
  });

  test("a step that waits already is a defect of the caller", () => {
    const turns = new LoopTurns();
    const step = (): TurnUse => "TAKEN";

    turns.add(step);
    turns.add(step);
    assert.throws(() => {
      turns.add(step);
    }, /THE_STEP_WAITS_ALREADY/);
  });

  test("the steps go on when a test runner replaced the global timers before the import", async () => {
    const real = globalThis.setImmediate;

    // The fake of a test runner: it calls nothing until the test moves its clock.
    Reflect.set(globalThis, "setImmediate", () => 0);

    try {
      const { LoopTurns: Fresh } = await import(`../../perennial/src/engine/loop_turns.ts?fake=${String(Date.now())}`) as { LoopTurns: typeof LoopTurns };
      const turns = new Fresh();
      const seen: number[] = [];

      for (const number of [0, 1, 2]) {
        turns.add(() => {
          seen.push(number);

          return "TAKEN";
        });
      }

      for (let turn = 0; turn < 5; turn += 1) {
        await new Promise((resolve) => real(resolve));
      }

      assert.deepEqual(seen, [0, 1, 2]);
    } finally {
      globalThis.setImmediate = real;
    }
  });

  test("a timer fires while starts wait", async () => {
    const turns = new LoopTurns();
    let started = 0;
    let startedAtTheTimer = 0;

    const timer = new Promise<void>((resolve) => {
      setTimeout(() => {
        startedAtTheTimer = started;
        resolve();
      }, 20);
    });

    for (let number = 0; number < 100; number += 1) {
      turns.add(() => {
        const until = performance.now() + 2;

        while (performance.now() < until) {
          // The body holds the event loop.
        }

        started += 1;

        return "TAKEN";
      });
    }

    await timer;
    assert.ok(startedAtTheTimer < 100, `the timer waited for all of the ${String(startedAtTheTimer)} bodies`);
  });

  test("code of another run does not get the async context of the code that took the turn", async () => {
    const turns = new LoopTurns();
    const keptByARun = new AsyncLocalStorage<string>();
    const seen: (string | undefined)[] = [];

    const startOfAnotherRun = (): TurnUse => {
      seen.push(keptByARun.getStore());

      return "TAKEN";
    };

    keptByARun.run("of one run", () => turns.take());
    turns.add(startOfAnotherRun);
    await nextTurn();
    await nextTurn();
    assert.deepEqual(seen, [undefined]);

    const piece = keptByARun.run("of one run", async () => {
      await turns.later();

      return keptByARun.getStore();
    });

    turns.add(startOfAnotherRun);
    assert.equal(await piece, "of one run", "the code that took the turn keeps its own context");
    await nextTurn();
    assert.deepEqual(seen, [undefined, undefined]);
  });

  test("code that takes a turn alone goes on at once", async () => {
    const turns = new LoopTurns();

    assert.equal(turns.take(), undefined);
    await nextTurn();
    await nextTurn();
    assert.equal(turns.take(), undefined);
  });

  test("starts and answers that come together share the turns, in their order", async () => {
    const turns = new LoopTurns();
    const seen: string[] = [];
    const turnOf = new Map<string, number>();
    let turn = 0;
    let counts = true;

    // Its callback comes first in each turn: it asks for the next turn before any step does.
    const count = (): void => {
      turn += 1;

      if (counts) {
        setImmediate(count);
      }
    };

    setImmediate(count);

    const note = (name: string): void => {
      seen.push(name);
      turnOf.set(name, turn);
    };

    const answer = async (name: string): Promise<void> => {
      await turns.take();
      note(name);
    };

    const start = (name: string): void => {
      turns.add(() => {
        note(name);

        return "TAKEN";
      });
    };

    start("a");

    const answers = [answer("b"), answer("c")];

    start("d");
    answers.push(answer("e"));
    await Promise.all(answers);
    counts = false;
    assert.deepEqual(seen, ["a", "b", "c", "d", "e"]);
    assert.equal(new Set(turnOf.values()).size, 5, JSON.stringify([...turnOf]));
  });
});
