// The starts of bodies on one event loop: one start for each turn, in the order of their calls.

import assert from "node:assert/strict";
import { describe, test } from "node:test";

import { BodyStarts, type StartEnd } from "../../perennial/src/engine/body_starts.ts";

const nextTurn = (): Promise<void> => new Promise((resolve) => setImmediate(resolve));

describe("the starts of bodies", () => {
  test("a start that comes alone runs at once", async () => {
    const starts = new BodyStarts();
    const seen: number[] = [];

    for (const number of [0, 1, 2]) {
      starts.add(() => {
        seen.push(number);

        return "STARTED";
      });
      assert.equal(seen.length, number + 1);
      await nextTurn();
      await nextTurn();
    }
  });

  test("starts that come together get one turn each, in their order", async () => {
    const starts = new BodyStarts();
    const seen: number[] = [];
    let startsInTheTurn = 0;

    for (let number = 0; number < 1_000; number += 1) {
      starts.add(() => {
        startsInTheTurn += 1;
        assert.equal(startsInTheTurn, 1);
        setImmediate(() => {
          startsInTheTurn = 0;
        });
        seen.push(number);

        return "STARTED";
      });
    }

    assert.deepEqual(seen, [0]);

    while (seen.length < 1_000) {
      await nextTurn();
    }

    assert.deepEqual(seen, Array.from({ length: 1_000 }, (_unused, number) => number));
  });

  test("a start that starts nothing gives its turn to the next one", async () => {
    const starts = new BodyStarts();
    const seen: string[] = [];
    const plan: readonly (readonly [string, StartEnd])[] = [["a", "NOT_STARTED"], ["b", "STARTED"], ["c", "NOT_STARTED"], ["d", "NOT_STARTED"], ["e", "STARTED"]];

    for (const [name, end] of plan) {
      starts.add(() => {
        seen.push(name);

        return end;
      });
    }

    assert.deepEqual(seen, ["a", "b"]);
    await nextTurn();
    await nextTurn();
    assert.deepEqual(seen, ["a", "b", "c", "d", "e"]);
  });

  test("a timer fires while starts wait", async () => {
    const starts = new BodyStarts();
    let started = 0;
    let startedAtTheTimer = 0;

    const timer = new Promise<void>((resolve) => {
      setTimeout(() => {
        startedAtTheTimer = started;
        resolve();
      }, 20);
    });

    for (let number = 0; number < 100; number += 1) {
      starts.add(() => {
        const until = performance.now() + 2;

        while (performance.now() < until) {
          // The body holds the event loop.
        }

        started += 1;

        return "STARTED";
      });
    }

    await timer;
    assert.ok(startedAtTheTimer < 100, `the timer waited for all of the ${String(startedAtTheTimer)} bodies`);
  });
});
