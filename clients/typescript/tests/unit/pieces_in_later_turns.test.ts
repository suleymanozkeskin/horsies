// The work on a value that a body returned: the bodies that wait for a turn of the loop go before its next piece, and the work
// ends also when bodies come without end.

import assert from "node:assert/strict";
import { describe, test } from "node:test";

import { LoopTurns } from "../../perennial/src/engine/loop_turns.ts";
import { inLaterTurns } from "../../perennial/src/engine/pieces.ts";
import type { Pieces } from "../../perennial/src/engine/pieces.ts";

function holdTheLoop(milliseconds: number): void {
  const until = performance.now() + milliseconds;

  while (performance.now() < until) {
    // The body holds the event loop.
  }
}

/** Work of `count` pieces: it pauses after each one but the last. */
function* work(name: string, count: number, seen: string[]): Pieces<string> {
  for (let piece = 1; piece <= count; piece += 1) {
    seen.push(`${name} ${String(piece)}`);

    if (piece < count) {
      yield;
    }
  }

  return "done";
}

function addStarts(turns: LoopTurns, first: number, last: number, seen: string[]): void {
  for (let start = first; start <= last; start += 1) {
    turns.add(() => {
      seen.push(`start ${String(start)}`);

      return "TAKEN";
    });
  }
}

/** `bodies` bodies that each hold the loop for `milliseconds`, and wait for the next turn as soon as they went on. */
function endlessBodies(turns: LoopTurns, bodies: number, milliseconds: number): { ran: number; stop: () => void } {
  const load = { ran: 0, stopped: false, stop: (): void => { load.stopped = true; } };

  for (let body = 0; body < bodies; body += 1) {
    const goOn = (): void => {
      turns.add(() => {
        load.ran += 1;
        holdTheLoop(milliseconds);

        if (!load.stopped) {
          goOn();
        }

        return "TAKEN";
      });
    };

    goOn();
  }

  return load;
}

describe("the work on a returned value", () => {
  test("goes on after the bodies that wait", async () => {
    const seen: string[] = [];
    const turns = new LoopTurns();
    const first = inLaterTurns(work("piece", 3, seen), () => turns.later());

    await new Promise((resolve) => setImmediate(resolve));
    addStarts(turns, 1, 4, seen);
    assert.equal(await first, "done");
    assert.ok(seen.indexOf("start 4") < seen.indexOf("piece 3"), seen.join(", "));
  });

  test("ends in a time that does not depend on the number of the bodies that wait", async () => {
    const turns = new LoopTurns();
    const load = endlessBodies(turns, 1_000, 1);
    const began = performance.now();

    await inLaterTurns(work("piece", 10, []), () => turns.later());

    const took = performance.now() - began;

    load.stop();
    // One round of the bodies takes a second, and each piece waited for one before.
    assert.ok(took < 1_000, `the work took ${took.toFixed(0)} ms`);
    // The bodies had the larger part of the loop: at least 15 ms before each piece.
    assert.ok(load.ran >= 5 * 9, `${String(load.ran)} bodies ran`);
  });

  test("of many bodies has one place together, so the bodies that wait are not late", async () => {
    const turns = new LoopTurns();

    const pieces = function* (): Pieces<string> {
      for (let piece = 0; piece < 4; piece += 1) {
        holdTheLoop(5);
        yield;
      }

      return "done";
    };

    const works = Array.from({ length: 16 }, () => inLaterTurns(pieces(), () => turns.later()));
    const began = performance.now();

    const started = Promise.all(Array.from({ length: 16 }, () => new Promise<void>((resolve) => {
      turns.add(() => {
        resolve();

        return "TAKEN";
      });
    })));

    await started;

    const waited = performance.now() - began;

    await Promise.all(works);
    // All works together hold the loop for 320 ms. The 16 starts wait for one or two pieces of them.
    assert.ok(waited < 60, `the starts waited ${waited.toFixed(0)} ms`);
  });

  test("shows progress a few times each second, not in each turn", async () => {
    const turns = new LoopTurns();
    const load = endlessBodies(turns, 1, 0);
    const works = 200;
    let shown = 0;

    const began = performance.now();

    await Promise.all(Array.from({ length: works }, () => inLaterTurns(work("piece", 2, []), (showProgress) => turns.later(showProgress), () => {
      shown += 1;
    })));

    const rounds = Math.ceil((performance.now() - began) / 250);

    load.stop();
    // One count after the first piece of each work, and at most one for each work in 250 ms.
    assert.ok(shown >= works, String(shown));
    assert.ok(shown <= works * (1 + rounds), `${String(shown)} counts in ${String(rounds)} rounds`);
  });

  test("ends with the failure of its progress", async () => {
    const turns = new LoopTurns();
    const load = endlessBodies(turns, 1, 1);
    let calls = 0;

    const works = Array.from({ length: 30 }, () => inLaterTurns(work("piece", 2, []), (showProgress) => turns.later(showProgress), () => {
      calls += 1;

      if (calls > 30) {
        throw new Error("the addon is gone");
      }
    }));

    const ends = await Promise.allSettled(works);

    load.stop();
    assert.ok(ends.some((end) => end.status === "rejected"));
    assert.ok(ends.some((end) => end.status === "fulfilled"));
  });

  test("of one piece waits for nobody", async () => {
    const seen: string[] = [];
    const turns = new LoopTurns();

    addStarts(turns, 1, 3, seen);
    assert.equal(await inLaterTurns(work("piece", 1, seen), () => turns.later()), "done");
    assert.deepEqual(seen, ["start 1", "piece 1"]);
  });
});
