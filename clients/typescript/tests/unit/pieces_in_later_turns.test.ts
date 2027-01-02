// The work on a value that a body returned: the bodies that wait for a turn of the loop go before its next piece, and the work
// ends also when bodies come without end.

import assert from "node:assert/strict";
import { describe, test } from "node:test";

import { LoopTurns } from "../../perennial/src/engine/loop_turns.ts";
import { inLaterTurns } from "../../perennial/src/engine/pieces.ts";
import type { Pieces } from "../../perennial/src/engine/pieces.ts";

/** The clock of a queue. It moves only when the code of a test uses time, so each test is exact on a busy machine too. */
class Clock {
  ms = 0;

  readonly now = (): number => this.ms;

  use(milliseconds: number): void {
    this.ms += milliseconds;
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

/** `bodies` bodies that each use the loop for `milliseconds`, and wait for the next turn as soon as they went on. */
function endlessBodies(turns: LoopTurns, clock: Clock, bodies: number, milliseconds: number): { ran: number; stop: () => void } {
  const load = { ran: 0, stopped: false, stop: (): void => { load.stopped = true; } };

  const goOn = (): void => {
    turns.add(() => {
      load.ran += 1;
      clock.use(milliseconds);

      if (!load.stopped) {
        goOn();
      }

      return "TAKEN";
    });
  };

  for (let body = 0; body < bodies; body += 1) {
    goOn();
  }

  return load;
}

/** Work of `count` pieces that each use the loop for 5 ms. */
function* usesTheLoop(clock: Clock, count: number): Pieces<string> {
  for (let piece = 0; piece < count; piece += 1) {
    clock.use(5);
    yield;
  }

  return "done";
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

  for (const bodies of [100, 1_000]) {
    test(`ends in the same time beside ${String(bodies)} bodies that wait all the time`, async () => {
      const clock = new Clock();
      const turns = new LoopTurns(clock.now);
      const load = endlessBodies(turns, clock, bodies, 1);
      const began = clock.ms;

      await inLaterTurns(usesTheLoop(clock, 20), () => turns.later());

      const took = clock.ms - began;

      load.stop();
      // The first turn comes at once, and then one in each 20 ms; a body in its turn can make each of them 1 ms late.
      assert.ok(took >= 5 + 19 * 20 && took <= 5 + 20 * 21, `the work took ${String(took)} ms`);
      // The rest of the time is for the bodies.
      assert.ok(load.ran >= took - 20 * 5, `${String(load.ran)} bodies ran in ${String(took)} ms`);
    });
  }

  test("of many bodies has one place together, so the bodies that wait are not late", async () => {
    const clock = new Clock();
    const turns = new LoopTurns(clock.now);
    const works = Array.from({ length: 16 }, () => inLaterTurns(usesTheLoop(clock, 4), () => turns.later()));
    const began = clock.ms;

    await Promise.all(Array.from({ length: 16 }, () => new Promise<void>((resolve) => {
      turns.add(() => {
        resolve();

        return "TAKEN";
      });
    })));

    const waited = clock.ms - began;

    await Promise.all(works);
    assert.equal(clock.ms, 16 * 4 * 5);
    // The 16 bodies use no time themselves, so no second piece is due before the last of them went on.
    assert.ok(waited <= 5, `the bodies waited ${String(waited)} ms`);
  });

  test("shows progress once in 250 ms while it waits, not in each turn", async () => {
    const clock = new Clock();
    const turns = new LoopTurns(clock.now);
    const load = endlessBodies(turns, clock, 1, 1);
    const works = 50;
    let shown = 0;
    const began = clock.ms;

    await Promise.all(Array.from({ length: works }, () => inLaterTurns(work("piece", 2, []), (showProgress) => turns.later(showProgress), () => {
      shown += 1;
    })));

    load.stop();

    const rounds = Math.ceil((clock.ms - began) / 250);

    // One count after the first piece of each work, and then one in each round for each work that still waits.
    assert.ok(rounds >= 4, String(rounds));
    assert.ok(shown > works && shown <= works * rounds, `${String(shown)} counts in ${String(rounds)} rounds`);
  });

  test("ends with the failure of its progress", async () => {
    const clock = new Clock();
    const turns = new LoopTurns(clock.now);
    const load = endlessBodies(turns, clock, 1, 1);
    let calls = 0;

    const works = Array.from({ length: 30 }, () => inLaterTurns(work("piece", 2, []), (showProgress) => turns.later(showProgress), () => {
      calls += 1;

      if (calls > 30) {
        throw new Error("the addon is gone");
      }
    }));

    const ends = await Promise.allSettled(works);

    load.stop();
    // The works whose turn came before 250 ms ended; the others failed.
    const done = ends.filter((end) => end.status === "fulfilled").length;

    assert.ok(done >= 12 && done <= 14, String(done));
  });

  test("of one piece waits for nobody", async () => {
    const seen: string[] = [];
    const turns = new LoopTurns();

    addStarts(turns, 1, 3, seen);
    assert.equal(await inLaterTurns(work("piece", 1, seen), () => turns.later()), "done");
    assert.deepEqual(seen, ["start 1", "piece 1"]);
  });
});
