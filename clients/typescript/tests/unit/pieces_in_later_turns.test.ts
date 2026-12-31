// The work on a value that a body returned: the bodies that wait for a turn of the loop go before its next piece.

import assert from "node:assert/strict";
import { describe, test } from "node:test";

import { LoopTurns } from "../../perennial/src/engine/loop_turns.ts";
import { inLaterTurns } from "../../perennial/src/engine/pieces.ts";
import type { Pieces } from "../../perennial/src/engine/pieces.ts";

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

describe("the work on a returned value", () => {
  test("goes on after the bodies that wait, and counts each turn", async () => {
    const seen: string[] = [];
    const turns = new LoopTurns();
    let counted = 0;

    addStarts(turns, 1, 4, seen);

    const end = await inLaterTurns(work("piece", 3, seen), () => turns.later(), () => {
      counted += 1;
    });

    assert.equal(end, "done");
    assert.deepEqual(seen, ["start 1", "piece 1", "start 2", "start 3", "start 4", "piece 2", "piece 3"]);
    assert.ok(counted >= 4, `${String(counted)} turns counted`);
  });

  test("goes on while more and more bodies come", async () => {
    const seen: string[] = [];
    const turns = new LoopTurns();
    let ended = false;

    const comes = (): void => {
      turns.add(() => {
        seen.push("start");

        return "TAKEN";
      });

      if (!ended) {
        setImmediate(comes);
      }
    };

    comes();
    assert.equal(await inLaterTurns(work("piece", 5, seen), () => turns.later()), "done");
    ended = true;
    assert.ok(seen.length > 5);
  });

  test("of many bodies lets each start wait for one round of pieces, not more", async () => {
    const seen: string[] = [];
    const turns = new LoopTurns();
    const works = Array.from({ length: 10 }, (_unused, index) => inLaterTurns(work(`work ${String(index)}`, 20, seen), () => turns.later()));

    addStarts(turns, 1, 5, seen);
    await Promise.all(works);
    // The first pieces, then one round behind the turns that were asked for, then every start.
    assert.ok(seen.indexOf("start 5") < 10 + 10 + 10 + 5, seen.slice(0, 60).join(", "));
  });

  test("of one piece waits for nobody", async () => {
    const seen: string[] = [];
    const turns = new LoopTurns();

    addStarts(turns, 1, 3, seen);
    assert.equal(await inLaterTurns(work("piece", 1, seen), () => turns.later()), "done");
    assert.deepEqual(seen, ["start 1", "piece 1"]);
  });
});
