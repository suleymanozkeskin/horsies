// The encode of a returned value and the decode of an input let the event loop turn, and each piece is told to the caller.

import assert from "node:assert/strict";
import { describe, test } from "node:test";

import { inTurns, WalkWork } from "../../perennial/src/engine/pieces.ts";
import { parseJsonTextInPieces, writeJsonTextInPieces } from "../../perennial/src/engine/json_text.ts";
import { decodeInPieces, encodeInPieces, readInPieces } from "../../perennial/src/engine/schema.ts";
import { h } from "../../perennial/src/index.ts";

const ROW_MS = 1;

/** At least 400 ms in one step. */
const ROWS = 400;

/** A piece ends at the first look at the clock after 5 ms, and a look comes every 16 parts: at most about 32 ms of slow rows. */
const LONGEST_STEP_MS = 200;

function busy(ms: number): void {
  const until = performance.now() + ms;

  while (performance.now() < until) {
    // The time passes on this thread, as in the read of a slow member.
  }
}

/** The longest time that the loop did not turn while `work` ran, and what `work` gave. */
async function longestStepBeside<T>(work: () => Promise<T>): Promise<{ readonly longestMs: number; readonly value: T }> {
  let longestMs = 0;
  let last = performance.now();
  let hasEnded = false;

  const look = (): void => {
    const now = performance.now();

    longestMs = Math.max(longestMs, now - last);
    last = now;
  };

  const turn = (): void => {
    look();

    if (!hasEnded) {
      setImmediate(turn);
    }
  };

  setImmediate(turn);

  const value = await work();

  look();
  hasEnded = true;

  return { longestMs, value };
}

describe("a long walk over a value", () => {
  test("the encode lets the loop turn and tells each piece", async () => {
    const slow = {
      get label(): string {
        busy(ROW_MS);

        return "x";
      },
    };

    const rows = Array.from({ length: ROWS }, () => slow);
    let pieces = 0;

    const { longestMs, value } = await longestStepBeside(() =>
      inTurns(encodeInPieces(h.array(h.object({ label: h.string() })), rows, new WalkWork(undefined)), () => {
        pieces += 1;
      }),
    );

    assert.ok(value.ok);
    assert.ok(longestMs < LONGEST_STEP_MS, `the loop did not turn for ${longestMs.toFixed(0)} ms`);
    assert.ok(pieces >= ROWS / 16 - 2, `${String(pieces)} pieces`);
  });

  test("the decode lets the loop turn", async () => {
    // Large enough for some 100 ms of work: a read runs no code of the program that a test could make slow.
    const rows = Array.from({ length: 300_000 }, (_, index) => ({ label: String(index), parts: [index] }));
    const bytes = new TextEncoder().encode(JSON.stringify(rows));
    let pieces = 0;

    const value = await inTurns(decodeInPieces(h.array(h.object({ label: h.string(), parts: h.array(h.int()) })), bytes), () => {
      pieces += 1;
    });

    assert.ok(value.ok);
    assert.equal(value.value.length, rows.length);
    assert.ok(pieces >= 3, `${String(pieces)} pieces`);
  });

  test("the write and the parse of the text pause too, and give the value back", async () => {
    // Some 100 ms of work each: neither runs code of the program that a test could make slow.
    const rows = Array.from({ length: 60_000 }, (_, index) => ({ label: String(index), parts: [index, null, true] }));
    let written = 0;
    let read = 0;

    const text = await inTurns(writeJsonTextInPieces(rows, Number.MAX_SAFE_INTEGER, new WalkWork(undefined)), () => {
      written += 1;
    });

    assert.ok(text !== undefined);

    const parsed = await inTurns(parseJsonTextInPieces(text, new WalkWork(undefined)), () => {
      read += 1;
    });

    assert.equal(text, JSON.stringify(rows));
    assert.ok(parsed.ok);
    assert.equal(JSON.stringify(parsed.value), text);
    assert.ok(written >= 3, `${String(written)} pieces of the write`);
    assert.ok(read >= 3, `${String(read)} pieces of the parse`);
  });

  test("the walk over a JSON value of any shape pauses in both directions", async () => {
    // Some 100 ms of work each: neither runs code of the program that a test could make slow.
    const rows = Array.from({ length: 150_000 }, (_, index) => ({ label: String(index), parts: [index, null] }));
    let walked = 0;
    let read = 0;

    const written = await inTurns(encodeInPieces(h.json(), rows, new WalkWork(undefined)), () => {
      walked += 1;
    });

    assert.ok(written.ok);

    const wire: unknown = JSON.parse(new TextDecoder().decode(written.value));

    const back = await inTurns(readInPieces(h.json(), wire, new WalkWork(undefined)), () => {
      read += 1;
    });

    assert.ok(back.ok);
    assert.ok(walked >= 3, `${String(walked)} pieces of the walk`);
    assert.ok(read >= 3, `${String(read)} pieces of the read`);
  });
});
