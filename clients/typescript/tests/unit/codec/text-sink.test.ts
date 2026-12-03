// The text of a write in pieces: a piece closes before a fragment that would pass its bound, a long string goes in
// chunks with the text of `JSON.stringify`, a unit is written into pieces with no join, and the reader reads a text cut
// at any place as the joined text.

import assert from "node:assert/strict";
import { describe, test } from "node:test";

import { jsonTextCheckedByCore, writtenJsonPieces } from "../../../horsies/src/codec/json-text.ts";
import { readTree, readTreeInSlices, readTreeOfPieces } from "../../../horsies/src/codec/number-text.ts";
import { ROOT_PATH } from "../../../horsies/src/codec/refusal.ts";
import { appendStringText, MIN_PIECE_CHARACTERS, TextSink } from "../../../horsies/src/codec/text-sink.ts";
import { ClientDefect } from "../../../horsies/src/thrown-errors.ts";
import { writeValue } from "../../../horsies/src/codec/writer.ts";
import { h } from "../../../horsies/src/wire/builders.ts";
import { checkedKind } from "../../../horsies/src/wire/kinds.ts";
import { ok } from "../../../horsies/src/wire/result.ts";
import { kindOf } from "../../../horsies/src/wire/wire-type.ts";

/** The most characters of one escaped chunk of a string in a sink of `pieceCharacters`, with its quotes. */
const longestStringFragment = (pieceCharacters: number): number => 6 * pieceCharacters + 2;

describe("a text sink", () => {
  test("a piece closes before a fragment that would pass its bound, and a fragment is never cut", () => {
    const sink = new TextSink(8);

    for (const fragment of ["[", "123", ",", "4567", ",", "1234567890", "]"]) {
      sink.append(fragment);
    }

    assert.equal(sink.length, 21);
    assert.deepEqual(sink.takePieces(), ["[123,", "4567,", "1234567890", "]"]);
    assert.equal(sink.length, 0);
    assert.deepEqual(sink.takePieces(), []);
  });

  test("a piece bound under one surrogate pair is a defect of the package", () => {
    for (const pieceCharacters of [0, 1]) {
      assert.throws(() => new TextSink(pieceCharacters), ClientDefect, String(pieceCharacters));
    }

    assert.equal(new TextSink(MIN_PIECE_CHARACTERS).pieceCharacters, MIN_PIECE_CHARACTERS);
  });

  test("a long string goes in chunks of at most the piece bound, with the text of JSON.stringify", () => {
    for (const value of ["a".repeat(30), `x${"\u{1F600}".repeat(20)}`, 'q"\\\n\u0001é'.repeat(9)]) {
      const sink = new TextSink(8);
      const written = appendStringText(sink, value);
      const pieces = sink.takePieces();

      assert(written.ok);
      assert.equal(pieces.join(""), JSON.stringify(value));
      assert(pieces.length > 1);
      assert(pieces.every((piece) => piece.length <= longestStringFragment(8) && piece.isWellFormed()));
    }
  });

  test("a lone surrogate in a later chunk is refused", () => {
    const written = appendStringText(new TextSink(8), `${"a".repeat(20)}\ud800`);

    assert.deepEqual(written, { ok: false, error: { kind: "LoneSurrogate", detail: "a string holds a lone surrogate" } });
  });

  test("a checked unit is written into pieces of the bound: no piece holds its whole text", () => {
    const kind = checkedKind(kindOf(h.array(h.string())), () => ok(true));
    const value = Array.from({ length: 50 }, (_, index) => `item ${String(index)}`);
    const sink = new TextSink(16);
    const written = writeValue(kind, value, ROOT_PATH, 0, sink);
    const pieces = sink.takePieces();

    assert(written.ok);
    assert.equal(pieces.join(""), JSON.stringify(value));
    assert(pieces.length > 10, `pieces ${String(pieces.length)}`);
    assert(pieces.every((piece) => piece.length <= 16 + longestStringFragment(16)));
  });
});

describe("the reader of a text in pieces", () => {
  const source = ' {"a\\u00e9\\n":[1,-2.5e+3,12345678901234567890,true,false,null,"\\ud83d\\ude00"],"b":{},"c":[],"d":"x\\"y"} ';
  const whole = readTree(jsonTextCheckedByCore(source));

  test("a text cut at every pair of places reads as the joined text", () => {
    for (let first = 0; first <= source.length; first += 1) {
      for (let second = first; second <= source.length; second += 7) {
        const pieces = [source.slice(0, first), source.slice(first, second), source.slice(second)];

        assert.deepEqual(readTreeOfPieces(writtenJsonPieces(pieces)), whole, `${String(first)} ${String(second)}`);
      }
    }
  });

  test("a text in pieces of one character reads in slices as the joined text, with all its characters as work", () => {
    let work = 0;

    const steps = readTreeInSlices(writtenJsonPieces([...source]), (characters) => {
      work += characters;
    });

    let step = steps.next();

    while (step.done !== true) {
      step = steps.next();
    }

    assert.deepEqual(step.value, whole);
    assert.equal(work, source.length);
  });

  test("data after the value in a later piece is refused", () => {
    assert.throws(() => readTreeOfPieces(writtenJsonPieces(["[1]", " ", "x"])), /data after the value/u);
  });
});
