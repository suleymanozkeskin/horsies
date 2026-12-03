// The sliced walker of the end path: its text and its refusals are those of `encodeWithReadBack`; it yields once its
// slice is spent; it reads back each unit; a long string and a large unit go in pieces.

import assert from "node:assert/strict";
import { describe, test } from "node:test";

import { END_SLICE_BYTES, END_SLICE_UNIT_WEIGHT, END_SLICE_VALUES } from "../../../horsies/src/codec/end-path-bounds.ts";
import { readBackOf } from "../../../horsies/src/codec/end-path-plan.ts";
import { pieceEnd, splitPieces } from "../../../horsies/src/codec/end-path-pieces.ts";
import { walkResult, type Walked } from "../../../horsies/src/codec/end-path-writer.ts";
import { jsonTextCheckedByCore, piecesOfJsonText } from "../../../horsies/src/codec/json-text.ts";
import { readTree, readTreeInSlices } from "../../../horsies/src/codec/number-text.ts";
import { encodeWithReadBack } from "../../../horsies/src/codec/read-back.ts";
import { SliceBuffer } from "../../../horsies/src/codec/slice-buffer.ts";
import { Decimal } from "../../../horsies/src/wire/decimal.ts";
import { h } from "../../../horsies/src/wire/builders.ts";
import { checkedKind, conversionKind, INT_KIND, type Kind, STRING_KIND } from "../../../horsies/src/wire/kinds.ts";
import { err, ok } from "../../../horsies/src/wire/result.ts";
import { kindOf } from "../../../horsies/src/wire/wire-type.ts";

/** What a walk gave: its text, its refusal, the number of yields, and the work of each slice. */
/** A walk: its end, its text, its yields, the work of each slice, and the most characters of one piece it gave. */
type WalkRun = {
  readonly walked: Walked;
  readonly text: string;
  readonly yields: number;
  readonly works: number[];
  readonly longestPiece: number;
};

/** Walk `value` under `kind` and take each slice, as the driver does. */
function walk<V>(kind: Kind, value: V): WalkRun {
  const buffer = new SliceBuffer();
  const steps = walkResult(kind, value, buffer);
  const texts: string[] = [];
  const works: number[] = [];
  let yields = 0;
  let longestPiece = 0;

  for (;;) {
    const step = steps.next();
    const slice = buffer.take();

    texts.push(slice.pieces.join(""));
    works.push(slice.work);
    longestPiece = slice.pieces.reduce((longest, piece) => Math.max(longest, piece.length), longestPiece);

    if (step.done) {
      return { walked: step.value, text: texts.join(""), yields, works, longestPiece };
    }

    yields += 1;
  }
}

function text<V>(kind: Kind, value: V): string {
  const run = walk(kind, value);

  assert(run.walked.ok, run.walked.ok ? "" : JSON.stringify(run.walked.error));

  return run.text;
}

function decimalOf(source: string): Decimal {
  const parsed = Decimal.parse(source);

  assert(parsed.ok);

  return parsed.value;
}

const ROW = h.object({ id: h.int(), name: h.string(), note: h.string().optional(), tag: h.int().nullable() });

describe("the sliced walker writes the text of the whole-value path", () => {
  const corpus: readonly [string, Kind, unknown][] = [
    ["an int", kindOf(h.int()), 7],
    ["a string with escapes", kindOf(h.string()), 'a"b\\c\n\u0001é😀'],
    ["an array of ints", kindOf(h.array(h.int())), [1, 2, 3]],
    ["an empty array", kindOf(h.array(h.int())), []],
    ["rows with optional and nullable members", kindOf(h.array(ROW)), [{ id: 1, name: "a", tag: null }, { id: 2, name: "b", note: "n", tag: 3 }]],
    ["a record", kindOf(h.record(h.int())), { b: 1, a: 2 }],
    ["a nullable root", kindOf(h.int().nullable()), null],
    ["floats", kindOf(h.array(h.float())), [1, 1.5, -0, 1e21, 1e-7]],
    ["bigints", kindOf(h.array(h.bigint())), [1n, -(10n ** 30n)]],
    ["a decimal", kindOf(h.decimal()), decimalOf("1.50")],
    ["a literal", kindOf(h.literal("a", "b")), "b"],
    ["a union", kindOf(h.union([h.int(), h.string()])), "x"],
    ["a tuple", kindOf(h.tuple([h.int(), h.string()])), [1, "x"]],
    ["an object with a default", kindOf(h.object({ count: h.int().default(3), name: h.string() })), { name: "n" }],
    ["json", kindOf(h.json()), { a: [1, { b: null }] }],
    ["a conversion", conversionKind(INT_KIND, (stored) => ok(stored), (value) => ok(value)), 4],
    ["a checked root", checkedKind(kindOf(h.array(h.int())), () => ok(true)), [1, 2]],
    ["nested arrays", kindOf(h.array(h.array(h.string()))), [["a"], [], ["b", "c"]]],
  ];

  for (const [name, kind, value] of corpus) {
    test(`${name}: the same text`, () => {
      const whole = encodeWithReadBack(kind, value);

      assert(whole.ok);
      assert.equal(text(kind, value), whole.value);
    });
  }

  const refusals: readonly [string, Kind, unknown][] = [
    ["a wrong type in an array", kindOf(h.array(h.int())), [1, "x"]],
    ["a missing member", kindOf(ROW), { id: 1, tag: null }],
    ["an unknown member", kindOf(ROW), { id: 1, name: "a", tag: null, extra: 1 }],
    ["an undefined item", kindOf(h.array(h.int())), [1, undefined]],
    ["a lone surrogate", kindOf(h.string()), "a\ud800b"],
    ["an engine key in a record", kindOf(h.record(h.int())), { __h_x: 1 }],
    ["a non-finite float", kindOf(h.array(h.float())), [Number.NaN]],
    ["a refused check", checkedKind(INT_KIND, () => err({ issues: [] })), 4],
  ];

  for (const [name, kind, value] of refusals) {
    test(`${name}: the same refusal kind and path`, () => {
      const whole = encodeWithReadBack(kind, value);
      const run = walk(kind, value);

      assert(!whole.ok);
      assert(!run.walked.ok);
      assert.equal(run.walked.error.kind, whole.error.kind);
      assert.equal(run.walked.error.path, whole.error.path);
    });
  }
});

describe("the sliced walker yields when its slice is spent", () => {
  test("25,000 ints yield twice: a slice is END_SLICE_VALUES credits", () => {
    const run = walk(kindOf(h.array(h.int())), Array.from({ length: 25_000 }, (_, index) => index));

    assert.equal(run.yields, 2);
    assert.equal(END_SLICE_VALUES, 10_000);
    assert.equal(run.works.length, 3);
  });

  test("a unit costs END_SLICE_UNIT_WEIGHT credits: 400 bigints yield once", () => {
    const run = walk(kindOf(h.array(h.bigint())), Array.from({ length: 400 }, (_, index) => BigInt(index)));

    assert.equal(END_SLICE_UNIT_WEIGHT, 50);
    assert.equal(run.yields, 1);
  });

  test("a result of one slice yields never", () => {
    assert.equal(walk(kindOf(h.array(h.int())), [1, 2, 3]).yields, 0);
  });

  test("the work of each slice grows with the slice", () => {
    const run = walk(kindOf(h.array(h.int())), Array.from({ length: 25_000 }, (_, index) => index));

    assert(run.works.every((work) => work > 0));
  });

  test("an absent optional member adds no work", () => {
    const wire = h.object(Object.fromEntries(Array.from({ length: 100 }, (_, index) => [`m${String(index)}`, h.int().optional()])));
    const run = walk(kindOf(wire), {});

    assert.equal(run.text, "{}");
    assert.equal(run.works[0], 2);
  });

  test("200,000 empty arrays yield once per END_SLICE_VALUES credits", () => {
    const run = walk(kindOf(h.array(h.array(h.int()))), Array.from({ length: 200_000 }, () => []));

    assert(run.walked.ok);
    assert(run.yields >= Math.floor(200_000 / END_SLICE_VALUES), `yields ${String(run.yields)}`);
  });

  test("200,000 empty records yield once per END_SLICE_VALUES credits", () => {
    const run = walk(kindOf(h.array(h.record(h.int()))), Array.from({ length: 200_000 }, () => ({})));

    assert(run.walked.ok);
    assert(run.yields >= Math.floor(200_000 / END_SLICE_VALUES), `yields ${String(run.yields)}`);
  });

  test("200,000 objects with no member yield once per END_SLICE_VALUES credits", () => {
    const run = walk(kindOf(h.array(h.object({}))), Array.from({ length: 200_000 }, () => ({})));

    assert(run.walked.ok);
    assert(run.yields >= Math.floor(200_000 / END_SLICE_VALUES), `yields ${String(run.yields)}`);
  });

  test("200,000 objects of 50 absent optional members yield once per END_SLICE_VALUES credits", () => {
    const wire = h.object(Object.fromEntries(Array.from({ length: 50 }, (_, index) => [`m${String(index)}`, h.int().optional()])));
    const run = walk(kindOf(h.array(wire)), Array.from({ length: 200_000 }, () => ({})));

    assert(run.walked.ok);
    // 51 credits per object (the object and its 50 examined members).
    assert(run.yields >= Math.floor((200_000 * 51) / END_SLICE_VALUES), `yields ${String(run.yields)}`);
  });

  test("an absent optional member adds no work, however many the type declares", () => {
    const none = h.object({});
    const many = h.object(Object.fromEntries(Array.from({ length: 100 }, (_, index) => [`m${String(index)}`, h.int().optional()])));

    assert.equal(walk(kindOf(many), {}).works[0], walk(kindOf(none), {}).works[0]);
  });

  test("an array that grows after its first slice ends the walk", () => {
    const items: number[] = Array.from({ length: END_SLICE_VALUES + 5 }, (_, index) => index);
    const buffer = new SliceBuffer();
    const steps = walkResult(kindOf(h.array(h.int())), items, buffer);

    assert.equal(steps.next().done, false);
    items.push(1);
    const last = steps.next();

    assert(last.done === true);
    assert(!last.value.ok);
    assert.equal(last.value.error.kind, "changedWhileEncoding");
  });

  test("a record is read in one step: a key that the value gains later is not written", () => {
    const record: Record<string, number> = {};

    for (let index = 0; index < END_SLICE_VALUES + 5; index += 1) {
      record[`k${String(index)}`] = index;
    }

    const buffer = new SliceBuffer();
    const steps = walkResult(kindOf(h.record(h.int())), record, buffer);

    assert.equal(steps.next().done, false);
    record["late"] = 1;
    const chunks = [buffer.take().pieces.join("")];

    for (let step = steps.next(); ; step = steps.next()) {
      chunks.push(buffer.take().pieces.join(""));

      if (step.done) {
        break;
      }
    }

    assert(!chunks.join("").includes("late"));
  });
});

describe("the read-back plan", () => {
  const skipped: readonly [string, Kind][] = [
    ["null", kindOf(h.null())],
    ["boolean", kindOf(h.boolean())],
    ["string", kindOf(h.string())],
    ["int", kindOf(h.int())],
    ["nullable int", kindOf(h.int().nullable())],
    ["array of int", kindOf(h.array(h.int()))],
    ["record of string", kindOf(h.record(h.string()))],
    ["object of required and optional identity members", kindOf(ROW)],
  ];

  for (const [name, kind] of skipped) {
    test(`${name} skips the read-back`, () => {
      assert.equal(readBackOf(kind), "skipped");
    });
  }

  const kept: readonly [string, Kind][] = [
    ["bigint", kindOf(h.bigint())],
    ["float", kindOf(h.float())],
    ["uuid", kindOf(h.uuid())],
    ["decimal", kindOf(h.decimal())],
    ["literal", kindOf(h.literal("a"))],
    ["union", kindOf(h.union([h.int(), h.string()]))],
    ["tuple", kindOf(h.tuple([h.int()]))],
    ["json", kindOf(h.json())],
    ["object with a default", kindOf(h.object({ n: h.int().default(1) }))],
    ["array of float", kindOf(h.array(h.float()))],
    ["conversion", conversionKind(INT_KIND, (stored) => ok(stored), (value) => ok(value))],
    ["checked", checkedKind(INT_KIND, () => ok(true))],
    ["lazy", kindOf(h.lazy(() => h.int()))],
  ];

  for (const [name, kind] of kept) {
    test(`${name} keeps the read-back`, () => {
      assert.equal(readBackOf(kind), "kept");
    });
  }

  test("a conversion is read back: its decode runs in the worker form and the stored form", () => {
    let decodes = 0;

    const kind = conversionKind(INT_KIND, (stored) => {
      decodes += 1;

      return ok(stored);
    }, (value) => ok(value));

    text(kind, 4);
    assert.equal(decodes, 2);
  });

  test("a unit whose conversion does not invert fails its read-back at its own path", () => {
    const bad = conversionKind(STRING_KIND, (stored) => ok(`${stored}!`), (value) => ok(value));
    const run = walk({ node: "array", item: bad }, ["a"]);

    assert(!run.walked.ok);
    assert.equal(run.walked.error.kind, "readBackChanged");
    assert.equal(run.walked.error.path, "$[0]");
  });
});

describe("long strings and large units go in pieces", () => {
  test("a string of 3 MiB writes the text of JSON.stringify, in chunks of END_SLICE_BYTES", () => {
    const value = "ab\"é\n".repeat(Math.ceil((3 * END_SLICE_BYTES) / 5));
    const run = walk(STRING_KIND, value);

    assert(run.walked.ok);
    assert.equal(run.text, JSON.stringify(value));
    assert(run.yields >= 2);
  });

  test("a surrogate pair at each edge of a chunk is never cut", () => {
    for (const prefix of ["", "x"]) {
      const value = prefix + "😀".repeat(END_SLICE_BYTES + 3);
      const run = walk(STRING_KIND, value);

      assert(run.walked.ok);
      assert.equal(run.text, JSON.stringify(value));
    }
  });

  test("a lone surrogate in a later chunk is refused", () => {
    const run = walk(STRING_KIND, `${"a".repeat(END_SLICE_BYTES + 10)}\ud800`);

    assert(!run.walked.ok);
    assert.equal(run.walked.error.kind, "encodeRefused");
  });

  test("splitPieces: each piece has at most the bound in UTF-8 bytes and no pair is cut", () => {
    for (const prefix of ["", "x", "xy"]) {
      const value = prefix + "😀€é".repeat(40);
      const pieces = splitPieces(value, 17);

      assert.equal(pieces.join(""), value);

      for (const piece of pieces) {
        assert(Buffer.byteLength(piece, "utf8") <= 17);
        assert(piece.isWellFormed(), "a piece cut a surrogate pair");
      }
    }
  });

  test("splitPieces: a bound of 4 to 7 bytes never cuts a pair, also where a piece of one character is the first half of one", () => {
    for (const text of ["\u{1F600}\u{1F600}\u{1F600}\u{1F600}\u20ac\u20ac", "x\u{1F600}\u{1F600}\u20acy\u{1F600}", "\u20ac\u{1F600}"]) {
      for (let maxBytes = 4; maxBytes <= 7; maxBytes += 1) {
        const pieces = splitPieces(text, maxBytes);

        assert.equal(pieces.join(""), text, `${String(maxBytes)}`);

        for (const piece of pieces) {
          assert(piece.length > 0);
          assert(Buffer.byteLength(piece, "utf8") <= maxBytes, `${String(maxBytes)}: ${String(Buffer.byteLength(piece, "utf8"))}`);
          assert(piece.isWellFormed(), `${String(maxBytes)}: a piece cut a surrogate pair`);
        }
      }
    }
  });

  test("splitPieces: a bound under 4 bytes is a defect, as no pair would fit", () => {
    assert.throws(() => splitPieces("x", 3), /under 4/u);
  });

  test("pieceEnd: a piece of one character that is the first half of a pair takes the pair", () => {
    const text = "\u{1F600}x";

    assert.equal(pieceEnd(text, 0, 1), 2);
    assert.equal(pieceEnd(`x${text}`, 0, 2), 1);
  });

  test("splitPieces: an ASCII text gives pieces of END_SLICE_BYTES characters", () => {
    const pieces = splitPieces("a".repeat(2 * END_SLICE_BYTES + 1));

    assert.deepEqual(pieces.map((piece) => piece.length), [END_SLICE_BYTES, END_SLICE_BYTES, 1]);
  });

  test("a unit of more than END_SLICE_BYTES is read back in slices that add work, with the same text", () => {
    const big = "x".repeat(2 * END_SLICE_BYTES);
    const kind = conversionKind(STRING_KIND, (stored) => ok(stored), (value) => ok(value));
    const run = walk(kind, big);

    assert(run.walked.ok);
    assert.equal(run.text, JSON.stringify(big));
    assert(run.yields >= 4, `yields ${String(run.yields)}`);
    assert(run.works.every((work) => work > 0));
  });
});

describe("the sliced reader gives the tree of readTree", () => {
  const texts = [
    "1",
    '"a\\u00e9\\n"',
    "[]",
    "{}",
    '{"a":[1,2.0,{"b":null,"__proto__":true}],"c":1e400,"d":12345678901234567890}',
    "[[[[1]]],[],[{}]]",
    ` ${JSON.stringify({ x: Array.from({ length: 2000 }, (_, index) => ({ i: index, s: "y".repeat(20) })) })} `,
  ];

  for (const [index, source] of texts.entries()) {
    test(`text ${String(index)}`, () => {
      const json = jsonTextCheckedByCore(source);
      const steps = readTreeInSlices(piecesOfJsonText(json), () => undefined);
      let step = steps.next();

      while (step.done !== true) {
        step = steps.next();
      }

      assert.deepEqual(step.value, readTree(json));
    });
  }

  test("a text of 3 MiB yields and adds its characters as work", () => {
    const source = JSON.stringify(Array.from({ length: 150_000 }, (_, index) => `item ${String(index)}`));
    const json = jsonTextCheckedByCore(source);
    let work = 0;
    let yields = 0;

    const steps = readTreeInSlices(piecesOfJsonText(json), (characters) => {
      work += characters;
    });

    let step = steps.next();

    while (step.done !== true) {
      yields += 1;
      step = steps.next();
    }

    assert(yields >= 1);
    assert.equal(work, source.length);
    assert.deepEqual(step.value, readTree(json));
  });

  test("25,000 integers (under 1 MiB) yield on the value bound", () => {
    const source = JSON.stringify(Array.from({ length: 25_000 }, () => 0));
    let yields = 0;
    const steps = readTreeInSlices(piecesOfJsonText(jsonTextCheckedByCore(source)), () => undefined);
    let step = steps.next();

    assert(source.length < END_SLICE_BYTES);

    while (step.done !== true) {
      yields += 1;
      step = steps.next();
    }

    assert.equal(yields, 2);
  });

  test("a string literal of 3 MiB yields inside the string and reads back the same string", () => {
    const big = "z".repeat(3 * END_SLICE_BYTES);
    const json = jsonTextCheckedByCore(JSON.stringify(big));
    let work = 0;
    let yields = 0;

    const steps = readTreeInSlices(piecesOfJsonText(json), (characters) => {
      work += characters;
    });

    let step = steps.next();

    while (step.done !== true) {
      yields += 1;
      step = steps.next();
    }

    assert(yields >= 3, `yields ${String(yields)}`);
    assert.equal(work, json.length);
    assert.equal(step.value, big);
  });

  test("a long string with escapes and a long key keep their scan state across yields", () => {
    const value = 'a\n\u00e9"\\'.repeat(400_000);
    const source = JSON.stringify({ [value]: [value, 1] });
    const json = jsonTextCheckedByCore(source);
    let yields = 0;

    const steps = readTreeInSlices(piecesOfJsonText(json), () => undefined);

    let step = steps.next();

    while (step.done !== true) {
      yields += 1;
      step = steps.next();
    }

    assert(yields >= 2, `yields ${String(yields)}`);
    assert.deepEqual(step.value, readTree(json));
  });

  test("a text nested past the bound is refused as readTree refuses it", () => {
    const source = "[".repeat(400) + "]".repeat(400);
    const steps = readTreeInSlices(piecesOfJsonText(jsonTextCheckedByCore(source)), () => undefined);

    assert.throws(() => steps.next(), /more than 300 levels/u);
    assert.throws(() => readTree(jsonTextCheckedByCore(source)), /more than 300 levels/u);
  });
});

describe("the slices of a long string and of a large unit", () => {
  test("a surrogate pair on a chunk edge does not let a slice grow past one chunk", () => {
    // The first chunk ends between two pairs; the second chunk ends inside a pair and backs up by one character.
    const pair = "\u{1F600}";
    const value = `${pair.repeat(END_SLICE_BYTES / 2)}x${pair.repeat(1_000_000)}`;
    const buffer = new SliceBuffer();
    const steps = walkResult(kindOf(h.string()), value, buffer);
    const lengths: number[] = [];

    for (let step = steps.next(); ; step = steps.next()) {
      lengths.push(buffer.take().pieces.join("").length);

      if (step.done === true) {
        break;
      }
    }

    assert(lengths.length >= 3, `slices ${String(lengths.length)}`);
    assert(lengths.every((length) => length <= END_SLICE_BYTES + 1), `lengths ${lengths.join(",")}`);
  });

  test("a dense unit under 1 MiB yields inside its read-back parse", () => {
    const zeros = Array.from({ length: 500_000 }, () => 0);
    const run = walk(checkedKind(kindOf(h.array(h.int())), () => ok(true)), zeros);

    assert(run.walked.ok);
    assert(zeros.length * 2 < END_SLICE_BYTES);
    assert(run.yields >= 40, `yields ${String(run.yields)}`);
  });

  test("each pass over a unit of 3 MiB is a slice of its own", () => {
    const big = "z".repeat(3 * END_SLICE_BYTES);
    const run = walk(checkedKind(kindOf(h.string()), () => ok(true)), big);

    assert(run.walked.ok);
    // The write, the parse (at least 3 parts and one after it), two decodes, the second write, the comparison (3 parts).
    assert(run.yields >= 11, `yields ${String(run.yields)}`);
    // The text of the unit leaves the walker in the pieces of its sink: no piece holds its whole text.
    assert(run.longestPiece <= END_SLICE_BYTES, `longest piece ${String(run.longestPiece)}`);
    assert.equal(run.text, JSON.stringify(big));
  });
});

describe("a record of 1,000,000 keys", () => {
  test("is read by one call of Object.keys and walked in slices", () => {
    const record: Record<string, number> = {};

    for (let index = 0; index < 1_000_000; index += 1) {
      record[`k${String(index)}`] = index;
    }

    const run = walk(kindOf(h.record(h.int())), record);

    assert(run.walked.ok);
    assert.equal(run.yields, 100);
    assert.equal(run.text, JSON.stringify(record));
  });
});
