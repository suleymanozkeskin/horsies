// A read of a long value never gives `JSON.parse` more text between two pauses than the size at which a read pauses at all.
// The counts are bytes of text, so no clock decides these tests.

import assert from "node:assert/strict";
import { describe, test } from "node:test";

import { getAddon } from "../../perennial/src/engine/bridge.ts";
import { parseInRanges } from "../../perennial/src/engine/parse_ranges.ts";
import { atOnce } from "../../perennial/src/engine/pieces.ts";
import { decodeInPieces, decodeSchemaBytes, decodeSchemaBytesOracle } from "../../perennial/src/engine/schema.ts";
import { RecordUnion } from "../../perennial/src/engine/schema_nodes.ts";
import { STEPPER_MIN_BYTES } from "../../perennial/src/engine/schema_plan.ts";
import { h } from "../../perennial/src/index.ts";
import type { Schema } from "../../perennial/src/index.ts";

const UTF8 = new TextEncoder();

/** The bytes that `JSON.parse` got in each piece of a read of `text`. The read gives the value that the oracle gives. */
function parsedBytesOfPieces(schema: Schema<unknown>, text: string): readonly number[] {
  const bytes = UTF8.encode(text);
  const expected = decodeSchemaBytesOracle(schema, bytes);
  const nativeParse = JSON.parse;
  const pieces: number[] = [];
  let parsedBytes = 0;

  JSON.parse = (part: string): unknown => {
    parsedBytes += Buffer.byteLength(part);

    return nativeParse(part);
  };

  try {
    const read = atOnce(decodeInPieces(schema, bytes), () => {
      pieces.push(parsedBytes);
      parsedBytes = 0;
    });

    pieces.push(parsedBytes);
    assert.deepStrictEqual(read, expected);
  } finally {
    JSON.parse = nativeParse;
  }

  return pieces;
}

const Section = h.recursive("Section", (self) =>
  h.object({ heading: h.string(), size: h.int64(), children: h.array(self) }),
);

interface SectionText {
  readonly heading: string;
  readonly size: number;
  readonly children: readonly SectionText[];
}

function section(depth: number): SectionText {
  return {
    heading: `heading ${String(depth)}`,
    size: depth,
    children: depth === 0 ? [] : Array.from({ length: 6 }, () => section(depth - 1)),
  };
}

const LONG_TEXT = `\u{FEFF}${'a"b\\c\n\u{1F40E}\u{E9}'.repeat(30_000)}`;

const CASES: readonly (readonly [string, Schema<unknown>, string])[] = [
  [
    "an array of records",
    h.array(h.object({ id: h.int64(), note: h.optional(h.string()) })),
    JSON.stringify(Array.from({ length: 20_000 }, (_, id) => (id % 2 === 0 ? { id, note: `row ${String(id)}` } : { id }))),
  ],
  [
    "one map with many entries",
    h.map(h.array(h.int())),
    JSON.stringify(Object.fromEntries(Array.from({ length: 20_000 }, (_, id) => [`key ${String(id)}`, [id, -id]]))),
  ],
  ["nested sections", Section, JSON.stringify(section(6))],
  [
    "any JSON with number keys out of order, an empty key and __proto__",
    h.json(),
    `{"b":[${"9007199254740993,1.5,".repeat(9_000)}0],"":{"":[${"-0,".repeat(30_000)}0]},"__proto__":{"10":1,"2":[${"null,".repeat(20_000)}{}]},"1":2}`,
  ],
  ["a long string alone", h.string(), JSON.stringify(LONG_TEXT)],
  ["long strings in records", h.array(h.object({ body: h.string(), size: h.int() })), JSON.stringify([{ body: LONG_TEXT, size: 1 }, { body: LONG_TEXT, size: 2 }])],
  ["a long string of escapes", h.array(h.string()), `["${String.raw`\ud83d\udc0e\\\u00e9`.repeat(20_000)}","end"]`],
];

describe("a read of a long value", () => {
  for (const [name, schema, text] of CASES) {
    test(`${name}: no piece parses more than ${String(STEPPER_MIN_BYTES)} bytes`, () => {
      const pieces = parsedBytesOfPieces(schema, text);

      assert.ok(text.length >= STEPPER_MIN_BYTES, "the value is long enough to pause");
      assert.ok(Math.max(...pieces) <= STEPPER_MIN_BYTES, `the longest piece parsed ${String(Math.max(...pieces))} bytes`);
    });
  }
});

/** The next number of a fixed sequence, from 0 to `sides - 1` (mulberry32). */
function diceOf(seed: number): (sides: number) => number {
  let state = seed;

  return (sides) => {
    state = Math.trunc(state + 0x6d_2b_79_f5);

    let mixed = Math.imul(state ^ (state >>> 15), 1 | state);

    mixed = (mixed + Math.imul(mixed ^ (mixed >>> 7), 61 | mixed)) ^ mixed;

    return ((mixed ^ (mixed >>> 14)) >>> 0) % sides;
  };
}

const KEY_TEXTS = [`""`, `"a"`, `"__proto__"`, `"constructor"`, `"10"`, `"2"`, String.raw`"\u0061b"`, `"\u{E9}"`, String.raw`"\"q\\"`] as const;

const STRING_PARTS = ["x", String.raw`\\`, String.raw`\"`, String.raw`\n`, String.raw`\u00e9`, String.raw`\ud83d\udc0e`, "\u{1F40E}", "\u{FEFF}", "\u{E9}"] as const;

/** A random JSON text with white space in some places, and strings that are longer than a small range. */
function randomText(below: (sides: number) => number, depth: number): string {
  const space = ["", "", " ", "\n\t"][below(4)] ?? "";
  const kind = depth === 0 ? below(3) : below(6);

  if (kind === 0) {
    return `${space}${["null", "true", "12", "-1.5e3"][below(4)] ?? "0"}`;
  }

  if (kind <= 2) {
    const parts = Array.from({ length: below(kind === 1 ? 4 : 40) }, () => STRING_PARTS[below(STRING_PARTS.length)] ?? "");

    return `${space}"${parts.join("")}"${space}`;
  }

  if (kind === 3) {
    const keys = KEY_TEXTS.filter(() => below(2) === 0);

    return `${space}{${keys.map((key) => `${key}${space}:${randomText(below, depth - 1)}`).join(`${space},`)}${space}}`;
  }

  return `[${Array.from({ length: below(7) }, () => randomText(below, depth - 1)).join(`${space},`)}${space}]${space}`;
}

describe("the parse of a text in ranges", () => {
  test("gives the value of one parse, for 4,000 random texts and small ranges", () => {
    const below = diceOf(20_261_227);
    const plan = getAddon().NativeTypePlan.compile('{"root":0,"nodes":[{"kind":"any"}]}');
    let splitTexts = 0;

    for (let round = 0; round < 4_000; round += 1) {
      const text = randomText(below, 5);
      const bytes = UTF8.encode(text);
      const rangeMaximum = 16 + below(100);
      const check = plan.startCheckPacked(bytes.byteLength, rangeMaximum, "stored", false).step(bytes, 60_000_000);

      assert.ok(check !== null && check.ok, text);

      const parsed = atOnce(parseInRanges(bytes, check.splits ?? new Uint32Array(), check.pathKeys ?? [], rangeMaximum));
      const expected: unknown = JSON.parse(text);

      splitTexts += check.splits === undefined ? 0 : 1;
      assert.deepStrictEqual(parsed, expected, text);
      assert.equal(JSON.stringify(parsed), JSON.stringify(expected), text);
    }

    assert.ok(splitTexts > 1_000, `${String(splitTexts)} texts had a split`);
  });
});

describe("a union whose two readers differ", () => {
  test("is a defect that names the union and what the read found", () => {
    // No field names the member, so the read asks the union for its choice.
    const schema = h.union([h.object({ left: h.int64() }), h.object({ right: h.int64() })]);

    const { choose } = RecordUnion.prototype;

    RecordUnion.prototype.choose = () => ({ kind: "NONE" });

    try {
      assert.throws(() => decodeSchemaBytes(schema, UTF8.encode('{"left":1}')), {
        name: "PerennialDefect",
        message: /^h\.union of object \| object: .* found NONE$/u,
      });
    } finally {
      RecordUnion.prototype.choose = choose;
    }
  });
});
