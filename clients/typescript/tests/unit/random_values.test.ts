// A program gets back each value that it gives, for random nested schemas. The Python twin is
// `clients/python/tests/unit/test_random_unions.py`, and the Rust twin `clients/rust/perennial/src/random_value_tests.rs`.

import assert from "node:assert/strict";
import { it } from "node:test";

import { Instant, h } from "../../perennial/src/index.ts";
import { decodeSchemaBytes, encodeSchemaBytes } from "../../perennial/src/engine/schema.ts";
import type { Schema } from "../../perennial/src/engine/types.ts";

/** Fixed: the test tries the same schemas at each run, so a failure repeats. */
const SEED = 20_261_223;

/** Engine tuning: more schemas and values find a rarer fault, and the test takes longer. */
const SCHEMAS = 2_000;
const VALUES_OF_A_SCHEMA = 4;

/** Engine tuning: the levels of a random schema. */
const DEEPEST = 3;

/** One schema, the text of it for a failure, and how to make a value of it. `readsNull`: a value of it can be `null`. */
interface Case {
  readonly text: string;
  readonly schema: Schema<unknown>;
  readonly make: () => unknown;
  readonly readsNull: boolean;
}

/** Random numbers from a fixed seed (the generator "mulberry32"). */
class Dice {
  #state: number;

  constructor(seed: number) {
    this.#state = seed;
  }

  /** A whole number from 0 to below `sides`. */
  below(sides: number): number {
    this.#state = (this.#state + 0x6d_2b_79_f5) | 0;
    let mixed = Math.imul(this.#state ^ (this.#state >>> 15), 1 | this.#state);

    mixed = (mixed + Math.imul(mixed ^ (mixed >>> 7), 61 | mixed)) ^ mixed;

    return ((mixed ^ (mixed >>> 14)) >>> 0) % sides;
  }

  oneOf<T>(values: readonly T[]): T {
    const chosen = values[this.below(values.length)];

    assert.notEqual(chosen, undefined, "a choice needs a value that is not undefined");

    // SAFETY: the check above leaves a value of the list.
    return chosen as T;
  }
}

/** Keys that an object of JavaScript orders or holds in another way than a map. */
const KEYS = ["x", "note", "10", "2", "", "constructor", "__proto__", "é"] as const;

const TEXTS = ["", "red", "5", "null", "2026-01-01", "a\"b\\c\n", "é", "🐎"] as const;

function scalar(text: string, schema: Schema<unknown>, dice: Dice, values: readonly unknown[]): Case {
  return { text, schema, make: () => dice.oneOf(values.map((value) => ({ value }))).value, readsNull: values.includes(null) };
}

function scalarCase(dice: Dice): Case {
  const make = dice.oneOf([
    () => scalar("string", h.string(), dice, TEXTS),
    () => scalar("int", h.int(), dice, [0, 5, -7, Number.MAX_SAFE_INTEGER, Number.MIN_SAFE_INTEGER]),
    () => scalar("int64", h.int64(), dice, [0n, -(2n ** 63n), 2n ** 63n - 1n, 9_007_199_254_740_993n]),
    () => scalar("float", h.float(), dice, [0, 5, 1.5, 0.1, -2.5e-300, 1e21, Number.MAX_VALUE, 123_456_789_012_345_680_000]),
    () => scalar("bool", h.bool(), dice, [true, false]),
    () =>
      scalar(
        "instant",
        h.instant(),
        dice,
        [0n, 1_700_000_000_123_456n, -1n].map((micros) => Instant.fromEpochMicroseconds(micros)),
      ),
    () => scalar("plainDate", h.plainDate(), dice, [{ year: 2026, month: 2, day: 28 }, { year: 1, month: 1, day: 1 }]),
    () =>
      scalar("plainTime", h.plainTime(), dice, [
        { hour: 0, minute: 0, second: 0, microsecond: 0 },
        { hour: 23, minute: 59, second: 59, microsecond: 1 },
      ]),
    () =>
      scalar("plainDateTime", h.plainDateTime(), dice, [
        { date: { year: 2026, month: 12, day: 31 }, time: { hour: 9, minute: 0, second: 0, microsecond: 500_000 } },
      ]),
    () => scalar("bytes", h.bytes(), dice, [new Uint8Array(), new Uint8Array([0]), new Uint8Array([255, 254, 0, 1])]),
    () => scalar("uuid", h.uuid(), dice, ["0192f6b0-0000-7000-8000-0000000000a1"]),
    () => scalar("decimal", h.decimal(), dice, ["1.50", "0", "-12345678901234567890.123456789"]),
    () => scalar("none", h.none(), dice, [null]),
    () => scalar("enum", h.enumOf(["red", "5", ""]), dice, ["red", "5", ""]),
    () => scalar("intEnum", h.intEnumOf([1, -5]), dice, [1, -5]),
    () => scalar("json", h.json(), dice, [null, true, 5, 1.5, "red", [], [null, [1]], {}, { x: { 10: 1, 2: null } }]),
  ]);

  return make();
}

function valuesOf(dice: Dice, item: Case): unknown[] {
  return Array.from({ length: dice.below(3) }, () => item.make());
}

function arrayCase(dice: Dice, depth: number): Case {
  const item = randomCase(dice, depth);

  return { text: `array(${item.text})`, schema: h.array(item.schema), make: () => valuesOf(dice, item), readsNull: false };
}

function mapCase(dice: Dice, depth: number): Case {
  const item = randomCase(dice, depth);
  const make = (): unknown => new Map(valuesOf(dice, item).map((value) => [dice.oneOf(KEYS), value]));

  return { text: `map(${item.text})`, schema: h.map(item.schema), make, readsNull: false };
}

/** An optional value. Its `undefined` is `null` in the text, so the inner schema is one that never holds `null`. */
function optionalCase(dice: Dice, depth: number): Case {
  const inner = randomCase(dice, depth);

  if (inner.readsNull) {
    return inner;
  }

  const make = (): unknown => (dice.below(3) === 0 ? undefined : inner.make());

  return { text: `optional(${inner.text})`, schema: h.optional(inner.schema), make, readsNull: true };
}

function objectCase(dice: Dice, depth: number): Case {
  const names = KEYS.filter((name) => name !== "__proto__" && dice.below(3) === 0);
  const fields = names.map((name) => [name, randomCase(dice, depth)] as const);
  const schema = h.object(Object.fromEntries(fields.map(([name, field]) => [name, field.schema])));

  const make = (): unknown =>
    Object.fromEntries(fields.map(([name, field]) => [name, field.make()] as const).filter(([, value]) => value !== undefined));

  return { text: `object({${fields.map(([name, field]) => `${name}: ${field.text}`).join(", ")}})`, schema, make, readsNull: false };
}

/** A random schema of at most `DEEPEST` levels under `depth`. */
function randomCase(dice: Dice, depth = 0): Case {
  if (depth === DEEPEST || dice.below(10) < 3) {
    return scalarCase(dice);
  }

  return dice.oneOf([arrayCase, mapCase, optionalCase, objectCase, objectCase])(dice, depth + 1);
}

/** Why `value` does not come back from its stored bytes, or `undefined`. */
function changed(one: Case, value: unknown): string | undefined {
  const written = encodeSchemaBytes(one.schema, value);

  if (!written.ok) {
    return `it is refused: ${JSON.stringify(written.error)}`;
  }

  const text = Buffer.from(written.value).toString("utf8");
  const read = decodeSchemaBytes(one.schema, written.value);

  if (!read.ok) {
    return `its text ${text} is refused: ${JSON.stringify(read.error)}`;
  }

  try {
    assert.deepStrictEqual(read.value, value);
  } catch {
    return `its text ${text} reads as another value`;
  }

  return undefined;
}

it("gives back each value of a random schema", () => {
  const dice = new Dice(SEED);
  const failed = new Set<string>();

  for (let count = 0; count < SCHEMAS; count += 1) {
    const one = randomCase(dice);

    for (let tried = 0; tried < VALUES_OF_A_SCHEMA; tried += 1) {
      const why = changed(one, one.make());

      if (why !== undefined) {
        failed.add(`${one.text}: ${why}`);
      }
    }
  }

  const shortest = [...failed].sort((left, right) => left.length - right.length).slice(0, 20);

  assert.equal(failed.size, 0, `${failed.size} values changed:\n${shortest.join("\n")}`);
});
