// Differential proof that the core-checked TypeScript reader (`decodeSchemaBytes`,
// `decodeInPieces`, `parseStoredJson`) gives the same decoded values, key orders,
// bigints, `-0` handling, and accept/refuse decisions as the pure-JS oracle
// (`decodeSchemaBytesOracle`).

import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import { describe, it } from "node:test";

import { Duration, Instant, defineError, defineTask, h } from "../../perennial/src/index.ts";
import type { JsonValue, Schema } from "../../perennial/src/index.ts";
import { IntegralFloat, keysInTextOrder, parseJsonText } from "../../perennial/src/engine/json_text.ts";
import { WalkWork, atOnce } from "../../perennial/src/engine/pieces.ts";
import {
  asSchemaInternal,
  decodeInPieces,
  decodeSchemaBytes,
  decodeSchemaBytesOracle,
  encodeSchemaBytes,
  parseStoredJson,
} from "../../perennial/src/engine/schema.ts";
import type { SchemaResult } from "../../perennial/src/engine/schema.ts";
import { STEPPER_MIN_BYTES } from "../../perennial/src/engine/schema_plan.ts";
import { compileSchemaPlan } from "../../perennial/src/engine/schema_plan_compile.ts";
import { Revival } from "../../perennial/src/engine/schema_plan_revive.ts";

const UTF8 = new TextEncoder();

class Dice {
  #state: number;

  constructor(seed: number) {
    this.#state = seed;
  }

  below(sides: number): number {
    this.#state = (this.#state + 0x6d_2b_79_f5) | 0;
    let mixed = Math.imul(this.#state ^ (this.#state >>> 15), 1 | this.#state);

    mixed = (mixed + Math.imul(mixed ^ (mixed >>> 7), 61 | mixed)) ^ mixed;

    return ((mixed ^ (mixed >>> 14)) >>> 0) % sides;
  }

  oneOf<T>(values: readonly T[]): T {
    const chosen = values[this.below(values.length)];

    assert.notEqual(chosen, undefined);

    // SAFETY: `below(values.length)` returns an in-bounds index.
    return chosen as T;
  }
}

interface RandomCase {
  readonly label: string;
  readonly schema: Schema<unknown>;
  readonly make: () => unknown;
  readonly readsNull: boolean;
}

const KEYS = ["x", "note", "10", "2", "0", "", "constructor", "valueOf", "__proto__", "é", "日本語"] as const;
const TEXTS = ["", "red", "5", "null", "2026-01-01", 'a"b\\c\n\t', "é", "🐎", "İstanbul"] as const;

function scalarCase(dice: Dice): RandomCase {
  const make = dice.oneOf<() => RandomCase>([
    () => ({ label: "string", schema: h.string(), make: () => dice.oneOf(TEXTS), readsNull: false }),
    () => ({
      label: "int",
      schema: h.int(),
      make: () => dice.oneOf([0, 5, -7, Number.MAX_SAFE_INTEGER, Number.MIN_SAFE_INTEGER]),
      readsNull: false,
    }),
    () => ({
      label: "int64",
      schema: h.int64(),
      make: () =>
        dice.oneOf([0n, 42n, -99n, -(2n ** 63n), 2n ** 63n - 1n, 9_007_199_254_740_993n, -9_007_199_254_740_993n]),
      readsNull: false,
    }),
    () => ({
      label: "float",
      schema: h.float(),
      make: () => dice.oneOf([0, -0, 5, 1.5, 0.1, -2.5e-300, 1e21, Number.MAX_VALUE]),
      readsNull: false,
    }),
    () => ({ label: "bool", schema: h.bool(), make: () => dice.oneOf([true, false]), readsNull: false }),
    () => ({
      label: "instant",
      schema: h.instant(),
      make: () =>
        Instant.fromEpochMicroseconds(
          dice.oneOf([0n, 1_700_000_000_123_456n, -1n, -62_135_596_800_000_000n, 253_402_300_799_999_999n]),
        ),
      readsNull: false,
    }),
    () => ({
      label: "plainDate",
      schema: h.plainDate(),
      make: () =>
        dice.oneOf([
          { year: 2026, month: 2, day: 28 },
          { year: 2024, month: 2, day: 29 },
          { year: 1, month: 1, day: 1 },
          { year: 9999, month: 12, day: 31 },
        ]),
      readsNull: false,
    }),
    () => ({
      label: "plainTime",
      schema: h.plainTime(),
      make: () =>
        dice.oneOf([
          { hour: 0, minute: 0, second: 0, microsecond: 0 },
          { hour: 9, minute: 10, second: 12, microsecond: 500_000 },
          { hour: 23, minute: 59, second: 59, microsecond: 1 },
        ]),
      readsNull: false,
    }),
    () => ({
      label: "plainDateTime",
      schema: h.plainDateTime(),
      make: () => ({
        date: { year: 2026, month: 12, day: 31 },
        time: { hour: 9, minute: 0, second: 0, microsecond: 500_000 },
      }),
      readsNull: false,
    }),
    () => ({
      label: "bytes",
      schema: h.bytes(),
      make: () => dice.oneOf([new Uint8Array(), new Uint8Array([0]), new Uint8Array([255, 254, 0, 1])]),
      readsNull: false,
    }),
    () => ({
      label: "uuid",
      schema: h.uuid(),
      make: () => "0192f6b0-0000-7000-8000-0000000000a1",
      readsNull: false,
    }),
    () => ({
      label: "decimal",
      schema: h.decimal(),
      make: () => dice.oneOf(["1.50", "0", "-12345678901234567890.123456789", "1E+3"]),
      readsNull: false,
    }),
    () => ({ label: "none", schema: h.none(), make: () => null, readsNull: true }),
    () => ({
      label: "enum",
      schema: h.enumOf(["red", "5", ""] as const),
      make: () => dice.oneOf(["red", "5", ""]),
      readsNull: false,
    }),
    () => ({
      label: "intEnum",
      schema: h.intEnumOf([0, 1, -5] as const),
      make: () => dice.oneOf([0, 1, -5]),
      readsNull: false,
    }),
    () => ({
      label: "json",
      schema: h.json(),
      make: () =>
        dice.oneOf<JsonValue>([
          null,
          true,
          5,
          1.5,
          9_007_199_254_740_993n,
          "red",
          [],
          [null, [1, 9_223_372_036_854_775_807n]],
          {},
          { x: { "10": 1, "2": null, b: 9_007_199_254_740_995n } },
        ]),
      readsNull: true,
    }),
  ]);

  return make();
}

function randomCase(dice: Dice, depth = 0): RandomCase {
  if (depth === 3 || dice.below(10) < 3) {
    return scalarCase(dice);
  }

  const pick = dice.below(5);

  if (pick === 0) {
    const item = randomCase(dice, depth + 1);

    return {
      label: `array(${item.label})`,
      schema: h.array(item.schema),
      make: () => Array.from({ length: dice.below(4) }, () => item.make()),
      readsNull: false,
    };
  }

  if (pick === 1) {
    const val = randomCase(dice, depth + 1);

    return {
      label: `map(${val.label})`,
      schema: h.map(val.schema),
      make: () => {
        const m = new Map<string, unknown>();
        const count = dice.below(5);

        for (let i = 0; i < count; i += 1) {
          m.set(dice.oneOf(KEYS), val.make());
        }

        return m;
      },
      readsNull: false,
    };
  }

  if (pick === 2) {
    const inner = randomCase(dice, depth + 1);

    if (inner.readsNull) {
      return inner;
    }

    return {
      label: `optional(${inner.label})`,
      schema: h.optional(inner.schema),
      make: () => (dice.below(3) === 0 ? undefined : inner.make()),
      readsNull: true,
    };
  }

  if (pick === 3) {
    const leftVal = randomCase(dice, depth + 1);
    const rightVal = randomCase(dice, depth + 1);
    const left = h.object({ kind: h.enumOf(["left"] as const), payload: leftVal.schema });

    const right = h.object({
      kind: h.enumOf(["right"] as const),
      other: rightVal.schema,
      opt: h.optional(h.int64()),
    });

    return {
      label: `union(${leftVal.label}|${rightVal.label})`,
      schema: h.union([left, right]),
      make: () =>
        dice.below(2) === 0
          ? { kind: "left", payload: leftVal.make() }
          : dice.below(2) === 0
            ? { kind: "right", other: rightVal.make() }
            : { kind: "right", other: rightVal.make(), opt: 9_007_199_254_740_993n },
      readsNull: false,
    };
  }

  const names = KEYS.filter((name) => name !== "__proto__" && dice.below(3) === 0);
  const fields = names.map((name) => [name, randomCase(dice, depth + 1)] as const);
  const schema = h.object(Object.fromEntries(fields.map(([name, field]) => [name, field.schema])));

  const make = (): unknown =>
    Object.fromEntries(
      fields
        .map(([name, field]) => [name, field.make()] as const)
        .filter(([, value]) => value !== undefined),
    );

  return {
    label: `object({${fields.map(([name, f]) => `${name}:${f.label}`).join(",")}})`,
    schema,
    make,
    readsNull: false,
  };
}

function formatResultForDiff(value: unknown): string {
  return JSON.stringify(value, (_key, item: unknown) => (typeof item === "bigint" ? `${String(item)}n` : item));
}

/** Fails when an object or a map in `actual` has its keys in another order than the same one in `expected`. */
function assertSameKeyOrder(actual: unknown, expected: unknown, context: string): void {
  if (Array.isArray(actual) && Array.isArray(expected)) {
    for (const [index, item] of expected.entries()) {
      assertSameKeyOrder(actual[index], item, `${context}[${String(index)}]`);
    }

    return;
  }

  if (actual instanceof Map && expected instanceof Map) {
    assert.deepStrictEqual([...actual.keys()], [...expected.keys()], `${context}: key order of the map`);

    for (const [key, item] of expected) {
      assertSameKeyOrder(actual.get(key), item, `${context}[${JSON.stringify(key)}]`);
    }

    return;
  }

  if (isObjectWithKeys(actual) && isObjectWithKeys(expected)) {
    assert.deepStrictEqual(keysInTextOrder(actual), keysInTextOrder(expected), `${context}: key order of the object`);

    for (const key of Object.keys(expected)) {
      assertSameKeyOrder(actual[key], expected[key], `${context}.${key}`);
    }
  }
}

function isObjectWithKeys(value: unknown): value is Readonly<Record<string, unknown>> {
  return value !== null && typeof value === "object" && !Array.isArray(value) && !(value instanceof Map) && !ArrayBuffer.isView(value);
}

function assertResultsMatch<T>(actual: SchemaResult<T>, expected: SchemaResult<T>, context: string): void {
  if (actual.ok !== expected.ok) {
    assert.fail(`${context}: ok mismatch (actual=${formatResultForDiff(actual)}, expected=${formatResultForDiff(expected)})`);
  }

  if (actual.ok && expected.ok) {
    assert.deepStrictEqual(actual.value, expected.value, `${context}: value mismatch`);
    assertSameKeyOrder(actual.value, expected.value, context);

    return;
  }

  if (!actual.ok && !expected.ok) {
    assert.equal(actual.error.kind, expected.error.kind, `${context}: failure kind mismatch`);
    assert.equal(actual.error.message, expected.error.message, `${context}: failure message mismatch`);

    if ("path" in actual.error && "path" in expected.error) {
      assert.equal(actual.error.path, expected.error.path, `${context}: failure path mismatch`);
    }

    if (actual.error.kind === "MEMBER_MISSING" && expected.error.kind === "MEMBER_MISSING") {
      assert.equal(actual.error.member, expected.error.member, `${context}: missing member mismatch`);
    }
  }
}

/** The JSON text of a value that `parseJsonText` read, with the members of each object in a random order. */
function shuffledText(dice: Dice, value: unknown): string {
  if (Array.isArray(value)) {
    return `[${value.map((item) => shuffledText(dice, item)).join(",")}]`;
  }

  if (value instanceof IntegralFloat) {
    return value.value.toExponential();
  }

  if (value === null || typeof value !== "object") {
    return typeof value === "bigint" ? String(value) : JSON.stringify(value);
  }

  const members = keysInTextOrder(value).map(
    // SAFETY: the check above leaves an object, and the key is one of its own.
    (key) => `${JSON.stringify(key)}:${shuffledText(dice, (value as Readonly<Record<string, unknown>>)[key])}`,
  );

  const shuffled: string[] = [];

  while (members.length > 0) {
    shuffled.push(...members.splice(dice.below(members.length), 1));
  }

  return `{${shuffled.join(",")}}`;
}

describe("differential proof: native core-checked decode vs JS oracle", () => {
  it("matches the JS oracle on 1,500 random nested schemas (valid values and map/json key order)", () => {
    const dice = new Dice(20_261_227);

    for (let i = 0; i < 1_500; i += 1) {
      const c = randomCase(dice);

      for (let j = 0; j < 3; j += 1) {
        const value = c.make();
        const encoded = encodeSchemaBytes(c.schema, value);

        assert.ok(encoded.ok, `${c.label}: encode failed`);

        const nativeRes = decodeSchemaBytes(c.schema, encoded.value);
        const oracleRes = decodeSchemaBytesOracle(c.schema, encoded.value);

        assertResultsMatch(nativeRes, oracleRes, `${c.label} #${String(i)}.${String(j)}`);
      }
    }
  });

  it("gives the members in the order of the schema, whatever their order in the text, on 1,500 random nested schemas", () => {
    const dice = new Dice(31_122_026);
    let shuffles = 0;

    for (let i = 0; i < 1_500; i += 1) {
      const c = randomCase(dice);
      const encoded = encodeSchemaBytes(c.schema, c.make());

      assert.ok(encoded.ok, `${c.label}: encode failed`);

      const written = new TextDecoder().decode(encoded.value);
      const parsed = parseJsonText(written);

      assert.ok(parsed.ok, c.label);

      const text = shuffledText(dice, parsed.value);
      const bytes = UTF8.encode(text);

      shuffles += text === written ? 0 : 1;
      assertResultsMatch(decodeSchemaBytes(c.schema, bytes), decodeSchemaBytesOracle(c.schema, bytes), `${c.label}: ${text}`);
    }

    assert.ok(shuffles > 300, `${String(shuffles)} texts have another order`);
  });

  it("matches the JS oracle on adversarial edge cases (bigints, index keys, -0, __proto__, unions, recursion, nodeOutcome)", () => {
    const Declined = defineError("DECLINED", h.object({ codeNum: h.int(), big: h.int64() }));

    const task = defineTask({
      name: "t_diff",
      input: h.none(),
      output: h.object({ id: h.int(), big: h.int64(), meta: h.map(h.int64()) }),
      errors: [Declined] as const,
      execution: "SHARED_ASYNC",
      timeout: Duration.seconds(5),
    });

    const cases: readonly (readonly [string, Schema<unknown>, string])[] = [
      // -0 vs -0.0
      ["int -0", h.int(), "-0"],
      ["float -0", h.float(), "-0"],
      ["float -0.0", h.float(), "-0.0"],
      ["intEnum -0", h.intEnumOf([0, 1] as const), "-0"],
      ["json -0", h.json(), '{"a":-0,"b":-0.0}'],
      ["decimal -0", h.decimal(), "-0"],
      ["map of int -0", h.map(h.int()), '{"a":-0}'],
      // A number whose text has another form than its kind
      ["int 7.0 refused", h.int(), "7.0"],
      ["int 1e3 refused", h.int(), "1e3"],
      ["int above the safe range refused", h.int(), "9007199254740993"],
      ["int64 above its range refused", h.int64(), "9223372036854775808"],
      ["intEnum 1.0 refused", h.intEnumOf([0, 1] as const), "1.0"],
      ["float from an integer above 2^64", h.float(), "123456789012345678901234567890"],
      ["float from an integer above its range refused", h.float(), `1${"0".repeat(400)}`],
      ["json integer above 2^64", h.json(), "[123456789012345678901234567890]"],
      // BigInt in int64, decimal, json, and nested inside index-reordered map
      ["decimal big int", h.decimal(), "9007199254740993"],
      ["decimal neg big int", h.decimal(), "-12345678901234567890123"],
      ["decimal float refused", h.decimal(), "1.0"],
      ["map with index keys and bigints", h.map(h.int64()), '{"b":9007199254740993,"10":9007199254740994,"2":1,"__proto__":9007199254740995}'],
      ["json ascending index keys", h.json(), '{"2":1,"10":2,"b":3}'],
      ["json __proto__ bigint", h.json(), '{"__proto__":9007199254740993,"a":1}'],
      // Record field error priority: unknown member > declaration-order missing > field mismatch
      ["record unknown wins over earlier bad field", h.object({ a: h.int(), b: h.string() }), '{"a":"bad","extra":1}'],
      ["record missing earlier field wins over later bad field", h.object({ a: h.int(), b: h.int() }), '{"b":"bad"}'],
      ["record earlier bad field wins over missing later field", h.object({ a: h.int(), b: h.int() }), '{"a":"bad"}'],
      ["record optional + none both null", h.object({ empty: h.none(), note: h.optional(h.string()) }), '{"empty":null,"note":null}'],
      ["record constructor optional null", h.object({ a: h.int(), constructor: h.optional(h.string()) }), '{"a":1,"constructor":null}'],
      ["record constructor optional absent", h.object({ a: h.int(), constructor: h.optional(h.string()) }), '{"a":1}'],
      ["record constructor optional present", h.object({ a: h.int(), constructor: h.optional(h.string()) }), '{"a":1,"constructor":"ok"}'],
      // Unions: non-first discriminant key, missing field, overlap
      ["union discriminant second key", h.union([h.object({ kind: h.enumOf(["a"]), x: h.int64() }), h.object({ kind: h.enumOf(["b"]), y: h.string() })]), '{"x":9007199254740993,"kind":"a"}'],
      ["union missing field after literal", h.union([h.object({ kind: h.enumOf(["a"]), x: h.int() }), h.object({ kind: h.enumOf(["b"]), y: h.string() })]), '{"kind":"a"}'],
      ["union overlap refused", h.union([h.object({ p: h.string() }), h.object({ p: h.string() })]), '{"p":"v"}'],
      // NodeOutcome with integral float refused for h.int() and bigints preserved
      ["nodeOutcome ok valid with bigint and index map", h.nodeOutcome(task), '{"kind":"ok","value":{"id":7,"big":9007199254740993,"meta":{"z":9007199254740994,"2":1}}}'],
      ["nodeOutcome ok rejects 7.0 for int", h.nodeOutcome(task), '{"kind":"ok","value":{"id":7.0,"big":1,"meta":{}}}'],
      ["nodeOutcome declared error with bigint", h.nodeOutcome(task), '{"kind":"err","code":"DECLINED","data":{"codeNum":3,"big":9007199254740993}}'],
      // Strict JSON faults take priority over earlier type mismatch
      ["strict NaN beats earlier type mismatch", h.object({ a: h.int(), b: h.int() }), '{"a":"bad","b":NaN}'],
      ["strict dup key beats earlier type mismatch", h.object({ a: h.int(), b: h.map(h.int()) }), '{"a":"bad","b":{"k":1,"k":2}}'],
      ["strict lone surrogate", h.string(), '"\\ud800"'],
      // Non-ASCII key before duplicate key
      ["non-ASCII duplicate key offset", h.map(h.int()), '{"é":1,"é":2}'],
    ];

    for (const [name, schema, text] of cases) {
      const bytes = UTF8.encode(text);
      const nativeRes = decodeSchemaBytes(schema, bytes);
      const oracleRes = decodeSchemaBytesOracle(schema, bytes);

      assertResultsMatch(nativeRes, oracleRes, name);
    }

    // Verify ascending index keys on h.json() retain KEY_ORDER on subsequent mutation.
    const jsonAsc = decodeSchemaBytes(h.json(), UTF8.encode('{"2":1,"10":2,"b":3}'));

    assert.ok(jsonAsc.ok);
    // SAFETY: decoded `h.json()` object with literal keys.
    const obj = jsonAsc.value as Record<string, JsonValue>;

    obj["1"] = 99;
    assert.deepEqual(keysInTextOrder(obj), ["2", "10", "b", "1"]);
  });

  it("matches decodeSchemaBytes and JS oracle through the >= 64 KiB stepper path in decodeInPieces", () => {
    const RowSchema = h.object({
      id: h.int64(),
      at: h.instant(),
      note: h.optional(h.string()),
      meta: h.map(h.int64()),
    });

    const BatchSchema = h.array(RowSchema);

    const rows = Array.from({ length: 1_200 }, (_, i) => ({
      id: 9_007_199_254_740_993n + BigInt(i),
      at: Instant.fromEpochMicroseconds(1_700_000_000_000_000n + BigInt(i)),
      note: i % 2 === 0 ? `row-${String(i)}` : undefined,
      meta: new Map<string, bigint>([
        ["z", 9_007_199_254_740_999n],
        ["10", BigInt(i)],
        ["2", 2n],
      ]),
    }));

    const encoded = encodeSchemaBytes(BatchSchema, rows);

    assert.ok(encoded.ok);
    assert.ok(encoded.value.byteLength >= 65_536, "payload must exercise stepper path");

    const oneShot = decodeSchemaBytes(BatchSchema, encoded.value);
    const stepped = atOnce(decodeInPieces(BatchSchema, encoded.value));
    const oracle = decodeSchemaBytesOracle(BatchSchema, encoded.value);

    assertResultsMatch(oneShot, oracle, "one-shot >= 64 KiB");
    assertResultsMatch(stepped, oracle, "stepped >= 64 KiB");

    const parsed = parseJsonText(new TextDecoder().decode(encoded.value));

    assert.ok(parsed.ok);

    const shuffled = UTF8.encode(shuffledText(new Dice(32_122_026), parsed.value));

    assertResultsMatch(
      atOnce(decodeInPieces(BatchSchema, shuffled)),
      decodeSchemaBytesOracle(BatchSchema, shuffled),
      "stepped >= 64 KiB, members in another order",
    );
  });

  it("matches the JS oracle on 40,000 texts that are near a text form", () => {
    const dice = new Dice(28_122_026);

    const forms: readonly (readonly [Schema<unknown>, readonly string[]])[] = [
      [h.instant(), ["2026-02-28T09:10:12.5Z", "2024-02-29T23:59+23:59", "0001-01-01T00:00:00Z", "9999-12-31T23:59:59.999999-00:01"]],
      [h.plainDate(), ["2026-02-28", "2000-02-29", "1900-02-28", "9999-12-31"]],
      [h.plainTime(), ["09:10", "23:59:59", "00:00:00.123456"]],
      [h.plainDateTime(), ["2026-12-31T09:00", "2024-02-29T23:59:59.1"]],
      [h.uuid(), ["0192F6b0-0000-7000-8000-0000000000a1"]],
      [h.decimal(), ["1.50", "-0", "+.5e-3", "7.E+10"]],
      [h.bytes(), ["AAECAw==", "+/8=", "Zm9v"]],
    ];

    const characters = "0123459TZ+-:.=eEfFgA/ \u{E9}\u{17F}";
    let accepted = 0;

    for (let round = 0; round < 40_000; round += 1) {
      const [schema, texts] = dice.oneOf(forms);
      const text = [...dice.oneOf(texts)];

      for (let change = dice.below(3); change > 0; change -= 1) {
        const inserted = dice.below(3) === 0 ? [] : [dice.oneOf([...characters])];

        text.splice(dice.below(text.length + 1), dice.below(2), ...inserted);
      }

      const bytes = UTF8.encode(JSON.stringify(text.join("")));
      const native = decodeSchemaBytes(schema, bytes);

      accepted += native.ok ? 1 : 0;
      assertResultsMatch(native, decodeSchemaBytesOracle(schema, bytes), text.join(""));
    }

    assert.ok(accepted > 10_000 && accepted < 35_000, `${String(accepted)} texts were accepted`);
  });

  it("matches the JS oracle on 20,000 random objects for unions", () => {
    const dice = new Dice(29_122_026);
    const text = h.enumOf(["a", "b"] as const);

    const unions: readonly Schema<unknown>[] = [
      h.union([h.object({ kind: h.enumOf(["a"] as const), x: h.int64() }), h.object({ kind: h.enumOf(["b"] as const), y: h.string() })]),
      h.union([h.object({ v: h.intEnumOf([0, 1] as const), x: h.int() }), h.object({ v: h.intEnumOf([2] as const), x: h.int() })]),
      h.union([h.object({ kind: h.optional(text), x: h.int() }), h.object({ kind: h.enumOf(["b"] as const), y: h.optional(h.string()) })]),
      h.union([h.object({ x: h.int(), y: h.optional(h.string()) }), h.object({ x: h.int(), constructor: h.optional(h.int()) })]),
    ];

    const members = ['"kind":"a"', '"kind":"b"', '"kind":"c"', '"kind":null', '"v":0', '"v":-0', '"v":1.0', '"v":2', '"x":1', '"x":9007199254740993', '"y":"t"', '"y":null', '"constructor":1', '"kind":1', String.raw`"\u006bind":"b"`];

    for (let round = 0; round < 20_000; round += 1) {
      const schema = dice.oneOf(unions);
      const object = `{${Array.from({ length: dice.below(4) }, () => dice.oneOf(members)).join(",")}}`;
      const bytes = UTF8.encode(object);

      assertResultsMatch(decodeSchemaBytes(schema, bytes), decodeSchemaBytesOracle(schema, bytes), object);
    }
  });

  it("gives the same value when the revival pauses after every part, on 1,500 random nested schemas", () => {
    class EveryPart extends WalkWork {
      override pausesAfterPart(): boolean {
        return true;
      }
    }

    const dice = new Dice(30_122_026);
    let pauses = 0;

    for (let round = 0; round < 1_500; round += 1) {
      const c = randomCase(dice);
      const encoded = encodeSchemaBytes(c.schema, c.make());

      assert.ok(encoded.ok, c.label);

      const plan = compileSchemaPlan(asSchemaInternal(c.schema));

      const revivalOf = (): Revival =>
        new Revival(plan.revivalFor("OF_SCHEMA"), JSON.parse(new TextDecoder().decode(encoded.value)), () => assert.fail("no envelope"));

      const atOnceRead = revivalOf();
      const paused = revivalOf();

      assert.equal(atOnceRead.run(null), "ENDED");

      while (paused.run(new EveryPart(undefined)) === "PAUSED") {
        pauses += 1;
      }

      assert.deepStrictEqual(paused.result, atOnceRead.result, c.label);
    }

    assert.ok(pauses > 1_500, `${String(pauses)} pauses`);
  });

  it("reads the deepest stored value, 300 levels, at once and in pieces", () => {
    const Chain = h.recursive("Chain", (self) => h.object({ id: h.int64(), next: h.optional(self) }));
    const text = `${'{"id":1,"next":'.repeat(299)}{"id":2,"next":null}${"}".repeat(299)}`;
    const spaces = " ".repeat(STEPPER_MIN_BYTES);

    for (const bytes of [UTF8.encode(text), UTF8.encode(`${text}${spaces}`)]) {
      const native = atOnce(decodeInPieces(Chain, bytes));

      assert.ok(native.ok);
      assert.deepStrictEqual(native, decodeSchemaBytesOracle(Chain, bytes));
    }
  });

  it("refuses bytes with a byte order mark, as the core does: the oracle removes the mark", () => {
    const bytes = UTF8.encode("\u{FEFF}7");
    const native = decodeSchemaBytes(h.int(), bytes);

    assert.deepStrictEqual(decodeSchemaBytesOracle(h.int(), bytes), { ok: true, value: 7 });
    assert.ok(!native.ok);
    assert.equal(native.error.kind, "BYTES_NOT_JSON");
  });

  it("refuses bytes in shared memory with a defect that says to copy them", () => {
    const shared = new Uint8Array(new SharedArrayBuffer(1));

    shared.set(UTF8.encode("7"));
    assert.throws(() => decodeSchemaBytes(h.int(), shared), {
      name: "PerennialDefect",
      message: /^the core check of a stored value: .*SharedArrayBuffer.*view\.slice\(\)/u,
    });
    assert.deepStrictEqual(decodeSchemaBytes(h.int(), shared.slice()), { ok: true, value: 7 });
  });

  it("parseStoredJson matches parseJsonText on every refused_texts vector of task_input.json", () => {
    // SAFETY: fixture file schema matches `{ refused_texts: { name, text }[] }`.
    const fixture = JSON.parse(
      readFileSync(new URL("../../../../core/tests/fixtures/stored_forms/task_input.json", import.meta.url), "utf8"),
    ) as { readonly refused_texts: readonly { readonly name: string; readonly text: string }[] };

    for (const row of fixture.refused_texts) {
      const nativeRes = parseStoredJson(UTF8.encode(row.text));
      const oracleRes = parseJsonText(row.text);

      assert.equal(nativeRes.ok, false, `native parseStoredJson accepted ${row.name}`);
      assert.equal(oracleRes.ok, false, `oracle accepted ${row.name}`);
    }
  });
});
