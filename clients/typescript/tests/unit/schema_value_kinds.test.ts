// The value kinds of `h` that cover the value model of the core: each kind is written and read as the core and Python
// write and read it (`core/tests/fixtures/stored_forms/task_input.json` holds the vectors; `golden_stored_forms.test.ts`
// decodes them). This file states the round trips and the refusals at the bounds of each kind.

import assert from "node:assert/strict";
import { describe, it } from "node:test";

import { h } from "../../perennial/src/engine/schema.ts";
import { decodeSchemaBytes as decodeResult } from "../../perennial/src/engine/schema.ts";
import { Instant } from "../../perennial/src/engine/value_kinds.ts";
import type { JsonValue, Schema } from "../../perennial/src/engine/types.ts";
import { decodeSchemaBytes, encodeSchemaBytes, SchemaValidationError } from "../support/schema_throwing.ts";

const bytes = (text: string): Uint8Array => new TextEncoder().encode(text);
const text = (data: Uint8Array): string => new TextDecoder().decode(data);

function written<T>(schema: Schema<T>, value: T): string {
  return text(encodeSchemaBytes(schema, value));
}

function read<T>(schema: Schema<T>, json: string): T {
  return decodeSchemaBytes(schema, bytes(json));
}

function refusedWrite<T>(schema: Schema<T>, value: unknown): string {
  assert.throws(() => encodeSchemaBytes(schema, value as T), SchemaValidationError);

  try {
    encodeSchemaBytes(schema, value as T);
  } catch (error) {
    return error instanceof Error ? error.message : String(error);
  }

  return "";
}

function refusedRead<T>(schema: Schema<T>, json: string): string {
  assert.throws(() => decodeSchemaBytes(schema, bytes(json)), SchemaValidationError);

  try {
    decodeSchemaBytes(schema, bytes(json));
  } catch (error) {
    return error instanceof Error ? error.message : String(error);
  }

  return "";
}

describe("h.int64()", () => {
  it("writes and reads the whole signed 64-bit range as digits", () => {
    for (const value of [0n, 7n, -42n, 9_007_199_254_740_993n, 9_223_372_036_854_775_807n, -9_223_372_036_854_775_808n]) {
      assert.equal(written(h.int64(), value), value.toString());
      assert.equal(read(h.int64(), value.toString()), value);
    }
  });

  it("refuses one past each end, at write and at read, with its path", () => {
    assert.equal(refusedWrite(h.int64(), 9_223_372_036_854_775_808n), "$: expected 64-bit integer (bigint)");
    assert.equal(refusedWrite(h.int64(), -9_223_372_036_854_775_809n), "$: expected 64-bit integer (bigint)");
    assert.equal(refusedRead(h.int64(), "9223372036854775808"), "$: expected 64-bit integer");
    assert.equal(refusedRead(h.int64(), "-9223372036854775809"), "$: expected 64-bit integer");
  });

  it("takes a bigint only at write, and reads no float literal and no text", () => {
    assert.equal(refusedWrite(h.int64(), 5), "$: expected 64-bit integer (bigint)");
    assert.equal(refusedWrite(h.int64(), "5"), "$: expected 64-bit integer (bigint)");
    assert.equal(refusedRead(h.int64(), "5.0"), "$: expected 64-bit integer");
    assert.equal(refusedRead(h.int64(), "5.5"), "$: expected 64-bit integer");
    assert.equal(refusedRead(h.int64(), '"5"'), "$: expected 64-bit integer");
  });

  it("is a member of an object, an array and an optional like any kind", () => {
    const schema = h.object({ ids: h.array(h.int64()), last: h.optional(h.int64()) });
    const value = { ids: [1n, 9_223_372_036_854_775_807n], last: undefined };

    assert.equal(written(schema, value), '{"ids":[1,9223372036854775807],"last":null}');
    assert.deepEqual(read(schema, '{"ids":[1,9223372036854775807],"last":null}'), { ids: [1n, 9_223_372_036_854_775_807n] });
    assert.deepEqual(read(schema, '{"ids":[1]}'), { ids: [1n] });
    assert.equal(refusedRead(schema, '{"ids":[1,9223372036854775808]}'), "$.ids[1]: expected 64-bit integer");
  });
});

describe("h.int() and h.float() next to the other number kinds", () => {
  it("h.int() refuses a whole-valued float text and an integer above the safe range", () => {
    for (const json of ["7.0", "1e2", "-0.0", "9007199254740993"]) {
      assert.equal(refusedRead(h.int(), json), "$: expected safe integer", json);
    }
  });

  it("h.float() reads an integer text, a whole-valued float text and a float text", () => {
    assert.equal(read(h.float(), "3"), 3);
    assert.equal(read(h.float(), "3.0"), 3);
    assert.equal(read(h.float(), "1e2"), 100);
    assert.equal(read(h.float(), "0.30000000000000004"), 0.1 + 0.2);
  });
});

describe("h.plainDate(), h.plainTime() and h.plainDateTime()", () => {
  const date = { year: 2026, month: 8, day: 12 };
  const time = { hour: 9, minute: 10, second: 12, microsecond: 654_321 };

  it("write the forms of the core: a six-digit fraction only when the microsecond is not 0", () => {
    assert.equal(written(h.plainDate(), date), '"2026-08-12"');
    assert.equal(written(h.plainTime(), time), '"09:10:12.654321"');
    assert.equal(written(h.plainTime(), { ...time, microsecond: 500_000 }), '"09:10:12.500000"');
    assert.equal(written(h.plainTime(), { ...time, microsecond: 0 }), '"09:10:12"');
    assert.equal(written(h.plainDateTime(), { date, time }), '"2026-08-12T09:10:12.654321"');
    assert.equal(written(h.plainDate(), { year: 1, month: 1, day: 1 }), '"0001-01-01"');
  });

  it("read the forms and give frozen values", () => {
    assert.deepEqual(read(h.plainDate(), '"2026-08-12"'), date);
    assert.deepEqual(read(h.plainTime(), '"09:10:12.654321"'), time);
    assert.deepEqual(read(h.plainTime(), '"09:10"'), { hour: 9, minute: 10, second: 0, microsecond: 0 });
    assert.deepEqual(read(h.plainTime(), '"09:10:12.5"'), { hour: 9, minute: 10, second: 12, microsecond: 500_000 });
    assert.deepEqual(read(h.plainDateTime(), '"2026-08-12T09:10:12.654321"'), { date, time });
    assert.ok(Object.isFrozen(read(h.plainDate(), '"2026-08-12"')));
  });

  it("refuse a day or time that does not exist, at write and at read", () => {
    assert.equal(refusedWrite(h.plainDate(), { year: 2026, month: 2, day: 29 }), "$: expected plain date");
    assert.equal(refusedWrite(h.plainDate(), { year: 2026, month: 13, day: 1 }), "$: expected plain date");
    assert.equal(refusedWrite(h.plainDate(), { year: 0, month: 1, day: 1 }), "$: expected plain date");
    assert.equal(refusedWrite(h.plainDate(), { year: 10_000, month: 1, day: 1 }), "$: expected plain date");
    assert.equal(refusedWrite(h.plainDate(), { year: 2026, month: 1.5, day: 1 }), "$: expected plain date");
    assert.equal(refusedWrite(h.plainTime(), { ...time, hour: 24 }), "$: expected plain time");
    assert.equal(refusedWrite(h.plainTime(), { ...time, microsecond: 1_000_000 }), "$: expected plain time");
    assert.equal(refusedWrite(h.plainTime(), { hour: 1, minute: 2, second: 3 }), "$: expected plain time");
    assert.equal(refusedWrite(h.plainDateTime(), { date, time: { ...time, minute: 60 } }), "$: expected plain date-time");
    assert.equal(refusedWrite(h.plainDate(), "2026-08-12"), "$: expected plain date");
    assert.throws(() => read(h.plainDate(), '"2026-02-30"'), SchemaValidationError);
    assert.throws(() => read(h.plainDate(), '"2024-02-30"'), SchemaValidationError);
    assert.deepEqual(read(h.plainDate(), '"2024-02-29"'), { year: 2024, month: 2, day: 29 });
    assert.throws(() => read(h.plainTime(), '"24:00:00"'), SchemaValidationError);
    assert.throws(() => read(h.plainTime(), '"12:00:00.1234567"'), SchemaValidationError);
  });

  it("refuse a text with an offset: a plain time and a plain date-time hold no zone", () => {
    assert.throws(() => read(h.plainTime(), '"09:10:12Z"'), SchemaValidationError);
    assert.throws(() => read(h.plainTime(), '"09:10:12+02:00"'), SchemaValidationError);
    assert.throws(() => read(h.plainDateTime(), '"2026-08-12T09:10:12Z"'), SchemaValidationError);
    assert.throws(() => read(h.plainDateTime(), '"2026-08-12T09:10:12-05:30"'), SchemaValidationError);
    assert.throws(() => read(h.plainDateTime(), '"2026-08-12"'), SchemaValidationError);
  });
});

describe("h.bytes()", () => {
  it("writes padded base64 text and reads every byte value back", () => {
    const every = Uint8Array.from({ length: 256 }, (_unused, index) => index);

    assert.equal(written(h.bytes(), Uint8Array.from([0, 1, 2, 253, 254, 255])), '"AAEC/f7/"');
    assert.equal(written(h.bytes(), new Uint8Array()), '""');
    assert.deepEqual(read(h.bytes(), '"AAEC/f7/"'), Uint8Array.from([0, 1, 2, 253, 254, 255]));
    assert.deepEqual(read(h.bytes(), written(h.bytes(), every)), every);
    assert.deepEqual(read(h.bytes(), '""'), new Uint8Array());
    assert.equal(written(h.bytes(), Uint8Array.from([97])), '"YQ=="');
    assert.equal(written(h.bytes(), Uint8Array.from([97, 98])), '"YWI="');
  });

  it("refuses text that is no base64 at read (the rule of Python's validate=True)", () => {
    for (const json of ['"abc"', '"YQ="', '"YQ"', '"Y Q=="', '"YQ==\\n"', '"YQ==YQ=="', '"****"', '"YR=="X']) {
      assert.throws(() => read(h.bytes(), json), SchemaValidationError, json);
    }
  });

  it("reads back the bytes of a text of 8 MiB, the default bound of a stored value", () => {
    const value = new Uint8Array(6 * 1024 * 1024);

    for (let at = 0; at < value.length; at += 1) {
      value[at] = at % 251;
    }

    const json = written(h.bytes(), value);

    assert.equal(json.length, 8 * 1024 * 1024 + 2);
    assert.ok(Buffer.from(read(h.bytes(), json)).equals(value));
  });

  it("refuses an array of numbers, a text and a number at write", () => {
    assert.equal(refusedWrite(h.bytes(), [1, 2, 3]), "$: expected Uint8Array");
    assert.equal(refusedWrite(h.bytes(), "AAEC"), "$: expected Uint8Array");
    assert.equal(refusedWrite(h.bytes(), 5), "$: expected Uint8Array");
    assert.equal(refusedRead(h.bytes(), "[1,2,3]"), "$: expected base64 text");
  });
});

describe("h.uuid()", () => {
  const canonical = "0192f3b4-5c6d-7e8f-9a0b-1c2d3e4f5a6b";

  it("writes and reads the hyphenated form in lower case", () => {
    assert.equal(written(h.uuid(), canonical), `"${canonical}"`);
    assert.equal(read(h.uuid(), `"${canonical}"`), canonical);
    assert.equal(written(h.uuid(), canonical.toUpperCase() as typeof canonical), `"${canonical}"`);
    assert.equal(read(h.uuid(), `"${canonical.toUpperCase()}"`), canonical);
  });

  it("refuses every other form: no hyphens, braces, a urn prefix, a wrong length, a wrong digit", () => {
    for (const value of [
      "0192f3b45c6d7e8f9a0b1c2d3e4f5a6b",
      `{${canonical}}`,
      `urn:uuid:${canonical}`,
      canonical.slice(1),
      `${canonical}0`,
      canonical.replace("a", "g"),
      "",
    ]) {
      assert.throws(() => encodeSchemaBytes(h.uuid(), value as typeof canonical), SchemaValidationError, value);
      assert.throws(() => read(h.uuid(), JSON.stringify(value)), SchemaValidationError, value);
    }

    assert.equal(refusedWrite(h.uuid(), 5), "$: expected uuid text");
  });
});

describe("h.decimal()", () => {
  it("keeps the text of the number exactly, trailing zeros and exponent included", () => {
    for (const value of ["1.10", "1E+3", "-0.5", ".5", "5.", "+7", "0", "-0", "123456789012345678901234567890.123456789e-5", "1e5"]) {
      assert.equal(written(h.decimal(), value), JSON.stringify(value), value);
      assert.equal(read(h.decimal(), JSON.stringify(value)), value, value);
    }
  });

  it("refuses a number, a non-finite text and text that is no decimal at write and at read", () => {
    assert.equal(refusedWrite(h.decimal(), 1.5), "$: expected decimal text");
    assert.equal(refusedWrite(h.decimal(), 10n), "$: expected decimal text");

    for (const value of ["NaN", "Infinity", "-Infinity", "1,5", "", " 1", "1 ", "1e", "e5", "--1", "0x10", "1_000", "."]) {
      assert.throws(() => encodeSchemaBytes(h.decimal(), value), SchemaValidationError, value);
      assert.throws(() => read(h.decimal(), JSON.stringify(value)), SchemaValidationError, value);
    }
  });

  it("reads an integer text as its digits (as Python reads it) and refuses a float text", () => {
    assert.equal(read(h.decimal(), "5"), "5");
    assert.equal(read(h.decimal(), "-12345678901234567890123"), "-12345678901234567890123");
    assert.throws(() => read(h.decimal(), "1.5"), SchemaValidationError);
    assert.throws(() => read(h.decimal(), "1.0"), SchemaValidationError);
  });
});

describe("h.json()", () => {
  it("round-trips nested values with the member order of the text", () => {
    const json = '{"z":{"y":[1,{"x":null}],"w":{}},"a":[],"n":-0.5,"s":"\\u00fc","t":true}';
    const value = read(h.json(), json);

    assert.deepEqual(Object.keys(value as object), ["z", "a", "n", "s", "t"]);
    assert.equal(written(h.json(), value), '{"z":{"y":[1,{"x":null}],"w":{}},"a":[],"n":-0.5,"s":"ü","t":true}');
  });

  it("keeps an integer above 2^53 as a bigint, and a whole-valued float as a number", () => {
    const value = read(h.json(), '{"big":9223372036854775807,"huge":340282366920938463463374607431768211456,"f":7.0,"e":1e+16}') as Record<string, unknown>;

    assert.equal(value["big"], 9_223_372_036_854_775_807n);
    assert.equal(value["huge"], 340_282_366_920_938_463_463_374_607_431_768_211_456n);
    assert.equal(value["f"], 7);
    assert.equal(value["e"], 1e16);
    assert.equal(written(h.json(), 9_223_372_036_854_775_807n), "9223372036854775807");
  });

  it("keeps the order of keys that JavaScript lists first (\"10\", \"2\") when a read value is written again", () => {
    const json = '{"b":1,"10":2,"2":3}';

    assert.equal(written(h.json(), read(h.json(), json)), json);
  });

  it("writes a read value as the caller changed it: a new member, a removed one and a changed one", () => {
    const value = read(h.json(), '{"10":1,"2":2,"b":3}') as Record<string, JsonValue>;

    value["added"] = 4;
    value["1"] = 5;
    value["10"] = 6;
    delete value["2"];

    assert.equal(written(h.json(), value), '{"10":6,"b":3,"1":5,"added":4}');
  });

  it("holds a member named __proto__ as a member and does not change a prototype", () => {
    const value = read(h.json(), '{"__proto__":{"polluted":true},"a":1}') as Record<string, unknown>;

    assert.equal(Object.getPrototypeOf(value), Object.prototype);
    assert.deepEqual(Object.keys(value), ["__proto__", "a"]);
    assert.equal(({} as Record<string, unknown>)["polluted"], undefined);
    assert.equal(written(h.json(), value as never), '{"__proto__":{"polluted":true},"a":1}');
  });

  it("refuses a value that is no JSON value, with its path", () => {
    assert.equal(refusedWrite(h.json(), { a: undefined }), "$[entry 0]: expected JSON value");
    assert.equal(refusedWrite(h.json(), [1, Number.NaN]), "$[1]: expected finite number");
    assert.equal(refusedWrite(h.json(), { a: { b: Number.POSITIVE_INFINITY } }), "$[entry 0][entry 0]: expected finite number");
    assert.equal(refusedWrite(h.json(), { d: new Date(0) }), "$[entry 0]: expected plain object");
    assert.equal(refusedWrite(h.json(), { m: new Map() }), "$[entry 0]: expected plain object");
    assert.equal(refusedWrite(h.json(), { f: () => 1 }), "$[entry 0]: expected JSON value");
    assert.equal(refusedWrite(h.json(), { s: Symbol("x") }), "$[entry 0]: expected JSON value");
    assert.equal(refusedWrite(h.json(), undefined), "$: expected JSON value");
    assert.equal(refusedWrite(h.json(), new Uint8Array(2)), "$: expected plain object");

    const holey = [1, 2, 3];

    delete holey[1];
    assert.equal(refusedWrite(h.json(), holey), "$[1]: expected JSON value");
  });

  it("refuses a value that holds itself", () => {
    const cycle: Record<string, unknown> = { a: 1 };

    cycle["self"] = cycle;
    assert.equal(refusedWrite(h.json(), cycle), "$[entry 1]: expected JSON value without a cycle");

    const list: unknown[] = [1];

    list.push([list]);
    assert.equal(refusedWrite(h.json(), list), "$[1][0]: expected JSON value without a cycle");

    const shared = { v: 1 };

    assert.equal(written(h.json(), { a: shared, b: shared }), '{"a":{"v":1},"b":{"v":1}}');
  });

  it("refuses a value of 50,000 levels with a path, and a text of them, with no stack overflow", () => {
    let value: unknown = 1;

    for (let level = 0; level < 50_000; level += 1) {
      value = [value];
    }

    assert.equal(refusedWrite(h.json(), value as never), `$${"[0]".repeat(200)}: expected a value of at most 200 JSON levels`);
    assert.match(refusedRead(h.json(), `${"[".repeat(50_000)}1${"]".repeat(50_000)}`), /nested deeper than 300 levels/u);
  });
});

describe("h.map()", () => {
  it("writes the entries in insertion order, integer-like keys included, and reads them back in text order", () => {
    const value = new Map<string, bigint>([["b", 1n], ["10", 2n], ["2", 3n]]);

    assert.equal(written(h.map(h.int64()), value), '{"b":1,"10":2,"2":3}');

    const back = read(h.map(h.int64()), '{"b":1,"10":2,"2":3}');

    assert.deepEqual([...back], [["b", 1n], ["10", 2n], ["2", 3n]]);
    assert.ok(back instanceof Map);
  });

  it("holds any string key, the empty key and __proto__ included", () => {
    const value = new Map<string, number>([["", 1], ["__proto__", 2], ["a b", 3], ["\u00fc", 4]]);

    assert.equal(written(h.map(h.int()), value), '{"":1,"__proto__":2,"a b":3,"ü":4}');
    assert.deepEqual([...read(h.map(h.int()), '{"":1,"__proto__":2,"a b":3,"ü":4}')], [...value]);
    assert.equal(written(h.map(h.int()), new Map()), "{}");
    assert.equal(read(h.map(h.int()), "{}").size, 0);
  });

  it("types the values and names a refused value by the position of its entry", () => {
    assert.equal(refusedWrite(h.map(h.int()), new Map([["a", 1.5]])), "$[entry 0]: expected safe integer");
    assert.equal(refusedRead(h.map(h.int()), '{"a":1,"b":"x"}'), "$[entry 1]: expected safe integer");
    assert.equal(refusedRead(h.map(h.map(h.bool())), '{"a":{"x":true,"y":1}}'), "$[entry 0][entry 1]: expected boolean");
  });

  it("takes a Map only, and reads an object only", () => {
    assert.equal(refusedWrite(h.map(h.int()), { a: 1 }), "$: expected Map");
    assert.equal(refusedWrite(h.map(h.int()), [["a", 1]]), "$: expected Map");
    assert.equal(refusedWrite(h.map(h.int()), new Map([[1, 1]])), "$: expected Map with string keys");
    assert.equal(refusedRead(h.map(h.int()), "[1]"), "$: expected object");
    assert.equal(refusedRead(h.map(h.int()), "null"), "$: expected object");
    assert.equal(refusedRead(h.map(h.int()), "1.0"), "$: expected object");
  });

  it("is a member of an object next to the other kinds", () => {
    const schema = h.object({ tally: h.map(h.int64()), at: h.instant() });
    const value = { tally: new Map([["x", 1n]]), at: Instant.fromEpochMicroseconds(1_000_001n) };

    assert.equal(written(schema, value), '{"tally":{"x":1},"at":"1970-01-01T00:00:01.000001Z"}');
    assert.deepEqual(read(schema, written(schema, value)), value);
  });
});

describe("h.intEnumOf()", () => {
  const level = h.intEnumOf([1, 3] as const);

  it("writes and reads a member as a JSON integer", () => {
    assert.equal(written(level, 3), "3");
    assert.equal(read(level, "1"), 1);
  });

  it("refuses a number outside the members, a text, a float text and a bool", () => {
    assert.equal(refusedWrite(level, 2), "$: expected one of 1, 3");
    assert.equal(refusedWrite(level, "1"), '$: expected one of 1, 3');
    assert.equal(refusedRead(level, "2"), "$: expected one of 1, 3");
    assert.equal(refusedRead(level, '"1"'), "$: expected one of 1, 3");
    assert.equal(refusedRead(level, "3.0"), "$: expected one of 1, 3");
    assert.equal(refusedRead(level, "true"), "$: expected one of 1, 3");
  });

  it("is a defect to declare a member that is no safe integer", () => {
    assert.throws(() => h.intEnumOf([1, 1.5] as never), { name: "PerennialDefect" });
    assert.throws(() => h.intEnumOf([2 ** 53] as never), { name: "PerennialDefect" });
  });
});

describe("the reader of stored text", () => {
  const refusal = (json: string): string => {
    const result = decodeResult(h.json(), bytes(json));

    assert.ok(!result.ok && result.error.kind === "BYTES_NOT_JSON", `${json} was read`);

    return result.error.message;
  };

  it("refuses what the strict read rule of the core refuses", () => {
    assert.equal(refusal('{"a":1,"a":2}'), "a repeated member name at character 7");
    assert.equal(refusal('{"a":1,"\\u0061":2}'), "a repeated member name at character 7");
    assert.equal(refusal('{"a":{"b":1,"b":1}}'), "a repeated member name at character 12");
    assert.match(refusal("NaN"), /Non-standard JSON constant/u);
    assert.match(refusal("[Infinity]"), /Non-standard JSON constant/u);
    assert.match(refusal("[-Infinity]"), /Non-standard JSON constant/u);
    assert.equal(refusal("1e400"), "JSON number is outside the finite binary64 range");
    assert.equal(refusal('"\\ud800"'), "JSON string holds a lone surrogate");
    assert.equal(refusal('"\\udc00"'), "JSON string holds a lone surrogate");
    assert.equal(refusal('"\\ud800\\u0041"'), "JSON string holds a lone surrogate");
    assert.match(refusal("1 2"), /data after the value/u);
    assert.match(refusal("[1,]"), /not a JSON value/u);
    assert.match(refusal('{"a":1,}'), /member name/u);
    assert.match(refusal("01"), /data after the value/u);
    assert.match(refusal("[1"), /expected , or \]/u);
    assert.match(refusal('{"a"'), /expected :/u);
    assert.match(refusal('"a\nb"'), /control character/u);
    assert.match(refusal("'a'"), /not a JSON value/u);
    assert.equal(refusal(""), "the text is empty");
  });

  it("reads a surrogate pair, every simple escape, and spaces between tokens", () => {
    assert.equal(read(h.string(), '"\\ud83d\\udc0e"'), "\u{1f40e}");
    assert.equal(read(h.string(), '"\\"\\\\\\/\\b\\f\\n\\r\\t"'), '"\\/\b\f\n\r\t');
    assert.equal(read(h.string(), '"\\u0000"'), "\u0000");
    assert.deepEqual(read(h.array(h.int()), " [ 1 ,\n 2\t,3 ] "), [1, 2, 3]);
  });

  it("reads an integer of 4300 digits as a bigint and refuses one more digit, as the core does", () => {
    const digits = "1".repeat(4300);

    assert.equal(read(h.json(), `-${digits}`), -BigInt(digits));
    assert.match(refusedRead(h.json(), `${digits}1`), /more than 4300 digits/u);
  });

  it("reads the text -0 as the integer 0 and the text -0.0 as the float -0", () => {
    assert.ok(Object.is(read(h.int(), "-0"), 0));
    assert.ok(Object.is(read(h.float(), "-0.0"), -0));
    assert.ok(Object.is(read(h.int64(), "-0"), 0n));
  });
});
