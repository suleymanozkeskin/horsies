// The text that the schema writes and reads: the order of the members, the escapes of a string, the values that an object
// refuses, the numbers that h.int() reads, and an array with a hole. `test.failing` marks a promise that the schema of
// 0.9.0 does not keep: bun fails it when it starts to pass. The file needs no addon and no database.

import assert from "node:assert/strict";
import { describe, test } from "bun:test";

import { decodeSchemaBytes, encodeSchemaBytes, h, type SchemaResult } from "../../horsies/src/v9/schema.ts";

const bytes = (text: string): Uint8Array => new TextEncoder().encode(text);

/** The value of a result; a refusal becomes an error, so a test can assert it with `assert.throws`. */
function valueOrRefusal<T>(result: SchemaResult<T>): T {
  if (!result.ok) {
    const refusal = new Error(result.error.message);

    refusal.name = "SchemaValidationError";
    throw refusal;
  }

  return result.value;
}

function write(schema: Parameters<typeof encodeSchemaBytes>[0], value: unknown): string {
  return new TextDecoder().decode(valueOrRefusal(encodeSchemaBytes(schema, value as never)));
}

function read(schema: Parameters<typeof decodeSchemaBytes>[0], text: string): unknown {
  return valueOrRefusal(decodeSchemaBytes(schema, bytes(text)));
}

describe("the order of the members of a written object", () => {
  const schema = h.object({ b: h.int(), "1": h.int(), a: h.int(), "0": h.int() });

  test("the integer-like names come first, in numeric order, then the others in the declared order", () => {
    assert.equal(write(schema, { a: 1, "0": 2, b: 3, "1": 4 }), '{"0":2,"1":4,"b":3,"a":1}');
  });

  test("the same value gives the same text, whatever the order of the keys of the value", () => {
    const first = write(schema, { a: 1, "0": 2, b: 3, "1": 4 });
    const second = write(schema, { "1": 4, b: 3, "0": 2, a: 1 });

    assert.equal(first, second);
  });

  test("a text of any member order reads", () => {
    assert.deepEqual(read(schema, '{"a":1,"0":2,"b":3,"1":4}'), { a: 1, "0": 2, b: 3, "1": 4 });
  });
});

describe("a written string and a read string", () => {
  test("U+2028, U+2029 and / are written as they are, a control character is escaped", () => {
    assert.equal(write(h.string(), "\u2028\u2029/\u0001"), '"\u2028\u2029/\\u0001"');
  });

  test("each escape reads, and a surrogate pair of escapes reads as one character", () => {
    assert.equal(read(h.string(), '"\\u00e9\\n\\/\\ud83d\\ude42"'), "\u00e9\n/\u{1F642}");
  });

  test("null, a boolean, an array and an empty object are written as JSON", () => {
    assert.equal(write(h.none(), null), "null");
    assert.equal(write(h.bool(), false), "false");
    assert.equal(write(h.array(h.string()), ["a", "b"]), '["a","b"]');
    assert.equal(write(h.object({}), {}), "{}");
  });
});

describe("the values that an object refuses", () => {
  const schema = h.object({ a: h.int() });

  test("a Date, a function, a Map, an array and null are refused as not an object", () => {
    for (const value of [new Date(0), () => 1, new Map(), [1], null]) {
      assert.throws(() => write(schema, value), { name: "SchemaValidationError" });
    }
  });

  test("a member with the value undefined is refused as the type of the member", () => {
    assert.throws(() => write(schema, { a: undefined }), { name: "SchemaValidationError", message: /\$\.a/u });
  });
});

describe("the numbers that h.int() reads", () => {
  test("a whole number written with a fraction part of zero or an exponent is refused, as the core and Python refuse 7.0 for an integer", () => {
    for (const text of ["7.0", "7e0", "-0.0", "1e2"]) {
      assert.throws(() => read(h.int(), text), { name: "SchemaValidationError" }, text);
    }

    assert.equal(read(h.float(), "7.0"), 7);
  });

  test("a fraction and a whole number beyond the safe range are refused", () => {
    for (const text of ["0.5", "1e16", "9007199254740993"]) {
      assert.throws(() => read(h.int(), text), { name: "SchemaValidationError" }, text);
    }
  });
});

describe("an array with a hole", () => {
  test("an item that is undefined is refused as the type of the item, at its index", () => {
    assert.throws(() => write(h.array(h.int()), [1, undefined, 3]), { name: "SchemaValidationError", message: /\$\[1\]/u });
  });

  test("a hole is refused as the type of the item, like an item that is undefined (it is written as null)", () => {
    // oxlint-disable-next-line no-sparse-arrays -- the test passes an array with a hole
    assert.throws(() => write(h.array(h.int()), [1, , 3]), { name: "SchemaValidationError" });
  });
});
