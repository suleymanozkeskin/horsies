// The kinds of `h` read and written as wire JSON bytes: the refusals of a value that a kind cannot hold. The old codec
// had more kinds (decimal, uuid, bigint, tuple, record, union, defaults); the stub names the nine kinds of `h` only.

import assert from "node:assert/strict";
import { describe, it } from "node:test";

import { decodeSchemaBytes, encodeSchemaBytes, h, type SchemaResult } from "../../horsies/src/v9/schema.ts";
import type { Schema } from "../../horsies/src/v9/types.ts";

const bytes = (text: string): Uint8Array => new TextEncoder().encode(text);
const text = (data: Uint8Array): string => new TextDecoder().decode(data);
const Record = h.object({ a: h.int(), b: h.optional(h.string()) });

function valueOf<T>(result: SchemaResult<T>): T {
  assert.ok(result.ok, result.ok ? "" : result.error.message);

  return result.value;
}

function refusalOf<T>(result: SchemaResult<T>): string {
  assert.ok(!result.ok, "the schema was expected to refuse");

  return result.error.message;
}

function decodeRefusal<T>(schema: Schema<T>, json: string): string {
  return refusalOf(decodeSchemaBytes(schema, bytes(json)));
}

function encodeRefusal<T>(schema: Schema<T>, value: unknown): string {
  return refusalOf(encodeSchemaBytes(schema, value as T));
}

const decoded = <T>(schema: Schema<T>, json: string): T => valueOf(decodeSchemaBytes(schema, bytes(json)));
const encoded = <T>(schema: Schema<T>, value: unknown): Uint8Array => valueOf(encodeSchemaBytes(schema, value as T));

describe("integers and floats", () => {
  it("an integer outside the safe range is refused at decode and at encode, with its path", () => {
    assert.equal(decodeRefusal(h.int(), "9007199254740993"), "$: expected safe integer");
    assert.equal(encodeRefusal(h.int(), 2 ** 53), "$: expected safe integer");
    assert.equal(decoded(h.int(), "9007199254740991"), 9_007_199_254_740_991);
    assert.equal(decoded(h.int(), "-9007199254740991"), -9_007_199_254_740_991);
  });

  it("a fraction, NaN and a string are refused by h.int()", () => {
    assert.equal(encodeRefusal(h.int(), 1.5), "$: expected safe integer");
    assert.equal(encodeRefusal(h.int(), Number.NaN), "$: expected safe integer");
    assert.equal(decodeRefusal(h.int(), '"7"'), "$: expected safe integer");
  });

  it("a float text of -0.0 reads as -0, and -0 is written as 0", () => {
    assert.ok(Object.is(decoded(h.float(), "-0.0"), -0));
    assert.equal(text(encoded(h.float(), -0)), "0");
  });

  it("NaN, Infinity and a text beyond the finite range are refused by h.float()", () => {
    assert.equal(encodeRefusal(h.float(), Number.NaN), "$: expected finite number");
    assert.equal(encodeRefusal(h.float(), Number.POSITIVE_INFINITY), "$: expected finite number");
    assert.equal(decodeRefusal(h.float(), "1e400"), "$: expected finite number");
    assert.equal(decoded(h.float(), "3"), 3);
  });
});

describe("objects, arrays and members", () => {
  it("a missing required member is refused with its path; an absent optional member is not", () => {
    assert.equal(decodeRefusal(Record, '{"b":"x"}'), "$.a: missing required field");
    assert.equal(decoded(Record, '{"a":1}').a, 1);
    assert.equal(text(encoded(Record, { a: 1 } as never)), '{"a":1}');
  });

  it("an optional member is written as absent when undefined, and null reads as absent", () => {
    assert.equal(text(encoded(Record, { a: 1, b: undefined })), '{"a":1}');
    assert.equal(decoded(Record, '{"a":1,"b":null}').b, undefined);
  });

  it("a stored value of another JSON type is refused: an array for an object, an object for an array", () => {
    assert.equal(decodeRefusal(Record, "[1]"), "$: expected object");
    assert.equal(decodeRefusal(h.array(h.int()), '{"0":1}'), "$: expected array");
  });

  it("the path of a refusal names the index and the member", () => {
    assert.equal(decodeRefusal(h.array(Record), '[{"a":1},{"a":"x"}]'), "$[1].a: expected safe integer");
  });

  it("a member named __proto__ is not a member and sets no prototype", () => {
    const value = decoded(Record, '{"a":1,"__proto__":{"polluted":true}}');

    assert.equal(value.a, 1);
    assert.equal(Object.getPrototypeOf(value), Object.prototype);
    assert.equal(({} as Record<string, unknown>)["polluted"], undefined);
  });

  it("the last of a repeated key wins at decode", () => {
    assert.equal(decoded(Record, '{"a":1,"a":2}').a, 2);
  });
});

describe("other kinds", () => {
  it("h.enumOf() refuses a value outside its members and names them", () => {
    const mode = h.enumOf(["fast", "slow"]);

    assert.match(decodeRefusal(mode, '"medium"'), /^\$: expected one of fast, slow/u);
    assert.equal(decoded(mode, '"fast"'), "fast");
  });

  it("h.none() takes null only, h.bool() takes a boolean only", () => {
    assert.equal(decodeRefusal(h.none(), "0"), "$: expected null");
    assert.equal(decodeRefusal(h.bool(), "1"), "$: expected boolean");
  });

  it("h.date() writes a Date as an ISO text with a Z and refuses an invalid Date and a text that is no date", () => {
    assert.equal(text(encoded(h.date(), new Date(Date.UTC(2026, 11, 18)))), '"2026-12-18T00:00:00.000Z"');
    assert.equal(encodeRefusal(h.date(), new Date(Number.NaN)), "$: expected valid Date");
    assert.equal(decodeRefusal(h.date(), '"yesterday"'), "$: expected ISO date string");
  });

  it("text that is not JSON is a BYTES_NOT_JSON failure of the reader, not a refusal of a value", () => {
    for (const notJson of ["{{", ""]) {
      const result = decodeSchemaBytes(h.int(), bytes(notJson));

      assert.ok(!result.ok);
      assert.equal(result.error.kind, "BYTES_NOT_JSON");
    }
  });

  it("a deep array of 300 levels is read and written by the schema itself (the depth bound is the core's)", () => {
    let schema: Schema<unknown> = h.int();
    let value: unknown = 1;

    for (let level = 0; level < 300; level += 1) {
      schema = h.array(schema);
      value = [value];
    }

    assert.deepEqual(valueOf(decodeSchemaBytes(schema, encoded(schema, value))), value);
  });
});
