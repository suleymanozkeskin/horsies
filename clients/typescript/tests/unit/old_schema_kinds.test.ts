// The kinds of `h` read and written as wire JSON bytes: the refusals of a value that a kind cannot hold. The kinds that
// need their own files are tested in `schema_value_kinds.test.ts`.

import assert from "node:assert/strict";
import { describe, it } from "node:test";

import { decodeSchemaBytes as decodeSchemaBytesResult, h } from "../../perennial/src/engine/schema.ts";
import { decodeSchemaBytes, encodeSchemaBytes, SchemaValidationError } from "../support/schema_throwing.ts";
import { Instant } from "../../perennial/src/engine/value_kinds.ts";
import type { Schema } from "../../perennial/src/engine/types.ts";

const bytes = (text: string): Uint8Array => new TextEncoder().encode(text);
const text = (data: Uint8Array): string => new TextDecoder().decode(data);
const Record = h.object({ a: h.int(), b: h.optional(h.string()) });

function decodeRefusal<T>(schema: Schema<T>, json: string): string {
  assert.throws(() => decodeSchemaBytes(schema, bytes(json)), SchemaValidationError);

  try {
    decodeSchemaBytes(schema, bytes(json));
  } catch (error) {
    return error instanceof Error ? error.message : String(error);
  }

  return "";
}

function encodeRefusal<T>(schema: Schema<T>, value: unknown): string {
  assert.throws(() => encodeSchemaBytes(schema, value as T), SchemaValidationError);

  try {
    encodeSchemaBytes(schema, value as T);
  } catch (error) {
    return error instanceof Error ? error.message : String(error);
  }

  return "";
}

describe("integers and floats", () => {
  it("an integer outside the safe range is refused at decode and at encode, with its path", () => {
    assert.equal(decodeRefusal(h.int(), "9007199254740993"), "$: expected safe integer");
    assert.equal(encodeRefusal(h.int(), 2 ** 53), "$: expected safe integer");
    assert.equal(decodeSchemaBytes(h.int(), bytes("9007199254740991")), 9_007_199_254_740_991);
    assert.equal(decodeSchemaBytes(h.int(), bytes("-9007199254740991")), -9_007_199_254_740_991);
  });

  it("a fraction, NaN and a string are refused by h.int()", () => {
    assert.equal(encodeRefusal(h.int(), 1.5), "$: expected safe integer");
    assert.equal(encodeRefusal(h.int(), Number.NaN), "$: expected safe integer");
    assert.equal(decodeRefusal(h.int(), '"7"'), "$: expected safe integer");
  });

  it("a float text of -0.0 reads as -0, and -0 is written as -0.0", () => {
    assert.ok(Object.is(decodeSchemaBytes(h.float(), bytes("-0.0")), -0));
    assert.equal(text(encodeSchemaBytes(h.float(), -0)), "-0.0");
    assert.equal(text(encodeSchemaBytes(h.array(h.float()), [0, -0])), "[0,-0.0]");
  });

  it("an integer has no -0", () => {
    assert.equal(text(encodeSchemaBytes(h.int(), -0)), "0");
    assert.equal(text(encodeSchemaBytes(h.intEnumOf([0, 1]), -0)), "0");
  });

  it("NaN, Infinity and a text beyond the finite range are refused by h.float()", () => {
    assert.equal(encodeRefusal(h.float(), Number.NaN), "$: expected finite number");
    assert.equal(encodeRefusal(h.float(), Number.POSITIVE_INFINITY), "$: expected finite number");
    assert.equal(decodeRefusal(h.float(), "1e400"), "JSON number is outside the finite binary64 range");
    assert.equal(decodeSchemaBytes(h.float(), bytes("3")), 3);
  });
});

describe("objects, arrays and members", () => {
  it("a missing required member is refused with its path; an absent optional member is not", () => {
    assert.equal(decodeRefusal(Record, '{"b":"x"}'), "$.a: missing required field");
    assert.equal(decodeSchemaBytes(Record, bytes('{"a":1}')).a, 1);
    assert.equal(text(encodeSchemaBytes(Record, { a: 1 } as never)), '{"a":1,"b":null}');
  });

  it("an optional member is written as null when undefined, and null reads as undefined", () => {
    assert.equal(text(encodeSchemaBytes(Record, { a: 1, b: undefined })), '{"a":1,"b":null}');
    assert.equal(decodeSchemaBytes(Record, bytes('{"a":1,"b":null}')).b, undefined);
  });

  it("a stored value of another JSON type is refused: an array for an object, an object for an array", () => {
    assert.equal(decodeRefusal(Record, "[1]"), "$: expected object");
    assert.equal(decodeRefusal(h.array(h.int()), '{"0":1}'), "$: expected array");
  });

  it("the path of a refusal names the index and the member", () => {
    assert.equal(decodeRefusal(h.array(Record), '[{"a":1},{"a":"x"}]'), "$[1].a: expected safe integer");
  });

  it("a member named __proto__ is refused as a member that the schema does not name, and sets no prototype", () => {
    assert.equal(
      decodeRefusal(Record, '{"a":1,"__proto__":{"polluted":true}}'),
      "$[entry 1]: expected no member: the schema names a, b",
    );
    assert.equal(({} as Record<string, unknown>)["polluted"], undefined);
  });

  it("a repeated key is refused at decode, as the strict read rule of the core refuses it", () => {
    assert.equal(decodeRefusal(Record, '{"a":1,"a":2}'), "a repeated member name at character 7");
  });
});

describe("other kinds", () => {
  it("h.enumOf() refuses a value outside its members and names them", () => {
    const mode = h.enumOf(["fast", "slow"]);

    assert.match(decodeRefusal(mode, '"medium"'), /^\$: expected one of fast, slow/u);
    assert.equal(decodeSchemaBytes(mode, bytes('"fast"')), "fast");
  });

  it("h.none() takes null only, h.bool() takes a boolean only", () => {
    assert.equal(decodeRefusal(h.none(), "0"), "$: expected null");
    assert.equal(decodeRefusal(h.bool(), "1"), "$: expected boolean");
  });

  it("h.instant() writes an Instant as an ISO text with a Z and refuses a Date, and a text that is no instant", () => {
    assert.equal(text(encodeSchemaBytes(h.instant(), Instant.fromDate(new Date(Date.UTC(2026, 11, 18))))), '"2026-12-18T00:00:00Z"');
    assert.equal(encodeRefusal(h.instant(), new Date(Date.UTC(2026, 11, 18))), "$: expected Instant");
    assert.equal(decodeRefusal(h.instant(), '"yesterday"'), "$: expected ISO 8601 instant with an offset, years 1 to 9999");
  });

  it("text that is not JSON is refused by the reader as BYTES_NOT_JSON", () => {
    for (const text of ["{{", ""]) {
      const refused = decodeSchemaBytesResult(h.int(), bytes(text));

      assert.ok(!refused.ok && refused.error.kind === "BYTES_NOT_JSON", text);
    }
  });

  it("a deep array of 200 levels is read and written by the schema itself, and 201 levels do not fit", () => {
    let schema: Schema<unknown> = h.int();
    let value: unknown = 1;

    for (let level = 0; level < 200; level += 1) {
      schema = h.array(schema);
      value = [value];
    }

    assert.deepEqual(decodeSchemaBytes(schema, encodeSchemaBytes(schema, value)), value);

    assert.match(encodeRefusal(h.array(schema), [value]), /expected a value of at most 200 JSON levels/u);
  });
});
